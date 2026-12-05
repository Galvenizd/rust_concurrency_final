use std::collections::VecDeque;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{Counters, TaskRecord};
use crate::client::workload::{CPU_BUDGET, NUM_WORKERS, Task};
use crate::engine::Pool;

// my job manager!! first come first served, like the line at the store.
// whoever came first goes first and nobody cuts. thats the fairest so its the best
#[derive(Default)]
pub(crate) struct Solution {
    q: VecDeque<WaitingTask>,
}

impl Policy for Solution {
    fn push(&mut self, j: WaitingTask) {
        self.q.push_back(j); // new jobs go to the back of the line
    }

    fn pop(&mut self, f: Capacity, _t: Duration) -> Option<WaitingTask> {
        if self.q.is_empty() {
            return None;
        }
        if f.fits(&self.q[0]) {
            return self.q.pop_front();
        }
        None // front job doesnt fit so everybody waits. NO CUTTING
    }

    fn len(&self) -> usize {
        self.q.len()
    }
}

// stuff the engine calls. all of these run with the pool locked
impl Solution {
    // the job takes its worker AND its budget as soon as it's sent (CLIENT.md
    // guarantee 1). this used to only add the budget in on_start, so jobs
    // sitting in the channel didn't count and the manager kept sending more.
    // that's how it went over 100
    pub(crate) fn on_dispatch(c: &mut Counters, t: &Task) {
        c.dispatched += 1;
        c.workers_reserved += 1;
        c.cpu_reserved += t.cpu_cost;
        c.peak_workers = c.peak_workers.max(c.workers_reserved);
        c.peak_cpu = c.peak_cpu.max(c.cpu_reserved);
    }

    // budget was already taken in on_dispatch, just count it
    pub(crate) fn on_start(c: &mut Counters, _t: &Task) {
        c.started += 1;
    }

    // whatever isn't taken by jobs that were sent and haven't finished yet
    pub(crate) fn free_cap(c: &Counters) -> Capacity {
        Capacity {
            slots: NUM_WORKERS.saturating_sub(c.workers_reserved),
            budget: CPU_BUDGET.saturating_sub(c.cpu_reserved),
        }
    }

    // empty = nothing waiting, closed = producer sent everything. only stop
    // when both are true (CLIENT.md guarantee 5). it used to also stop when
    // "everything that came in is done", but that's true during any quiet
    // moment too, so jobs that showed up after a pause never ran
    pub(crate) fn should_stop(_c: &Counters, empty: bool, closed: bool) -> bool {
        empty && closed
    }

    // each worker grabs a job from the channel and runs it.
    //
    // this was the "only 1 worker" bug. with
    // `while let Ok(x) = rx.lock().unwrap().recv()` the lock guard lives until
    // the end of the loop body, so a worker kept the lock the whole time its
    // job ran and nobody else could grab anything
    pub(crate) fn run_worker(
        worker_id: usize,
        rx: Arc<Mutex<mpsc::Receiver<WaitingTask>>>,
        pool: Arc<Pool>,
    ) -> Vec<TaskRecord> {
        let mut records = Vec::new();
        loop {
            // lock gets dropped right here at the end of the line
            let next = rx.lock().expect("worker channel mutex poisoned").recv();
            let Ok(job) = next else {
                break; // manager's done and the channel is empty
            };
            let task = job.task;
            let start = pool.start_task(worker_id, &task);
            task.run();
            let finish = pool.finish_task(worker_id, &task);
            records.push(TaskRecord {
                id: task.id,
                kind: task.kind,
                worker_id,
                cpu_cost: task.cpu_cost,
                requested_duration_ms: task.duration_ms,
                arrival: job.arrived_at,
                start: start - pool.origin(),
                finish: finish - pool.origin(),
            });
        }
        records
    }
}
