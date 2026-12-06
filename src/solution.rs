use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{Counters, TaskRecord};
use crate::client::workload::{CPU_BUDGET, NUM_WORKERS, Task};
use crate::engine::Pool;

// Keeps the budget full by mixing Cpu and Io jobs. See CYCLES.md.
#[derive(Default)]
pub(crate) struct Solution {
    // One queue per cost.
    classes: BTreeMap<u32, CostClass>,
    len: usize,
    // Run 2 Cpu jobs at a time instead of 1.
    packed: bool,
}

// Jobs of one cost, oldest first.
#[derive(Default)]
struct CostClass {
    jobs: VecDeque<WaitingTask>,
    // Total ms of waiting work.
    backlog_ms: u64,
}

impl Policy for Solution {
    fn push(&mut self, job: WaitingTask) {
        let class = self.classes.entry(job.task.cpu_cost).or_default();
        class.backlog_ms += job.task.duration_ms;
        class.jobs.push_back(job);
        self.len += 1;
    }

    fn pop(&mut self, free: Capacity, _now: Duration) -> Option<WaitingTask> {
        if free.slots == 0 || self.len == 0 {
            return None;
        }
        let cost = match self.balanced_pair(free) {
            Some((pair, heavy_running)) => self.choose_balanced(pair, heavy_running, free)?,
            None => self.choose_greedy(free)?,
        };
        self.take(cost)
    }

    fn len(&self) -> usize {
        self.len
    }
}

// Cheap and expensive cost (10 and 35).
#[derive(Clone, Copy)]
struct Pair {
    light: u32,
    heavy: u32,
}

impl Pair {
    // How many expensive jobs fit, and how many cheap ones fit next to them.
    fn packing(self) -> (u64, u64) {
        let max_heavy = (CPU_BUDGET / self.heavy).min(NUM_WORKERS as u32);
        let room = CPU_BUDGET - max_heavy * self.heavy;
        let spare_slots = (NUM_WORKERS as u32).saturating_sub(max_heavy);
        let light_beside = match room.checked_div(self.light) {
            Some(fit) => fit.min(spare_slots),
            None => spare_slots, // Cost 0: only workers limit them.
        };
        (u64::from(max_heavy), u64::from(light_beside))
    }
}

impl Solution {
    // Only for two costs. Also works out how many expensive jobs are running.
    fn balanced_pair(&self, free: Capacity) -> Option<(Pair, u32)> {
        let mut costs = self.classes.keys().copied();
        let (light, heavy) = (costs.next()?, costs.next()?);
        if costs.next().is_some() || (heavy as usize) * NUM_WORKERS <= CPU_BUDGET as usize {
            return None;
        }
        let used_slots = NUM_WORKERS.checked_sub(free.slots)? as u32;
        let used_budget = CPU_BUDGET.checked_sub(free.budget)?;
        let excess = used_budget.checked_sub(light * used_slots)?;
        let step = heavy - light;
        (excess % step == 0).then_some((Pair { light, heavy }, excess / step))
    }

    fn choose_balanced(&mut self, pair: Pair, heavy_running: u32, free: Capacity) -> Option<u32> {
        let light_ms = self.classes[&pair.light].backlog_ms;
        let heavy_ms = self.classes[&pair.heavy].backlog_ms;
        let light_waiting = !self.classes[&pair.light].jobs.is_empty();
        let heavy_waiting = !self.classes[&pair.heavy].jobs.is_empty();

        // Pack at 1.5x, spread at 3x.
        let (max_heavy, light_beside) = pair.packing();
        let (light_ms, heavy_ms) = (u128::from(light_ms), u128::from(heavy_ms));
        let (max_heavy, light_beside) = (u128::from(max_heavy), u128::from(light_beside));
        if self.packed && light_ms * max_heavy > 2 * light_beside * heavy_ms {
            self.packed = false;
        }
        if !self.packed && light_ms * max_heavy <= light_beside * heavy_ms {
            self.packed = true;
        }

        // Always keep at least one expensive job running.
        let want_heavy = heavy_waiting && (self.packed || heavy_running == 0 || !light_waiting);
        if want_heavy {
            if pair.heavy <= free.budget {
                return Some(pair.heavy);
            }
            // Doesn't fit yet: wait for running cheap jobs to free up budget.
            if (heavy_running + 1) * pair.heavy <= CPU_BUDGET {
                return None;
            }
        }
        (light_waiting && pair.light <= free.budget).then_some(pair.light)
    }

    // Fallback: most expensive job that fits.
    fn choose_greedy(&self, free: Capacity) -> Option<u32> {
        self.classes
            .iter()
            .rev()
            .find(|(cost, class)| **cost <= free.budget && !class.jobs.is_empty())
            .map(|(cost, _)| *cost)
    }

    fn take(&mut self, cost: u32) -> Option<WaitingTask> {
        let class = self.classes.get_mut(&cost)?;
        let job = class.jobs.pop_front()?;
        class.backlog_ms -= job.task.duration_ms;
        self.len -= 1;
        Some(job)
    }
}

// Hooks called by the engine (pool is locked).
impl Solution {
    // Reserve the budget here, not in on_start, or it goes over 100.
    pub(crate) fn on_dispatch(c: &mut Counters, t: &Task) {
        c.dispatched += 1;
        c.workers_reserved += 1;
        c.cpu_reserved += t.cpu_cost;
        c.peak_workers = c.peak_workers.max(c.workers_reserved);
        c.peak_cpu = c.peak_cpu.max(c.cpu_reserved);
    }

    // Budget is already reserved in on_dispatch.
    pub(crate) fn on_start(c: &mut Counters, _t: &Task) {
        c.started += 1;
    }

    pub(crate) fn free_cap(c: &Counters) -> Capacity {
        Capacity {
            slots: NUM_WORKERS.saturating_sub(c.workers_reserved),
            budget: CPU_BUDGET.saturating_sub(c.cpu_reserved),
        }
    }

    // Don't stop on a quiet pause, only once everything has arrived.
    pub(crate) fn should_stop(_c: &Counters, empty: bool, closed: bool) -> bool {
        empty && closed
    }

    // Hold the lock only to grab a job, not while running it.
    pub(crate) fn run_worker(
        worker_id: usize,
        rx: Arc<Mutex<mpsc::Receiver<WaitingTask>>>,
        pool: Arc<Pool>,
    ) -> Vec<TaskRecord> {
        let mut records = Vec::new();
        loop {
            // Lock is dropped here.
            let next = rx.lock().expect("worker channel mutex poisoned").recv();
            let Ok(job) = next else {
                break; // Manager is done.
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
