//! Provided by the client: acceptance tests for any task manager and policy.
//! Add your own regression tests below them.
use std::collections::VecDeque;
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{self, Counters, RunReport, TaskRecord};
use crate::client::workload::{
    self, CPU_BUDGET, NUM_WORKERS, Task, TaskKind, Workload, random_arrival_times,
    random_duration_ms,
};
use crate::engine;
use crate::solution::Solution;

/// Reference policy for comparisons: dispatches the oldest waiting job when it
/// fits; otherwise waits, even if a later job would fit.
#[derive(Default)]
struct Baseline {
    waiting: VecDeque<WaitingTask>,
}

impl Policy for Baseline {
    fn push(&mut self, job: WaitingTask) {
        self.waiting.push_back(job);
    }

    fn pop(&mut self, free: Capacity, _now: Duration) -> Option<WaitingTask> {
        if free.fits(self.waiting.front()?) {
            self.waiting.pop_front()
        } else {
            None
        }
    }

    fn len(&self) -> usize {
        self.waiting.len()
    }
}

fn run_tasks(tasks: VecDeque<Task>, interval: Duration) -> RunReport {
    let arrival_times = (0..tasks.len() as u32).map(|i| interval * i).collect();
    run_tasks_at(tasks, arrival_times)
}

fn run_tasks_at(tasks: VecDeque<Task>, arrival_times: Vec<Duration>) -> RunReport {
    engine::run_workload(
        Workload {
            tasks,
            arrival_times,
        },
        Solution::default(),
    )
    .unwrap()
}

fn tasks(count: u32, cpu_cost: u32) -> VecDeque<Task> {
    let mut queue = VecDeque::new();
    for id in 1..=count {
        queue.push_back(Task {
            id,
            kind: TaskKind::Io,
            duration_ms: 20,
            cpu_cost,
        });
    }
    queue
}

#[test]
fn worker_slots_limit_low_cost_tasks() {
    let result = run_tasks(tasks(20, 10), Duration::ZERO);
    assert_eq!(result.counters.completed, 20);
    assert!(result.counters.peak_workers <= NUM_WORKERS);
    assert!(result.counters.peak_cpu <= 80);
    assert_eq!(result.counters.workers_reserved, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
}

#[test]
fn cpu_budget_limits_expensive_tasks() {
    let result = run_tasks(tasks(7, 35), Duration::ZERO);
    assert_eq!(result.counters.completed, 7);
    assert!(result.counters.peak_workers <= 2);
    assert!(result.counters.peak_cpu <= CPU_BUDGET);
    assert_eq!(result.counters.workers_reserved, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
}

#[test]
fn zero_cost_tasks_still_need_worker_slots() {
    let result = run_tasks(tasks(20, 0), Duration::ZERO);
    assert_eq!(result.counters.completed, 20);
    assert!(result.counters.peak_workers <= NUM_WORKERS);
    assert_eq!(result.counters.peak_cpu, 0);
    assert_eq!(result.counters.workers_reserved, 0);
}

#[test]
fn empty_queue_shuts_down_cleanly() {
    let result = run_tasks(VecDeque::new(), Duration::ZERO);
    assert_eq!(result.counters.completed, 0);
    assert!(result.tasks.is_empty());
    assert_eq!(result.average_wait_ms(), 0.0);
    assert_eq!(result.average_turnaround_ms(), 0.0);
    assert_eq!(result.samples.last().unwrap().counters.arrived, 0);
    assert_eq!(result.counters.peak_workers, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
    assert_eq!(result.counters.workers_reserved, 0);
}

#[test]
#[should_panic(expected = "task cost exceeds CPU budget")]
fn impossible_task_is_rejected() {
    run_tasks(tasks(1, CPU_BUDGET + 1), Duration::ZERO);
}

#[test]
fn workers_accept_tasks_when_arrivals_are_slower_than_processing() {
    let result = run_tasks(tasks(3, 10), Duration::from_millis(60));
    assert_eq!(result.counters.completed, 3);
    assert_eq!(result.counters.workers_reserved, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
}

#[test]
fn task_timings_follow_arrival_start_and_completion() {
    let result = run_tasks(tasks(6, 35), Duration::from_millis(1));
    assert_eq!(result.tasks.len(), 6);
    assert_eq!(result.counters.arrived, 6);
    assert_eq!(result.counters.dispatched, 6);
    assert_eq!(result.counters.started, 6);
    for (index, record) in result.tasks.iter().enumerate() {
        assert_eq!(record.id as usize, index + 1);
        assert!((1..=NUM_WORKERS).contains(&record.worker_id));
        assert_eq!(record.cpu_cost, 35);
        assert_eq!(record.requested_duration_ms, 20);
        assert!(record.arrival <= record.start);
        assert!(record.start <= record.finish && record.finish <= result.makespan());
        assert!(record.execution() >= Duration::from_millis(20));
        assert_eq!(record.wait() + record.execution(), record.turnaround());
    }
}

#[test]
fn monitor_snapshots_are_consistent_and_end_idle() {
    let result = run_tasks(tasks(12, 35), Duration::ZERO);
    assert!(result.samples.len() >= 2); // Initial state plus final state.
    assert_eq!(result.samples[0].elapsed, Duration::ZERO);
    assert_eq!(result.samples[0].counters.arrived, 0);
    let mut previous_time = Duration::ZERO;
    let mut previous_completed = 0;
    for sample in &result.samples {
        let state = sample.counters;
        assert!(sample.elapsed >= previous_time);
        assert!(state.arrived >= state.dispatched);
        assert!(state.dispatched >= state.started);
        assert!(state.started >= state.completed);
        assert!(state.completed >= previous_completed);
        assert_eq!(state.workers_reserved, state.dispatched - state.completed);
        assert!(state.workers_reserved <= NUM_WORKERS);
        assert!(state.cpu_reserved <= CPU_BUDGET);
        previous_time = sample.elapsed;
        previous_completed = state.completed;
    }
    let last = result.samples.last().unwrap().counters;
    assert_eq!(last.arrived, 12);
    assert_eq!(last.dispatched, 12);
    assert_eq!(last.started, 12);
    assert_eq!(last.completed, 12);
    assert_eq!(last.workers_reserved, 0);
    assert_eq!(last.cpu_reserved, 0);
}

#[test]
fn timing_calculations_and_csv_export_use_milliseconds() {
    let counters = Counters {
        arrived: 1,
        dispatched: 1,
        started: 1,
        completed: 1,
        peak_workers: 1,
        peak_cpu: 10,
        ..Counters::default()
    };
    let report = RunReport {
        counters,
        tasks: vec![TaskRecord {
            id: 1,
            kind: TaskKind::Io,
            worker_id: 2,
            cpu_cost: 10,
            requested_duration_ms: 50,
            arrival: Duration::from_millis(10),
            start: Duration::from_millis(30),
            finish: Duration::from_millis(80),
        }],
        samples: vec![recording::MonitorSample {
            elapsed: Duration::from_millis(90),
            counters,
        }],
    };
    assert_eq!(report.makespan(), Duration::from_millis(80));
    assert_eq!(report.average_wait_ms(), 20.0);
    assert_eq!(report.average_turnaround_ms(), 70.0);
    let mut task_csv = Vec::new();
    report.write_task_csv(&mut task_csv).unwrap();
    assert_eq!(
        String::from_utf8(task_csv).unwrap(),
        "task_id,kind,worker_id,cpu_cost,requested_duration_ms,arrival_ms,start_ms,finish_ms,wait_ms,execution_ms,turnaround_ms\n1,Io,2,10,50,10.000,30.000,80.000,20.000,50.000,70.000\n"
    );
    let mut monitor_csv = Vec::new();
    report.write_monitor_csv(&mut monitor_csv).unwrap();
    assert_eq!(
        String::from_utf8(monitor_csv).unwrap(),
        "elapsed_ms,arrived,dispatched,started,completed,waiting_for_dispatch,waiting_for_worker,running,workers_reserved,cpu_reserved\n90.000,1,1,1,1,0,0,0,0,0\n"
    );
}

#[test]
fn random_arrivals_start_at_zero_never_decrease_and_average_the_mean_gap() {
    let times = random_arrival_times(20_001, Duration::from_millis(20));
    assert_eq!(times.len(), 20_001);
    assert_eq!(times[0], Duration::ZERO);
    assert!(times.is_sorted());
    // 20,000 exponential gaps: the sample mean's standard error is about 0.14 ms.
    let mean_gap_ms = recording::milliseconds(*times.last().unwrap()) / 20_000.0;
    assert!(
        (19.0..21.0).contains(&mean_gap_ms),
        "mean gap {mean_gap_ms} ms"
    );
    assert!(random_arrival_times(0, Duration::from_millis(20)).is_empty());
}

#[test]
fn producer_follows_a_scheduled_arrival_time() {
    let arrival_times = vec![Duration::ZERO, Duration::from_millis(80)];
    let result = run_tasks_at(tasks(2, 10), arrival_times);
    // Thread scheduling may delay either arrival; neither order nor deadline
    // depends on how quickly this machine starts the producer.
    assert!(result.tasks[0].arrival <= result.tasks[1].arrival);
    assert!(result.tasks[1].arrival >= Duration::from_millis(80));
}

#[test]
fn random_durations_are_whole_milliseconds_at_least_one_and_average_the_mean() {
    let mean = Duration::from_millis(200);
    let durations: Vec<u64> = (0..20_000).map(|_| random_duration_ms(mean)).collect();
    assert!(durations.iter().all(|&ms| ms >= 1));
    // 20,000 exponential samples: the sample mean's standard error is about 1.4 ms.
    let average = durations.iter().sum::<u64>() as f64 / durations.len() as f64;
    assert!(
        (190.0..210.0).contains(&average),
        "mean duration {average} ms"
    );
    // Exponential spread: roughly 63% of tasks run shorter than the mean.
    let shorter = durations.iter().filter(|&&ms| ms < 200).count() as f64 / 20_000.0;
    assert!(
        (0.60..0.66).contains(&shorter),
        "share below mean {shorter}"
    );
}

// my test!! 50 jobs all at once and it passes every single time
#[test]
fn burst() {
    let r = run_tasks(tasks(50, 10), Duration::ZERO);
    assert_eq!(r.counters.completed, 50);
    assert!(r.counters.peak_cpu <= 100);
}

#[test]
#[ignore = "runs the full client workload twice"]
fn compare_solution_with_baseline() {
    let workload = workload::generate_workload();
    let reference = engine::run_workload(workload.clone(), Baseline::default()).unwrap();
    let baseline_dir = reference.save_csv().unwrap();
    let solution = engine::run_workload(workload.clone(), Solution::default()).unwrap();

    for report in [&reference, &solution] {
        assert_eq!(report.tasks.len(), workload.tasks.len());
        for ((record, planned), &due) in report
            .tasks
            .iter()
            .zip(&workload.tasks)
            .zip(&workload.arrival_times)
        {
            assert_eq!(record.id, planned.id);
            assert_eq!(record.kind, planned.kind);
            assert_eq!(record.cpu_cost, planned.cpu_cost);
            assert_eq!(record.requested_duration_ms, planned.duration_ms);
            assert!(record.arrival >= due);
        }
        assert!(report.counters.peak_workers <= NUM_WORKERS);
        assert!(report.counters.peak_cpu <= CPU_BUDGET);
        assert_eq!(report.counters.completed, workload.tasks.len());
    }

    let solution_dir = solution.save_csv().unwrap();
    println!(
        "Baseline records: {} | Solution records: {}",
        baseline_dir.display(),
        solution_dir.display()
    );
    let baseline = reference.makespan().as_secs_f64();
    let candidate = solution.makespan().as_secs_f64();
    println!(
        "Same {} jobs | baseline {baseline:.3} s | solution {candidate:.3} s | time saved {:+.2}%",
        workload.tasks.len(),
        100.0 * (baseline - candidate) / baseline
    );
}

// ---------------------------------------------------------------------------
// Regression tests for the three reported bugs. Each one fails on the
// original code and passes with the fix.
// ---------------------------------------------------------------------------

fn task(id: u32, cpu_cost: u32, duration_ms: u64) -> Task {
    Task {
        id,
        kind: if cpu_cost == 35 {
            TaskKind::Cpu
        } else {
            TaskKind::Io
        },
        duration_ms,
        cpu_cost,
    }
}

// The most jobs, and the most total cost, running at the same moment,
// based on the recorded start and finish times.
fn peak_executing(report: &RunReport) -> (usize, u32) {
    let mut peak = (0, 0);
    for probe in &report.tasks {
        let at = probe.start;
        let running = report
            .tasks
            .iter()
            .filter(|t| t.start <= at && at < t.finish);
        let (count, cost) = running.fold((0, 0), |(n, c), t| (n + 1, c + t.cpu_cost));
        peak = (peak.0.max(count), peak.1.max(cost));
    }
    peak
}

// "It feels like only 1 worker is running": each worker held the channel
// lock while its job ran, so jobs ran one at a time.
#[test]
fn regression_workers_run_jobs_in_parallel() {
    let jobs = (1..=8).map(|id| task(id, 10, 200)).collect();
    let report = run_tasks(jobs, Duration::ZERO);
    assert_eq!(report.counters.completed, 8);
    let (peak_jobs, _) = peak_executing(&report);
    assert!(peak_jobs >= 6, "only {peak_jobs} jobs ever ran at once");
    // Run one at a time this takes 1.6 s; with 8 workers it takes about 0.2 s.
    assert!(
        report.makespan() < Duration::from_millis(800),
        "makespan {:?}",
        report.makespan()
    );
}

// "The budget goes over 100 when lots of jobs show up": the budget was only
// counted when a job started, so jobs waiting in the channel weren't counted
// and the manager kept dispatching more.
// On the original code this test still passes, because the single-worker bug
// runs jobs one at a time. With only that bug fixed, it fails.
#[test]
fn regression_burst_of_expensive_jobs_respects_budget() {
    let jobs = (1..=16)
        .map(|id| task(id, if id % 2 == 0 { 35 } else { 10 }, 30))
        .collect();
    let report = run_tasks(jobs, Duration::ZERO);
    assert_eq!(report.counters.completed, 16);
    assert!(report.counters.peak_cpu <= CPU_BUDGET);
    let (_, peak_cost) = peak_executing(&report);
    assert!(
        peak_cost <= CPU_BUDGET,
        "{peak_cost} budget executing at once"
    );
    for sample in &report.samples {
        assert!(sample.counters.cpu_reserved <= CPU_BUDGET);
    }
}

#[test]
fn regression_dispatch_reserves_cost_before_the_worker_starts() {
    let mut counters = Counters::default();
    Solution::on_dispatch(&mut counters, &task(1, 35, 10));
    Solution::on_dispatch(&mut counters, &task(2, 35, 10));
    // Neither job has started, but both should already hold their budget.
    assert_eq!(counters.cpu_reserved, 70);
    assert_eq!(counters.peak_cpu, 70);
    let free = Solution::free_cap(&counters);
    assert_eq!((free.slots, free.budget), (NUM_WORKERS - 2, 30));
    Solution::on_start(&mut counters, &task(1, 35, 10));
    assert_eq!(counters.cpu_reserved, 70, "start must not reserve again");
    assert_eq!(counters.started, 1);
}

// "Jobs stop running if there's a quiet pause": the manager stopped once
// every job that had arrived was done, even though more were still coming.
#[test]
fn regression_manager_keeps_running_through_a_quiet_period() {
    let jobs = (1..=4).map(|id| task(id, 10, 10)).collect();
    let arrivals = [0, 0, 150, 160].map(Duration::from_millis).to_vec();
    let report = run_tasks_at(jobs, arrivals);
    assert_eq!(report.counters.arrived, 4);
    assert_eq!(report.counters.completed, 4);
    assert_eq!(report.tasks.len(), 4);
}

#[test]
fn regression_stop_needs_closed_arrivals_and_an_empty_policy() {
    let all_done = Counters {
        arrived: 3,
        dispatched: 3,
        started: 3,
        completed: 3,
        ..Counters::default()
    };
    assert!(!Solution::should_stop(&all_done, true, false));
    assert!(!Solution::should_stop(&all_done, false, true));
    assert!(Solution::should_stop(&all_done, true, true));
}

// ---------------------------------------------------------------------------
// Tests for the new policy. Real runs take about 40 s and vary from run to
// run, so `simulate` models the engine instead: jobs start immediately and
// take exactly their requested time. This allows comparing policies on many
// workloads in about a second.
// ---------------------------------------------------------------------------

use rand::{Rng, SeedableRng, rngs::StdRng};
use std::cmp::Reverse;
use std::collections::BinaryHeap;

// Same kind of workload as the client's, but seeded so every test run gets the
// same jobs (generate_workload is random each time). A share of `io_share`
// jobs cost 10 and the rest 35; durations average 200 ms and arrival gaps
// average `gap_ms`.
fn seeded_workload(seed: u64, count: u32, io_share: f64, gap_ms: f64) -> Vec<(Task, u64)> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut exponential = |mean: f64| -mean * (1.0 - rng.random::<f64>()).ln();
    let mut at_us = 0.0;
    let mut jobs = Vec::new();
    for id in 1..=count {
        if id > 1 {
            at_us += exponential(gap_ms * 1000.0);
        }
        let duration_ms = exponential(200.0).round().max(1.0) as u64;
        let cost = if exponential(1.0) > -(1.0 - io_share).ln() {
            35
        } else {
            10
        };
        jobs.push((task(id, cost, duration_ms), at_us as u64));
    }
    jobs
}

struct ModelRun {
    makespan_ms: f64,
    mean_wait_ms: f64,
    // Task IDs in the order they were dispatched.
    order: Vec<u32>,
}

// Runs `jobs` (task, arrival time in microseconds) through `policy` the way
// the engine does, and checks the engine's rules on every dispatch.
fn simulate(policy: &mut dyn Policy, jobs: &[(Task, u64)]) -> ModelRun {
    // Events in time order. At equal times, finishes (0) come before arrivals (1).
    let mut events = BinaryHeap::new();
    for (index, (_, at)) in jobs.iter().enumerate() {
        events.push(Reverse((*at, 1, index)));
    }
    let (mut slots, mut budget) = (NUM_WORKERS, CPU_BUDGET);
    let (mut last_finish, mut total_wait, mut order) = (0, 0, Vec::new());
    let mut arrivals_left = jobs.len();
    while let Some(Reverse((now, kind, index))) = events.pop() {
        let task = &jobs[index].0;
        if kind == 0 {
            slots += 1;
            budget += task.cpu_cost;
            last_finish = now;
        } else {
            arrivals_left -= 1;
            policy.push(WaitingTask {
                task: task.clone(),
                arrived_at: Duration::from_micros(now),
            });
        }
        loop {
            let free = Capacity { slots, budget };
            let Some(job) = policy.pop(free, Duration::from_micros(now)) else {
                break;
            };
            assert!(free.fits(&job), "task {} does not fit", job.task.id);
            let index = job.task.id as usize - 1;
            assert_eq!(jobs[index].0.id, job.task.id);
            slots -= 1;
            budget -= job.task.cpu_cost;
            total_wait += now - job.arrived_at.as_micros() as u64;
            order.push(job.task.id);
            events.push(Reverse((now + job.task.duration_ms * 1000, 0, index)));
        }
        let idle = slots == NUM_WORKERS;
        assert!(
            !(idle && arrivals_left == 0 && !policy.is_empty()),
            "policy stalled with {} jobs waiting",
            policy.len()
        );
    }
    assert!(policy.is_empty());
    let mut seen = order.clone();
    seen.sort_unstable();
    assert!(
        seen.iter().copied().eq(1..=jobs.len() as u32),
        "each job once"
    );
    ModelRun {
        makespan_ms: last_finish as f64 / 1000.0,
        mean_wait_ms: total_wait as f64 / 1000.0 / jobs.len().max(1) as f64,
        order,
    }
}

fn waiting(id: u32, cost: u32, duration_ms: u64) -> WaitingTask {
    WaitingTask {
        task: task(id, cost, duration_ms),
        arrived_at: Duration::ZERO,
    }
}

fn pop_id(policy: &mut Solution, slots: usize, budget: u32) -> Option<u32> {
    policy
        .pop(Capacity { slots, budget }, Duration::ZERO)
        .map(|job| job.task.id)
}

#[test]
fn policy_runs_a_job_that_fits_past_one_that_does_not() {
    // Two Cpu jobs are running (6 workers and 30 budget free), so a third can't fit.
    let mut policy = Solution::default();
    policy.push(waiting(1, 35, 100));
    policy.push(waiting(2, 10, 100));
    assert_eq!(pop_id(&mut policy, 6, 30), Some(2));
    assert_eq!(pop_id(&mut policy, 5, 20), None);
    assert_eq!(policy.len(), 1);
    assert_eq!(pop_id(&mut policy, 7, 65), Some(1));
    assert!(policy.is_empty());
}

#[test]
fn policy_packs_two_cpu_jobs_when_cpu_work_dominates() {
    let mut policy = Solution::default();
    for id in 1..=3 {
        policy.push(waiting(id, 35, 100));
    }
    for id in 4..=7 {
        policy.push(waiting(id, 10, 100));
    }
    // Io work 400 ms <= 1.5 x Cpu work 300 ms, so expect 2 Cpu + 3 Io = 100.
    assert_eq!(pop_id(&mut policy, 8, 100), Some(1));
    assert_eq!(pop_id(&mut policy, 7, 65), Some(2));
    assert_eq!(pop_id(&mut policy, 6, 30), Some(4));
    assert_eq!(pop_id(&mut policy, 5, 20), Some(5));
    assert_eq!(pop_id(&mut policy, 4, 10), Some(6));
    assert_eq!(pop_id(&mut policy, 3, 0), None);
}

#[test]
fn policy_spreads_one_cpu_job_among_io_jobs_when_io_work_dominates() {
    let mut policy = Solution::default();
    for id in 1..=2 {
        policy.push(waiting(id, 35, 100));
    }
    for id in 3..=12 {
        policy.push(waiting(id, 10, 100));
    }
    // Io work 1000 ms > 3 x Cpu work 200 ms, so expect 1 Cpu + 6 Io = 95.
    assert_eq!(pop_id(&mut policy, 8, 100), Some(1));
    let mut free = (7, 65);
    for id in 3..=8 {
        assert_eq!(pop_id(&mut policy, free.0, free.1), Some(id));
        free = (free.0 - 1, free.1 - 10);
    }
    assert_eq!(free, (1, 5));
    assert_eq!(pop_id(&mut policy, 1, 5), None);
}

#[test]
fn policy_saves_budget_for_a_cpu_job_instead_of_starving_it() {
    let mut policy = Solution::default();
    policy.push(waiting(1, 35, 100));
    for id in 2..=4 {
        policy.push(waiting(id, 10, 100));
    }
    // Seven Io jobs are running (70 budget) and no Cpu job. The policy should
    // hold Io jobs back until the Cpu job fits instead of letting Io go first.
    assert_eq!(pop_id(&mut policy, 1, 30), None);
    assert_eq!(pop_id(&mut policy, 2, 40), Some(1));
    assert_eq!(pop_id(&mut policy, 1, 5), None);
    assert_eq!(pop_id(&mut policy, 2, 15), Some(2));
}

#[test]
fn policy_keeps_arrival_order_within_a_class() {
    let mut policy = Solution::default();
    for (id, ms) in [(1, 500), (2, 5), (3, 50)] {
        policy.push(waiting(id, 10, ms));
    }
    assert_eq!(pop_id(&mut policy, 8, 100), Some(1));
    assert_eq!(pop_id(&mut policy, 7, 90), Some(2));
    assert_eq!(pop_id(&mut policy, 6, 80), Some(3));
}

#[test]
fn policy_never_returns_a_job_without_a_free_slot() {
    let mut policy = Solution::default();
    policy.push(waiting(1, 0, 10));
    assert_eq!(pop_id(&mut policy, 0, 100), None);
    assert_eq!(pop_id(&mut policy, 1, 0), Some(1));
}

#[test]
fn model_policy_handles_other_cost_mixes() {
    // Other cost mixes (like the client tests use, three costs, zero-cost jobs).
    // Every job must be dispatched once, within the limits, without stalling.
    let mixes: [&[u32]; 5] = [&[10], &[35], &[0, 60], &[10, 35, 60], &[0, 35]];
    for (seed, mix) in mixes.iter().enumerate() {
        let jobs: Vec<_> = seeded_workload(seed as u64, 300, 0.7, 20.0)
            .into_iter()
            .map(|(mut task, at)| {
                task.cpu_cost = mix[task.id as usize % mix.len()];
                (task, at)
            })
            .collect();
        simulate(&mut Solution::default(), &jobs);
    }
}

#[test]
fn model_single_cost_runs_in_arrival_order() {
    let jobs: Vec<_> = (1..=50).map(|id| (task(id, 10, 100), 0)).collect();
    let run = simulate(&mut Solution::default(), &jobs);
    assert!(run.order.iter().copied().eq(1..=50));
}

// 60 workloads like the client's. The policy must beat Baseline on every one and the average wait must not go up.
#[test]
fn model_solution_beats_baseline_on_client_workloads() {
    let (mut saved, mut base_wait, mut wait) = (Vec::new(), 0.0, 0.0);
    for seed in 0..60 {
        let jobs = seeded_workload(seed, 1000, 0.7, 20.0);
        let baseline = simulate(&mut Baseline::default(), &jobs);
        let solution = simulate(&mut Solution::default(), &jobs);
        assert!(
            solution.makespan_ms < baseline.makespan_ms,
            "seed {seed}: {} ms vs baseline {} ms",
            solution.makespan_ms,
            baseline.makespan_ms
        );
        saved.push(1.0 - solution.makespan_ms / baseline.makespan_ms);
        base_wait += baseline.mean_wait_ms;
        wait += solution.mean_wait_ms;
    }
    let mean_saved = saved.iter().sum::<f64>() / saved.len() as f64;
    let worst = saved.iter().copied().fold(f64::INFINITY, f64::min);
    println!(
        "model: mean time saved {:.2}%, worst {:.2}%",
        mean_saved * 100.0,
        worst * 100.0
    );
    assert!(mean_saved > 0.06, "mean time saved {mean_saved}");
    assert!(wait < base_wait);
}

// Other traffic more Cpu, more Io, faster or slower arrivals. The policy is tuned for the client's mix but shouldn't be slower anywhere else.
#[test]
fn model_solution_is_no_slower_than_baseline_on_other_traffic() {
    for (io_share, gap_ms) in [(0.5, 20.0), (0.9, 20.0), (0.7, 10.0), (0.7, 40.0)] {
        for seed in 0..15 {
            let jobs = seeded_workload(100 + seed, 1000, io_share, gap_ms);
            let baseline = simulate(&mut Baseline::default(), &jobs).makespan_ms;
            let solution = simulate(&mut Solution::default(), &jobs).makespan_ms;
            assert!(
                solution <= baseline * 1.005,
                "io {io_share}, gap {gap_ms}, seed {seed}: {solution} vs {baseline}"
            );
        }
    }
}

// The policy in the real engine a mixed burst stays within the budget.
#[test]
fn engine_runs_mixed_burst_with_solution() {
    let jobs = seeded_workload(7, 60, 0.7, 0.0)
        .into_iter()
        .map(|(mut task, _)| {
            task.duration_ms = task.duration_ms.min(40);
            task
        })
        .collect();
    let report = run_tasks(jobs, Duration::ZERO);
    assert_eq!(report.counters.completed, 60);
    assert!(report.counters.peak_cpu <= CPU_BUDGET);
    assert!(peak_executing(&report).1 <= CPU_BUDGET);
}
