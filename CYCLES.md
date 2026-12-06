# CYCLES.md

## 0. Perplexity

When I started, 7 of the client's 17 tests were failing, and the team had three complaints about the engine. Before changing anything I wanted to know:

- Why was only one worker running at a time?
- Why was the budget going over 100?
- Why was the manager stopping when more jobs were still coming?
- Was FIFO really the best way to schedule jobs?

## 1. Comprehension

After going through `solution.rs`, I found all three complaints were real bugs:

- Workers held the channel lock while running a job, so no other worker could grab one.
- The budget was counted when a job started instead of when it was sent, so it could go over the limit.
- The manager stopped once the jobs it had were done, even if more were coming.

I also looked at how CPU and IO jobs use resources. A typical run needs about 3,500 budget-seconds but only about 200 worker-seconds. So the budget is what limits performance, not the number of workers.

## 2. Engagement

### Attempt 1: Fixing the bugs

- Workers now let go of the lock before running a job.
- The budget is counted when a job is sent.
- The manager waits until all jobs have arrived before stopping.

I added a test for each one. After that, all of the client's tests passed.

### Consultation 1: Talking with Thomas

Before changing the scheduling, I asked Thomas what he had worked on and tried. I wanted to understand why things were done the way they were and avoid redoing work that was already done.

### Attempt 2: Trying different scheduling approaches

With the bugs fixed, I moved on to speed. FIFO can cause extra waiting: if a CPU job at the front doesn't fit in the budget, it blocks IO jobs behind it that could run.

I tried a few approaches:

- **Oldest job that fits:** slower than FIFO.
- **CPU first:** faster on average, but much slower on some workloads.
- **Longest job first:** faster, but short jobs waited too long.
- **Switching between 2 CPU + 3 IO and 1 CPU + 6 IO:** picks the mix based on which kind of job has more work waiting.

The last one worked best. It was about 9% faster on average and wasn't slower on any workload I tested.

### Implementation

I went with the switching approach and built it in `solution.rs`. I added tests to make sure it stays within the limits and beats `Baseline`.

## 3. Discourse

I ran both versions on the same workloads. Results from five runs:

| Baseline | Solution | Improvement |
| -------- | -------- | ----------- |
| 41.8 s   | 37.5 s   | 10.3%       |
| 39.6 s   | 35.9 s   | 9.5%        |
| 41.6 s   | 37.3 s   | 10.5%       |
| 39.2 s   | 36.1 s   | 8.0%        |
| 38.5 s   | 35.1 s   | 8.9%        |

About 9% faster, and jobs spent less time waiting. All of the client's tests pass, and my tests check that the new policy stays within the limits.

## 4. Reflections

- Fixing the bugs didn't make the program fast. I only found the real bottleneck (the budget) after the tests were passing and I looked closer.
- Talking with Thomas helped me understand the earlier decisions instead of changing things blindly.
- Something can be faster on average and still be bad for some workloads. Switching mixes gave a better balance between CPU and IO jobs.
- If I kept going, I'd test it on more kinds of workloads with different amounts of CPU and IO jobs.

Overall, I fixed the bugs, figured out what was slowing things down, and made the engine about 9% faster.
