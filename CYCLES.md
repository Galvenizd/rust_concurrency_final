# CYCLES.md

## Cycle 0: Identifying the problems

When I first tested the original code, 7 out of the client's 17 tests were failing. After looking into the issues, I found that all three complaints from the team were valid bugs in `solution.rs`.

## Cycle 1: Fixing the bugs

I started by addressing the three main issues:

- **Only one worker running:** The worker was holding onto the channel lock while executing a job, which prevented other workers from picking up work. I changed it so the lock is released before the job runs.
- **Budget going over 100:** The budget was being counted when a job started instead of when it was sent. I moved the accounting to the point where jobs are dispatched.
- **Manager stopping after a pause:** The manager would shut down once all currently received jobs were finished, even if more jobs were still on the way. I changed it so it waits until all jobs have arrived before stopping.

I also added a test for each issue. After these changes, all of the client's tests were passing.

## Cycle 2: Finding the bottleneck

Once the bugs were fixed, I started looking at what was actually limiting performance. The main finding was that the budget runs out much faster than the workers do. A typical run needs around 3,500 budget-seconds but only about 200 worker-seconds, so making better use of the available budget became the main priority.

The original FIFO approach was not always making the best use of that budget. For example, a CPU job at the front of the queue could block IO jobs that were ready to run and had enough available budget. The same problem could happen when one type of job had plenty of work left while the other type was running low.

## Cycle 3: Testing different scheduling approaches

I built a simulation of the engine so I could test different scheduling policies across a variety of workloads before settling on one.

Here are some of the approaches I tried:

- **Oldest job that fits:** This ended up being slower than FIFO.
- **CPU first:** Improved average performance, but caused some workloads to run significantly slower.
- **Longest job first:** Improved overall speed, but made shorter jobs wait too long.
- **Alternating CPU and IO capacity:** I tested switching between a 2 CPU + 3 IO allocation and a 1 CPU + 6 IO allocation depending on which type of job had more work waiting.

The last approach gave me the best balance. It was around 9% faster on average without making any of the tested workloads slower. I decided to move forward with it.

## Cycle 4: Implementation and testing

After choosing the scheduling policy, I implemented it in `solution.rs`. I also added tests to make sure the scheduler stayed within the resource limits and performed better than the original `Baseline`.

I then ran both versions using the same workloads to compare their actual execution times.

| Baseline | Solution | Improvement |
| -------- | -------- | ----------- |
| 41.8 s   | 37.5 s   | 10.3%       |
| 39.6 s   | 35.9 s   | 9.5%        |
| 41.6 s   | 37.3 s   | 10.5%       |
| 39.2 s   | 36.1 s   | 8.0%        |
| 38.5 s   | 35.1 s   | 8.9%        |

Across these runs, the new implementation was about 9% faster than the baseline. It also reduced average job waiting time.

Overall, I was able to fix the original concurrency and scheduling issues, identify where the performance was being lost, and test different approaches before implementing the one that gave the best results. The final solution passes the client's tests and shows a consistent performance improvement over the original implementation.
