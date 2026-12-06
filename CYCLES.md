# Concurrency Final

## Step 0: Perplexity

When I first started the assignment, I ran `cargo test --all-targets` to see how the original program performed. I got 10 passing tests, 7 failing tests, and 1 ignored test.

Looking at the results, I noticed that the CPU budget was not being counted correctly and that the workers were not properly sharing the workload. I needed to figure out what was causing these problems and how I could improve the overall speed of the program.

## Step 1: Comprehension

From what I understood, the program submits 1,000 jobs over time. The manager takes jobs from a waiting queue and distributes them among eight workers. Each job has a CPU cost and execution duration, and the total CPU budget cannot exceed 100.

Every job needs to reserve a worker slot and its CPU budget when dispatched. Those resources should be released when the job finishes.

My goal was to fix the failing tests, make sure the workers could execute jobs concurrently, and improve the execution time compared to Baseline without changing the client's implementation or original tests.

## Step 2: Engagement

The first thing I wanted to address was the seven failing tests:

```
test engine::tests::bad_policy ... FAILED
test engine::tests::budget_wait ... FAILED
test engine::tests::gap ... FAILED
test engine::tests::wake ... FAILED
test tests::cpu_budget_limits_expensive_tasks ... FAILED
test tests::producer_follows_a_scheduled_arrival_time ... FAILED
test tests::workers_accept_tasks_when_arrivals_are_slower_than_processing ... FAILED
```

### Subcycle 1: CPU Budget

#### Attempt

I started by looking at how the CPU budget was being counted. I examined the `on_dispatch()` and `on_start()` functions to understand when the resources were being reserved.

#### Consultation

The comments in the original code helped identify the problem. The worker slot was being reserved during dispatch, but the CPU budget was not reserved until the worker started the job. This allowed the manager to potentially reuse the same budget.

#### Implementation

I moved the following code from `on_start()` to `on_dispatch()`:

```rust
c.cpu_reserved += t.cpu_cost;

if c.cpu_reserved > c.peak_cpu {
    c.peak_cpu = c.cpu_reserved;
}
```

This reserves the CPU budget immediately when a job is dispatched.

After making the change, I ran the tests again and got 14 passing tests, 3 failing tests, and 1 ignored test. This confirmed that the budget correction fixed four of the original failures.

### Subcycle 2: Early Termination

#### Attempt

I looked at the remaining three failing tests and noticed that they involved jobs arriving at different times. I examined the `should_stop()` function and found this condition:

```rust
let d = c.completed > 0 && c.completed == c.arrived;
e && (z || d)
```

#### Consultation

After reviewing the termination logic, I understood that completing the currently arrived jobs did not necessarily mean that the entire workload was finished.

#### Implementation

I replaced the original condition with:

```rust
e && z
```

This makes the manager stop only when the producer is finished and the waiting queue is empty.

I ran the tests again and got 17 passing tests, 0 failing tests, and 1 ignored test. Even though all the original tests were passing, I still needed to address the worker concurrency issue.

### Subcycle 3: Worker Concurrency

#### Attempt

I looked at the `run_worker()` function to understand why the workers were not properly sharing jobs.

The original code used:

```rust
while let Ok(x) = rx.lock().unwrap().recv() {
    // Execute the job
}
```

#### Consultation

The problem was related to the lifetime of the mutex guard. The lock remained held throughout the loop body, preventing other workers from receiving jobs while another worker was executing.

#### Implementation

I changed the receiving operation to:

```rust
loop {
    let received = {
        let receiver = rx.lock().unwrap();
        receiver.recv()
    };

    let x = match received {
        Ok(job) => job,
        Err(_) => break,
    };

    // Execute the job
}
```

This releases the mutex before executing the job, allowing other workers to receive and execute jobs concurrently.

This correction was important because having eight workers would not provide much benefit if the mutex prevented them from working at the same time.

### Subcycle 4: First-Fit Scheduling

#### Attempt

After correcting the original bugs, I wanted to see whether changing the order of the jobs could improve the speed. The original implementation only checked the first waiting job, even if another job could fit.

#### Consultation

First-fit scheduling allows the manager to search through the waiting queue and select the first job that fits within the available resources.

#### Implementation

I changed the `pop()` function to:

```rust
fn pop(&mut self, f: Capacity, _t: Duration)
    -> Option<WaitingTask>
{
    let index = self.q.iter().position(|job| f.fits(job))?;
    self.q.remove(index)
}
```

After running the benchmark, I found that this approach was slower than Baseline.

I expected the opposite because more jobs could execute whenever resources were available. However, one possible problem was that smaller jobs were being executed earlier while expensive jobs accumulated toward the end.

### Subcycle 5: Longest-Job-First

#### Attempt

Since first-fit did not improve the speed, I experimented with prioritizing longer jobs to prevent them from accumulating toward the end of the workload.

#### Consultation

I looked at how Rust iterators could filter the jobs that fit and select the one with the longest execution duration.

#### Implementation

```rust
let index = self.q.iter()
    .enumerate()
    .filter(|(_, job)| f.fits(job))
    .max_by_key(|(_, job)| job.task.duration_ms)
    .map(|(index, _)| index)?;

self.q.remove(index)
```

I ran the benchmark and got:

- Baseline: 41.524 seconds
- Solution: 42.475 seconds
- Time saved: -2.29%

This approach was also slower than Baseline. Looking at the results, I realized that prioritizing execution duration alone was not enough.

### Subcycle 6: Highest-Cost-First

#### Attempt

The next approach I tested was prioritizing jobs with the highest CPU cost. I wanted to see whether executing expensive jobs earlier would improve the overall performance.

#### Consultation

This approach was similar to the previous one, but instead of selecting jobs based on duration, the selection was based on CPU cost.

#### Implementation

```rust
let index = self.q.iter()
    .enumerate()
    .filter(|(_, job)| f.fits(job))
    .max_by_key(|(_, job)| job.task.cpu_cost)
    .map(|(index, _)| index)?;

self.q.remove(index)
```

After running another benchmark, I got:

- Baseline: 40.947 seconds
- Solution: 42.663 seconds
- Time saved: -4.19%

Once again, the program completed all 1,000 jobs but was slower than Baseline.

After comparing the results of the previous experiments, I understood that the scheduling policy needed to consider both CPU cost and execution duration.

### Subcycle 7: Backfilling

#### Attempt

After the previous scheduling experiments, I wanted to find an approach that would allow jobs to cut in line without unnecessarily delaying the first waiting job.

#### Consultation

With some assistance, I explored a scheduling algorithm called backfilling. This approach estimates when enough resources will become available for the first waiting job and allows other jobs to execute in the meantime.

#### Implementation

I added a vector to the `Solution` structure to keep track of estimated completion times and CPU costs.

```rust
#[derive(Default)]
pub(crate) struct Solution {
    q: VecDeque<WaitingTask>,
    running: Vec<(Duration, u32)>,
}
```

The program estimates when enough resources will become available for the first waiting job. It then uses the following condition to determine whether another job can execute:

```rust
finish <= deadline
    || (future_budget.saturating_sub(job.task.cpu_cost)
        >= head_cost && future_slots > 1)
```

This allows another job to execute if it is expected to finish before the deadline or leave enough resources available for the first waiting job.

During implementation, I ran into compilation errors because I accidentally removed the `len()` function and misplaced some closing brackets. After reviewing the compiler errors and correcting the implementation structure, I was able to compile the program successfully.

I ran the benchmark again and got:

- Baseline: 39.218 seconds
- Solution: 35.355 seconds
- Time saved: +9.85%
- Completed jobs: 1,000 out of 1,000

After reviewing these results and comparing them with my previous experiments, I decided to keep backfilling as my final implementation.

### Subcycle 8: Additional Tests

#### Attempt

I wanted to make sure that the workers were actually executing jobs concurrently and that the CPU budget was being managed correctly.

#### Consultation

Since the original tests passed before the worker mutex was fixed, I understood that additional tests were necessary to verify the corrections.

#### Implementation

The first test I added checks whether jobs executed by different workers overlap.

```rust
#[test]
fn workers_execute_tasks_concurrently() {
    let result = run_tasks(tasks(8, 10), Duration::ZERO);

    assert_eq!(result.counters.completed, 8);

    let overlap = result.tasks.iter().enumerate().any(|(i, a)| {
        result.tasks.iter().skip(i + 1).any(|b| {
            a.worker_id != b.worker_id
                && a.start < b.finish
                && b.start < a.finish
        })
    });

    assert!(overlap, "Workers should execute jobs concurrently");
}
```

The second test, `mixed_cost_tasks_respect_budget()`, creates 30 jobs with different CPU costs and checks that the program does not exceed the CPU budget or worker limits. It also checks that all resources are released after completion.

I ran the test suite again and confirmed that both additional tests passed.

My final verified results were 19 passing tests, 0 failing tests, and 1 ignored benchmark.

## Step 3: Discourse

### Person 1: Jaime

When comparing my solution with Jaime's, we both fixed the same three problems: the worker mutex, CPU budget reservation, and premature termination.

What we did differently was how we tried to improve the speed. Jaime attempted first-fit scheduling but found that it made his program slower, so he kept the original scheduling order. I experienced the same problem but continued experimenting until I implemented backfilling.

Jaime's approach also showed me the importance of adding tests that specifically check worker concurrency because the original tests did not fully detect that problem.

### Person 2: Davidetta

Davidetta and I also addressed the same three original problems. However, Davidetta implemented first-fit scheduling and reported a 12.26% improvement, while my first-fit implementation was slower than Baseline.

Davidetta also considered separating CPU and IO jobs into different queues and prioritizing shorter jobs. My final approach instead used backfilling to estimate when resources would become available.

Davidetta's solution made me realize that the same scheduling algorithm can produce different results depending on the workload and that there are multiple ways to improve resource utilization.

## Step 4: Reflections

### What I learned

I learned how important mutex scope and resource management are in concurrent programming. In previous assignments, I had already worked with threads, `Arc`, and `Mutex`, but I did not realize how much keeping a lock longer than necessary could affect the performance of a program.

I also learned that scheduling decisions need to consider more than just the resources available at that moment.

### What was hardest

The hardest part was improving the speed after correcting the original bugs. I expected first-fit, longest-job-first, and highest-cost-first to improve performance, but all three ended up being slower than Baseline in my experiments.

I also struggled with some of the Rust syntax when implementing backfilling. By reviewing the compiler errors, making corrections, and running the tests again, I was eventually able to get the program working.

### What surprised me

What surprised me was that all the original tests passed even though the workers still had a concurrency problem. This made me realize that passing tests does not necessarily mean a program is working as efficiently as possible.

I was also surprised that allowing jobs to cut in line could actually make the program slower.

### What I would do next

If I continued working on this assignment, I would try to improve the accuracy of the estimated completion times used in backfilling.

I would also run more benchmarks to determine whether the performance improvement remains consistent across different workloads.

## Disclaimer

I used AI assistance when I needed help understanding certain bugs, Rust syntax, and scheduling implementations. I applied the changes in my repository, ran the tests and benchmarks, compared the results, and determined which implementation to keep.

## Overall

Overall, this assignment helped me better understand concurrency and how resource management and scheduling can affect the performance of a program.

It also taught me the importance of experimenting with different approaches instead of assuming that the first solution will work. Even though several of my scheduling experiments failed to improve the speed, they helped me understand the problem better.

My final implementation passed all 19 active tests and completed the same 1,000 jobs 9.85% faster than Baseline in my final recorded benchmark.

## Final Results

| Scheduling Approach | Baseline | Solution | Time Saved |
|---|---:|---:|---:|
| Longest-job-first | 41.524 s | 42.475 s | -2.29% |
| Highest-cost-first | 40.947 s | 42.663 s | -4.19% |
| Backfilling | 39.218 s | 35.355 s | +9.85% |

- Tests passed: 19
- Tests failed: 0
- Additional tests: 2
- Jobs completed: 1,000
- Total time saved: 3.863 seconds
