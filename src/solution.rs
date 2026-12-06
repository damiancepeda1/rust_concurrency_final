
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{Counters, TaskRecord};
use crate::client::workload::{NUM_WORKERS, Task};
use crate::engine::Pool;

// Store waiting jobs and estimated completion times.
#[derive(Default)]
pub(crate) struct Solution {
    q: VecDeque<WaitingTask>,
    running: Vec<(Duration, u32)>,
}

impl Policy for Solution {
    fn push(&mut self, j: WaitingTask) {
        self.q.push_back(j);
    }

    fn pop(&mut self, f: Capacity, t: Duration) -> Option<WaitingTask> {
        // Remove jobs that are estimated to have finished.
        self.running.retain(|(finish, _)| *finish > t);

        if f.slots == 0 || self.q.is_empty() {
            return None;
        }

        // Prioritize the first waiting job.
        if f.fits(&self.q[0]) {
            let job = self.q.pop_front()?;

            self.running.push((
                t + Duration::from_millis(job.task.duration_ms),
                job.task.cpu_cost,
            ));

            return Some(job);
        }

        // Estimate when the first waiting job can run.
        let head_cost = self.q[0].task.cpu_cost;
        let mut future_budget = f.budget;
        let mut future_slots = f.slots;

        let mut releases = self.running.clone();
        releases.sort_by_key(|(finish, _)| *finish);

        let mut reservation = None;

        for (finish, cost) in releases {
            future_budget += cost;
            future_slots += 1;

            if future_budget >= head_cost && future_slots > 0 {
                reservation = Some(finish);
                break;
            }
        }

        let deadline = reservation?;

        // Find a job that fits without delaying the
        // estimated start of the first waiting job.
        let index = self.q.iter().skip(1).position(|job| {
            if !f.fits(job) {
                return false;
            }

            let finish =
                t + Duration::from_millis(job.task.duration_ms);

            finish <= deadline
                || (future_budget.saturating_sub(job.task.cpu_cost)
                    >= head_cost && future_slots > 1)
        })? + 1;

        let job = self.q.remove(index)?;

        self.running.push((
            t + Duration::from_millis(job.task.duration_ms),
            job.task.cpu_cost,
        ));

        Some(job)
    }

    fn len(&self) -> usize {
        self.q.len()
    }
}

impl Solution {
    // Reserve worker slots and CPU budget during dispatch.
    pub(crate) fn on_dispatch(c: &mut Counters, t: &Task) {
        c.workers_reserved += 1;
        c.dispatched += 1;
        c.cpu_reserved += t.cpu_cost;

        if c.workers_reserved > c.peak_workers {
            c.peak_workers = c.workers_reserved;
        }

        if c.cpu_reserved > c.peak_cpu {
            c.peak_cpu = c.cpu_reserved;
        }
    }

    pub(crate) fn on_start(c: &mut Counters, _t: &Task) {
        c.started += 1;
    }

    // Calculate available worker slots and CPU budget.
    pub(crate) fn free_cap(c: &Counters) -> Capacity {
        Capacity {
            slots: NUM_WORKERS - c.workers_reserved,
            budget: 100 - c.cpu_reserved.min(100),
        }
    }

    // Stop only when the producer is done and
    // no jobs remain waiting.
    pub(crate) fn should_stop(
        _c: &Counters,
        e: bool,
        z: bool,
    ) -> bool {
        e && z
    }

    // Release the receiver mutex before executing a job.
    pub(crate) fn run_worker(
        w: usize,
        rx: Arc<Mutex<mpsc::Receiver<WaitingTask>>>,
        p: Arc<Pool>,
    ) -> Vec<TaskRecord> {
        let mut v = Vec::new();

        loop {
            let received = {
                let receiver = rx.lock().unwrap();
                receiver.recv()
            };

            let x = match received {
                Ok(job) => job,
                Err(_) => break,
            };

            let t = x.task;
            let a = p.start_task(w, &t);

            t.run();

            let b = p.finish_task(w, &t);

            v.push(TaskRecord {
                id: t.id,
                kind: t.kind,
                worker_id: w,
                cpu_cost: t.cpu_cost,
                requested_duration_ms: t.duration_ms,
                arrival: x.arrived_at,
                start: a - p.origin(),
                finish: b - p.origin(),
            });
        }

        v
    }
}
