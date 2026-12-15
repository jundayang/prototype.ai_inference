use crate::{
    proxy::{App, Priority},
    snapshot::Health,
    store::Pool,
};
use rand::{SeedableRng, rngs::SmallRng, seq::SliceRandom};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, OwnedSemaphorePermit};

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Decision {
    Worker(usize),
    Capacity,
    Unavailable,
}
/// Resource-only admission. Distinct uniform sampling; shuffled ties avoid fixed-order herding.
pub fn choose(pool: &Pool, priority: Priority, seed: u64, excluded: &[String]) -> Decision {
    let healthy: Vec<usize> = pool
        .workers
        .iter()
        .enumerate()
        .filter(|(_, w)| w.health == Health::Healthy && !excluded.contains(&w.worker_id))
        .map(|(i, _)| i)
        .collect();
    if healthy.is_empty() {
        return Decision::Unavailable;
    }
    let pressure = healthy
        .iter()
        .map(|&i| pool.workers[i].pressure())
        .sum::<f64>()
        / healthy.len() as f64;
    let threshold = match priority {
        Priority::Low => 0.7,
        Priority::Normal => 0.9,
        _ => 1.0,
    };
    if pressure >= threshold && priority < Priority::High {
        return Decision::Capacity;
    }
    let mut candidates: Vec<usize> = healthy
        .into_iter()
        .filter(|&i| pool.workers[i].pressure() < threshold)
        .collect();
    if candidates.is_empty() {
        return Decision::Capacity;
    }
    let mut rng = SmallRng::seed_from_u64(seed);
    candidates.shuffle(&mut rng);
    let k = match priority {
        Priority::Critical => 4,
        Priority::High => 3,
        _ => 2,
    };
    Decision::Worker(
        *candidates
            .iter()
            .take(k)
            .min_by(|&&a, &&b| pool.scores[a].total_cmp(&pool.scores[b]))
            .unwrap(),
    )
}
#[derive(Default)]
pub struct WaitQueue {
    next: AtomicU64,
    depth: AtomicUsize,
    entries: Mutex<BTreeMap<(std::cmp::Reverse<Priority>, u64), ()>>,
    pub changed: Notify,
}
pub struct Ticket {
    queue: Arc<WaitQueue>,
    key: (std::cmp::Reverse<Priority>, u64),
}
impl WaitQueue {
    pub fn enter(self: &Arc<Self>, priority: Priority, limit: usize) -> Option<Ticket> {
        let mut entries = self.entries.lock().unwrap();
        if entries.len() >= limit {
            return None;
        }
        let key = (
            std::cmp::Reverse(priority),
            self.next.fetch_add(1, Ordering::Relaxed),
        );
        entries.insert(key, ());
        self.depth.fetch_add(1, Ordering::Release);
        Some(Ticket {
            queue: self.clone(),
            key,
        })
    }
    pub fn len(&self) -> usize {
        self.depth.load(Ordering::Acquire)
    }
    pub fn depth(&self, priority: Priority) -> usize {
        self.entries
            .lock()
            .unwrap()
            .keys()
            .filter(|(p, _)| p.0 == priority)
            .count()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
impl Ticket {
    fn first(&self) -> bool {
        self.queue
            .entries
            .lock()
            .unwrap()
            .first_key_value()
            .is_some_and(|(key, _)| *key == self.key)
    }
}
impl Drop for Ticket {
    fn drop(&mut self) {
        self.queue.entries.lock().unwrap().remove(&self.key);
        self.queue.depth.fetch_sub(1, Ordering::Release);
        self.queue.changed.notify_waiters();
    }
}
struct DecisionTimer {
    metrics: Arc<crate::telemetry::Metrics>,
    started: std::time::Instant,
}
impl Drop for DecisionTimer {
    fn drop(&mut self) {
        self.metrics
            .routing
            .observe(self.started.elapsed().as_micros() as u64);
    }
}
struct QueueObservation {
    metrics: Arc<crate::telemetry::Metrics>,
    priority: Priority,
    started: std::time::Instant,
}
impl Drop for QueueObservation {
    fn drop(&mut self) {
        self.metrics.queue[self.priority as usize]
            .observe(self.started.elapsed().as_micros() as u64);
    }
}
pub struct Admission {
    pub pool: Arc<Pool>,
    pub index: usize,
    pub permit: OwnedSemaphorePermit,
    pub tier_permit: OwnedSemaphorePermit,
    pub lease: crate::circuit::Lease,
}
impl App {
    pub async fn admit(
        &self,
        priority: Priority,
        excluded: &[String],
    ) -> Result<Admission, (axum::http::StatusCode, &'static str)> {
        use axum::http::StatusCode as S;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(self.config.queue_ms);
        let mut ticket: Option<Ticket> = None;
        let mut _queue_observation = None;
        loop {
            let decision_timer = DecisionTimer {
                metrics: self.store.metrics.clone(),
                started: std::time::Instant::now(),
            };
            if ticket.is_some() && tokio::time::Instant::now() >= deadline {
                return Err((S::TOO_MANY_REQUESTS, "queue_expired"));
            }
            if self.draining.is_cancelled() {
                return Err((S::SERVICE_UNAVAILABLE, "shutting_down"));
            }
            let pool = self
                .store
                .current
                .load_full()
                .ok_or((S::SERVICE_UNAVAILABLE, "state_unavailable"))?;
            let stale = (chrono::Utc::now() - pool.updated_at).num_milliseconds()
                > self.config.stale_ms as i64;
            if self.store.stale.swap(stale, Ordering::Relaxed) != stale {
                tracing::info!(stale, "snapshot freshness changed");
            }
            if stale && !self.config.stale_fallback {
                return Err((S::SERVICE_UNAVAILABLE, "state_stale"));
            }
            let seed = self
                .sequence
                .fetch_add(1, Ordering::Relaxed)
                .wrapping_add(self.config.seed);
            let mut excluded = excluded.to_vec();
            for (i, w) in pool.workers.iter().enumerate() {
                if !pool.circuits[i].available() {
                    excluded.push(w.worker_id.clone());
                }
            }
            let decision = if stale {
                use rand::seq::IndexedRandom;
                let candidates: Vec<usize> = pool
                    .workers
                    .iter()
                    .enumerate()
                    .filter(|(_, w)| {
                        w.health == Health::Healthy && !excluded.contains(&w.worker_id)
                    })
                    .map(|(i, _)| i)
                    .collect();
                candidates
                    .choose(&mut SmallRng::seed_from_u64(seed))
                    .copied()
                    .map(Decision::Worker)
                    .unwrap_or(Decision::Unavailable)
            } else {
                choose(&pool, priority, seed, &excluded)
            };

            if stale {
                self.store
                    .metrics
                    .stale_fallback
                    .fetch_add(1, Ordering::Relaxed);
            }
            if decision == Decision::Unavailable {
                return Err((S::SERVICE_UNAVAILABLE, "no_workers"));
            }
            if ticket
                .as_ref()
                .map_or_else(|| self.queue.is_empty(), Ticket::first)
                && let Decision::Worker(index) = decision
                && let Ok(permit) = self.active.clone().try_acquire_owned()
                && let Ok(tier_permit) = self.tier_active[priority as usize]
                    .clone()
                    .try_acquire_owned()
            {
                if let Some(lease) = pool.circuits[index].acquire() {
                    return Ok(Admission {
                        pool,
                        index,
                        permit,
                        tier_permit,
                        lease,
                    });
                }
                continue;
            }
            if priority < Priority::High {
                return Err((S::TOO_MANY_REQUESTS, "capacity"));
            }
            if ticket.is_none() {
                _queue_observation = Some(QueueObservation {
                    metrics: self.store.metrics.clone(),
                    priority,
                    started: std::time::Instant::now(),
                });
                ticket = Some(
                    self.queue
                        .enter(priority, self.config.max_queue)
                        .ok_or((S::TOO_MANY_REQUESTS, "queue_full"))?,
                );
                continue;
            }
            drop(decision_timer);
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => return Err((S::TOO_MANY_REQUESTS,"queue_expired")),
                _ = self.store.changed.notified() => {},
                _ = self.draining.cancelled() => return Err((S::SERVICE_UNAVAILABLE,"shutting_down")),
                _ = self.queue.changed.notified() => {},
                _ = tokio::time::sleep(Duration::from_millis(5)) => {},
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn pool(n: usize, pressure: f64) -> Pool {
        let mut s: crate::snapshot::Snapshot =
            serde_json::from_str(include_str!("../../../config/pool.json")).unwrap();
        let w = s.workers[0].clone();
        s.workers = (0..n)
            .map(|i| {
                let mut w = w.clone();
                w.worker_id = i.to_string();
                w.gpu_utilization = pressure;
                w.kv_cache_usage = pressure;
                w.vram_used_ratio = pressure;
                w
            })
            .collect();
        Pool::new(s)
    }
    #[test]
    fn thresholds_health_and_counts() {
        assert_eq!(
            choose(&pool(3, 0.7), Priority::Low, 1, &[]),
            Decision::Capacity
        );
        assert!(matches!(
            choose(&pool(3, 0.7), Priority::Normal, 1, &[]),
            Decision::Worker(_)
        ));
        assert_eq!(
            choose(&pool(3, 0.9), Priority::Normal, 1, &[]),
            Decision::Capacity
        );
        assert_eq!(
            choose(&pool(3, 1.0), Priority::Critical, 1, &[]),
            Decision::Capacity
        );
        let p = pool(1, 0.2);
        let mut s = p.snapshot.clone();
        s.workers[0].queue_depth = 99999;
        assert_eq!(
            choose(&p, Priority::Normal, 1, &[]),
            choose(&Pool::new(s.clone()), Priority::Normal, 1, &[])
        );
        s.workers[0].health = Health::Draining;
        assert_eq!(
            choose(&Pool::new(s), Priority::Critical, 1, &[]),
            Decision::Unavailable
        );
    }
    #[test]
    fn selection_spreads_and_prefers_lower_score() {
        let mut s = pool(8, 0.2).snapshot;
        s.workers[0].gpu_utilization = 0.;
        let p = Pool::new(s);
        let mut shares = [0; 8];
        for seed in 0..8000 {
            if let Decision::Worker(i) = choose(&p, Priority::Normal, seed, &[]) {
                shares[i] += 1;
            }
        }
        assert!(shares.iter().all(|&n| n > 0));
        assert!(shares[0] > 1500 && shares[0] < 2500);
        for seed in 0..100 {
            assert_eq!(
                choose(&pool(1, 0.2), Priority::Critical, seed, &[]),
                Decision::Worker(0)
            );
        }
    }
    #[test]
    fn bounded_priority_fifo_and_cancellation() {
        let q = Arc::new(WaitQueue::default());
        let high = q.enter(Priority::High, 3).unwrap();
        let critical = q.enter(Priority::Critical, 3).unwrap();
        let next = q.enter(Priority::Critical, 3).unwrap();
        assert!(q.enter(Priority::High, 3).is_none());
        assert!(critical.first());
        assert!(!high.first());
        drop(critical);
        assert!(next.first());
        drop(next);
        assert!(high.first());
        drop(high);
        assert!(q.is_empty());
    }
}
