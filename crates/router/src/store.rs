use crate::snapshot::Snapshot;
use arc_swap::ArcSwapOption;
use std::{sync::Arc, time::Duration};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

pub struct Pool {
    pub snapshot: Snapshot,
    pub scores: Vec<f64>,
    pub circuits: Vec<Arc<crate::circuit::Circuit>>,
}
impl Pool {
    pub fn new(snapshot: Snapshot) -> Self {
        let scores = snapshot.workers.iter().map(|w| w.score()).collect();
        let circuits = snapshot.workers.iter().map(|_| Arc::default()).collect();
        Self {
            snapshot,
            scores,
            circuits,
        }
    }
}
impl std::ops::Deref for Pool {
    type Target = Snapshot;
    fn deref(&self) -> &Snapshot {
        &self.snapshot
    }
}

#[derive(Default)]
pub struct Store {
    pub current: ArcSwapOption<Pool>,
    pub changed: Notify,
    pub metrics: Arc<crate::telemetry::Metrics>,
    pub stale: std::sync::atomic::AtomicBool,
}
impl Store {
    pub fn publish(&self, snapshot: Snapshot) {
        let mut pool = Pool::new(snapshot);
        if let Some(old) = self.current.load_full() {
            for (i, w) in pool.snapshot.workers.iter().enumerate() {
                if let Some(j) = old
                    .workers
                    .iter()
                    .position(|prior| prior.worker_id == w.worker_id)
                {
                    pool.circuits[i] = old.circuits[j].clone();
                }
            }
        }
        self.current.store(Some(Arc::new(pool)));
        self.changed.notify_waiters();
    }
    pub async fn run(self: Arc<Self>, path: String, poll_ms: u64, stop: CancellationToken) {
        let mut interval = tokio::time::interval(Duration::from_millis(poll_ms));
        let mut last_bytes = Vec::new();
        loop {
            tokio::select! { _ = stop.cancelled() => break, _ = interval.tick() => {} }
            let result = async {
                let bytes = tokio::fs::read(&path).await?;
                if bytes == last_bytes {
                    return Ok::<_, anyhow::Error>(());
                }
                let snapshot: Snapshot = serde_json::from_slice(&bytes)?;
                snapshot.validate()?;
                if let Some(current) = self.current.load_full() {
                    anyhow::ensure!(
                        snapshot.updated_at >= current.updated_at,
                        "snapshot moved backward"
                    );
                }
                self.publish(snapshot);
                last_bytes = bytes;
                Ok(())
            }
            .await;
            if let Err(error) = result {
                self.metrics
                    .refresh_failures
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::warn!(%error, "snapshot refresh failed");
            }
        }
    }
}
