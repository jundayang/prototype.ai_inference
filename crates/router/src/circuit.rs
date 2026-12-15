use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    time::Instant,
};
fn now_ms() -> u64 {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_millis() as u64
}
#[derive(Default)]
pub struct Circuit {
    worker_id: String,
    failures: AtomicU32,
    until: AtomicU64,
    probe: AtomicBool,
}
pub struct Lease {
    circuit: Arc<Circuit>,
    trial: bool,
    generation: u64,
    reported: bool,
}
impl Circuit {
    pub fn new(worker_id: String) -> Self {
        Self {
            worker_id,
            ..Self::default()
        }
    }
    pub fn available(&self) -> bool {
        let until = self.until.load(Ordering::Acquire);
        until == 0 || (until <= now_ms() && !self.probe.load(Ordering::Acquire))
    }
    pub fn acquire(self: &Arc<Self>) -> Option<Lease> {
        let until = self.until.load(Ordering::Acquire);
        let trial = until != 0;
        if trial
            && (until > now_ms()
                || self
                    .probe
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                    .is_err())
        {
            return None;
        }
        Some(Lease {
            circuit: self.clone(),
            trial,
            generation: until,
            reported: false,
        })
    }
    pub fn is_open(&self) -> bool {
        self.until.load(Ordering::Acquire) != 0
    }
}
impl Lease {
    pub fn success(&mut self) {
        if self.trial {
            if self
                .circuit
                .until
                .compare_exchange(self.generation, 0, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                self.circuit.failures.store(0, Ordering::Release);
                tracing::info!(worker=%self.circuit.worker_id,"circuit recovered");
            }
        } else if !self.circuit.is_open() {
            self.circuit.failures.store(0, Ordering::Release);
        }
        self.reported = true;
        if self.trial {
            self.circuit.probe.store(false, Ordering::Release);
        }
    }
    pub fn failure(&mut self, threshold: u32, cooldown_ms: u64) {
        if self.trial || self.circuit.failures.fetch_add(1, Ordering::AcqRel) + 1 >= threshold {
            self.circuit
                .until
                .fetch_max(now_ms().saturating_add(cooldown_ms), Ordering::AcqRel);
            tracing::warn!(worker=%self.circuit.worker_id,"circuit opened");
        }
        self.reported = true;
        if self.trial {
            self.circuit.probe.store(false, Ordering::Release);
        }
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        if self.trial && !self.reported {
            self.circuit.probe.store(false, Ordering::Release);
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn opens_trials_recovers_and_cancellation_is_neutral() {
        let c = Arc::new(Circuit::default());
        drop(c.acquire().unwrap());
        assert!(!c.is_open());
        c.acquire().unwrap().failure(1, 10);
        assert!(!c.available());
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        let probe = c.acquire().unwrap();
        assert!(c.acquire().is_none());
        drop(probe);
        c.acquire().unwrap().success();
        assert!(!c.is_open());
        assert!(c.available());
    }
}
