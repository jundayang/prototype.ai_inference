use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub listen: String,
    pub snapshot_path: String,
    pub cert: String,
    pub key: String,
    pub ca: String,
    pub client_identity: String,
    pub model: String,
    pub poll_ms: u64,
    pub stale_ms: u64,
    pub max_body_bytes: usize,
    pub ingress_ms: u64,
    pub first_chunk_ms: u64,
    pub max_active: usize,
    pub tier_active: [usize; 4],
    pub tier_rps: [u32; 4],
    pub max_queue: usize,
    pub queue_ms: u64,
    pub max_retries: usize,
    pub circuit_failures: u32,
    pub circuit_cooldown_ms: u64,
    pub drain_ms: u64,
    pub shutdown_flush_ms: u64,
    pub stale_fallback: bool,
    pub seed: u64,
    pub bearer_token: Option<String>,
    pub max_priority: String,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:8443".into(),
            snapshot_path: "run/snapshot.json".into(),
            cert: ".dev-certs/server.pem".into(),
            key: ".dev-certs/server.key".into(),
            ca: ".dev-certs/ca.pem".into(),
            client_identity: ".dev-certs/router-identity.pem".into(),
            model: "mock-model".into(),
            poll_ms: 100,
            stale_ms: 3000,
            max_body_bytes: 1024 * 1024,
            ingress_ms: 5000,
            first_chunk_ms: 5000,
            max_active: 512,
            tier_active: [128, 256, 384, 512],
            tier_rps: [0; 4],
            max_queue: 128,
            queue_ms: 1000,
            max_retries: 1,
            circuit_failures: 3,
            circuit_cooldown_ms: 1000,
            drain_ms: 5000,
            shutdown_flush_ms: 100,
            stale_fallback: false,
            seed: 42,
            bearer_token: None,
            max_priority: "critical".into(),
        }
    }
}
impl Config {
    pub fn load(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let config: Self = serde_json::from_slice(&std::fs::read(path)?)?;
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.poll_ms > 0
                && self.stale_ms > 0
                && self.max_active > 0
                && self.max_body_bytes > 0
                && self.first_chunk_ms > 0
                && self.ingress_ms > 0
                && self.circuit_failures > 0,
            "limits must be positive"
        );
        anyhow::ensure!(
            ["low", "normal", "high", "critical"].contains(&self.max_priority.as_str()),
            "invalid maximum priority"
        );
        anyhow::ensure!(
            self.max_active
                .checked_add(self.max_queue)
                .is_some_and(|n| n <= tokio::sync::Semaphore::MAX_PERMITS),
            "concurrency limits overflow"
        );
        anyhow::ensure!(
            self.tier_active
                .iter()
                .all(|&n| n > 0 && n <= tokio::sync::Semaphore::MAX_PERMITS),
            "invalid tier concurrency"
        );
        for ms in [
            self.poll_ms,
            self.stale_ms,
            self.ingress_ms,
            self.first_chunk_ms,
            self.queue_ms,
            self.circuit_cooldown_ms,
            self.drain_ms,
            self.shutdown_flush_ms,
        ] {
            anyhow::ensure!(ms <= 86_400_000, "time limits must be at most one day");
        }
        anyhow::ensure!(self.circuit_cooldown_ms > 0, "cooldown must be positive");
        let _: std::net::SocketAddr = self.listen.parse()?;
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn defaults_and_limits() {
        assert!(Config::default().validate().is_ok());
        assert!(
            Config {
                max_active: 0,
                ..Config::default()
            }
            .validate()
            .is_err()
        );
        assert!(serde_json::from_str::<Config>(r#"{"typo":1}"#).is_err());
    }
}
