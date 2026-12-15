use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Health {
    Healthy,
    Unhealthy,
    Draining,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Worker {
    pub worker_id: String,
    pub endpoint: String,
    pub health: Health,
    pub gpu_utilization: f64,
    pub vram_used_ratio: f64,
    pub kv_cache_usage: f64,
    pub queue_depth: u64,
    pub estimated_queue_time_ms: u64,
}
impl Worker {
    pub fn score(&self) -> f64 {
        0.3 * self.gpu_utilization
            + 0.4 * self.kv_cache_usage.max(self.vram_used_ratio)
            + 0.3 * (self.estimated_queue_time_ms as f64 / 1000.).min(1.)
    }
    pub fn pressure(&self) -> f64 {
        self.gpu_utilization
            .max(self.kv_cache_usage)
            .max(self.vram_used_ratio)
            .max((self.estimated_queue_time_ms as f64 / 1000.).min(1.))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Snapshot {
    pub updated_at: DateTime<Utc>,
    pub workers: Vec<Worker>,
}
impl Snapshot {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.updated_at <= Utc::now() + chrono::Duration::seconds(1),
            "future timestamp"
        );
        anyhow::ensure!(self.workers.len() <= 4096, "worker limit exceeded");
        let mut ids = HashSet::new();
        for w in &self.workers {
            anyhow::ensure!(
                !w.worker_id.is_empty()
                    && w.worker_id.len() <= 64
                    && w.worker_id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
                    && ids.insert(&w.worker_id),
                "duplicate or empty worker ID"
            );
            let url = reqwest::Url::parse(&w.endpoint)?;
            anyhow::ensure!(
                url.scheme() == "https"
                    && url.host_str().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none()
                    && url.path() == "/",
                "worker endpoint must be an HTTPS origin"
            );
            for value in [w.gpu_utilization, w.vram_used_ratio, w.kv_cache_usage] {
                anyhow::ensure!(
                    value.is_finite() && (0. ..=1.).contains(&value),
                    "invalid utilization"
                );
            }
        }
        Ok(())
    }
    pub async fn publish(&self, path: &std::path::Path) -> anyhow::Result<()> {
        self.validate()?;
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let tmp = path.with_extension("tmp");
        tokio::fs::write(&tmp, serde_json::to_vec(self)?).await?;
        tokio::fs::rename(tmp, path).await?;
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    pub fn fixture() -> Snapshot {
        serde_json::from_str(&format!(r#"{{"updated_at":"{}","workers":[{{"worker_id":"w1","endpoint":"https://localhost:9443","health":"healthy","gpu_utilization":0.2,"vram_used_ratio":0.2,"kv_cache_usage":0.2,"queue_depth":0,"estimated_queue_time_ms":0}}]}}"#, Utc::now().to_rfc3339())).unwrap()
    }
    #[tokio::test]
    async fn atomic_roundtrip_and_validation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut s = fixture();
        s.publish(&path).await.unwrap();
        let parsed: Snapshot =
            serde_json::from_slice(&tokio::fs::read(path).await.unwrap()).unwrap();
        parsed.validate().unwrap();
        s.workers.push(s.workers[0].clone());
        assert!(s.validate().is_err());
        s.workers.pop();
        s.workers[0].endpoint = "http://localhost".into();
        assert!(s.validate().is_err());
    }
}
