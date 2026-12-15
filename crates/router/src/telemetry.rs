use crate::proxy::{App, Priority};
use std::{
    fmt::Write,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};
const BOUNDS: [u64; 12] = [
    10,
    50,
    100,
    500,
    1000,
    5000,
    10000,
    50000,
    100000,
    500000,
    1000000,
    u64::MAX,
];
#[derive(Default)]
pub struct Histogram {
    buckets: [AtomicU64; 12],
    sum: AtomicU64,
}
impl Histogram {
    pub fn observe(&self, us: u64) {
        self.sum.fetch_add(us, Ordering::Relaxed);
        for (b, &limit) in self.buckets.iter().zip(&BOUNDS) {
            if us <= limit {
                b.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    fn render(&self, out: &mut String, name: &str, labels: &str) {
        for (b, &limit) in self.buckets.iter().zip(&BOUNDS) {
            let le = if limit == u64::MAX {
                "+Inf".into()
            } else {
                (limit as f64 / 1e6).to_string()
            };
            let _ = writeln!(
                out,
                "{name}_seconds_bucket{{{labels}le=\"{le}\"}} {}",
                b.load(Ordering::Relaxed)
            );
        }
        let _ = writeln!(
            out,
            "{name}_seconds_sum{{{}}} {}\n{name}_seconds_count{{{}}} {}",
            labels.trim_end_matches(','),
            self.sum.load(Ordering::Relaxed) as f64 / 1e6,
            labels.trim_end_matches(','),
            self.buckets[11].load(Ordering::Relaxed)
        );
    }
}
#[derive(Default)]
pub struct Metrics {
    pub outcomes: [[AtomicU64; 8]; 5],
    pub end_to_end: [[Histogram; 8]; 5],
    pub routing: Histogram,
    pub queue: [Histogram; 4],
    pub first_data: [Histogram; 4],
    pub ttft: [Histogram; 4],
    pub retries: AtomicU64,
    pub refresh_failures: AtomicU64,
    pub stale_fallback: AtomicU64,
}
const TIERS: [&str; 5] = ["low", "normal", "high", "critical", "invalid"];
const OUTCOMES: [&str; 8] = [
    "complete",
    "canceled",
    "rejected",
    "capacity",
    "unavailable",
    "timeout",
    "upstream_failed",
    "shutdown",
];
pub struct Record {
    pub id: String,
    pub priority: Option<Priority>,
    pub worker: Option<String>,
    pub score: Option<f64>,
    pub snapshot_age_ms: Option<i64>,
    pub attempts: usize,
    pub started: Instant,
    pub queue_us: u64,
    pub queue_started: Option<Instant>,
    pub first_data_us: Option<u64>,
    pub ttft_us: Option<u64>,
    pub outcome: usize,
    pub status: u16,
    metrics: Arc<Metrics>,
}
impl Record {
    pub fn new(id: String, metrics: Arc<Metrics>) -> Self {
        Self {
            id,
            metrics,
            priority: None,
            worker: None,
            score: None,
            snapshot_age_ms: None,
            attempts: 0,
            started: Instant::now(),
            queue_us: 0,
            queue_started: None,
            first_data_us: None,
            ttft_us: None,
            outcome: 1,
            status: 0,
        }
    }
    pub fn error(
        &mut self,
        status: axum::http::StatusCode,
        code: &str,
    ) -> axum::response::Response {
        self.status = status.as_u16();
        self.outcome = match self.status {
            429 => 3,
            503 => {
                if code == "shutting_down" {
                    7
                } else {
                    4
                }
            }
            408 | 504 => 5,
            502 => 6,
            _ => 2,
        };
        crate::proxy::error(status, code, &self.id)
    }
    pub fn first_data(&mut self, token: bool) {
        self.status = 200;
        self.first_data_us = Some(self.started.elapsed().as_micros() as u64);
        if token {
            self.content();
        }
    }
    pub fn finish(&mut self, outcome: usize) {
        self.outcome = outcome;
    }
    pub fn content(&mut self) {
        if self.ttft_us.is_none() {
            self.ttft_us = Some(self.started.elapsed().as_micros() as u64);
        }
    }
}
impl Drop for Record {
    fn drop(&mut self) {
        if let Some(started) = self.queue_started {
            self.queue_us = started.elapsed().as_micros() as u64;
        }
        let tier = self.priority.map(|p| p as usize).unwrap_or(4);
        let elapsed = self.started.elapsed().as_micros() as u64;
        self.metrics.outcomes[tier][self.outcome].fetch_add(1, Ordering::Relaxed);
        self.metrics.end_to_end[tier][self.outcome].observe(elapsed);
        if tier < 4 {
            if let Some(us) = self.first_data_us {
                self.metrics.first_data[tier].observe(us);
            }
            if let Some(us) = self.ttft_us {
                self.metrics.ttft[tier].observe(us);
            }
        }
        tracing::info!(request_id=%self.id,priority=TIERS[tier],worker=?self.worker,score=?self.score,snapshot_age_ms=?self.snapshot_age_ms,attempts=self.attempts,queue_us=self.queue_us,first_data_us=?self.first_data_us,ttft_us=?self.ttft_us,end_to_end_us=elapsed,status=self.status,outcome=OUTCOMES[self.outcome],"request completed");
    }
}
pub fn render(state: &App) -> String {
    let m = &state.store.metrics;
    let mut out = String::new();
    for (tier, &label) in TIERS.iter().enumerate() {
        for (outcome, &name) in OUTCOMES.iter().enumerate() {
            let _ = writeln!(
                out,
                "router_requests_total{{tier=\"{label}\",outcome=\"{name}\"}} {}",
                m.outcomes[tier][outcome].load(Ordering::Relaxed)
            );
            m.end_to_end[tier][outcome].render(
                &mut out,
                "router_end_to_end",
                &format!("tier=\"{label}\",outcome=\"{name}\","),
            );
        }
    }
    m.routing.render(&mut out, "router_routing", "");
    for (i, label) in TIERS.iter().take(4).enumerate() {
        for (name, h) in [
            ("queue", &m.queue[i]),
            ("first_data", &m.first_data[i]),
            ("ttft", &m.ttft[i]),
        ] {
            h.render(
                &mut out,
                &format!("router_{name}"),
                &format!("tier=\"{label}\","),
            );
        }
    }
    for (name, value) in [
        ("retries_total", m.retries.load(Ordering::Relaxed)),
        (
            "snapshot_refresh_failures_total",
            m.refresh_failures.load(Ordering::Relaxed),
        ),
        (
            "stale_fallback_total",
            m.stale_fallback.load(Ordering::Relaxed),
        ),
        ("queue_depth", state.queue.len() as u64),
        (
            "active_streams",
            (state.config.max_active - state.active.available_permits()) as u64,
        ),
    ] {
        let _ = writeln!(out, "router_{name} {value}");
    }
    for (index, priority) in [
        Priority::Low,
        Priority::Normal,
        Priority::High,
        Priority::Critical,
    ]
    .iter()
    .enumerate()
    {
        let _ = writeln!(
            out,
            "router_queue_depth_by_tier{{tier=\"{}\"}} {}",
            TIERS[index],
            state.queue.depth(*priority)
        );
        let _ = writeln!(
            out,
            "router_active_by_tier{{tier=\"{}\"}} {}",
            TIERS[index],
            state.config.tier_active[index] - state.tier_active[index].available_permits()
        );
    }
    if let Some(pool) = state.store.current.load_full() {
        let _ = writeln!(
            out,
            "router_snapshot_age_seconds {}",
            (chrono::Utc::now() - pool.updated_at)
                .num_milliseconds()
                .max(0) as f64
                / 1000.
        );
        let eligible = pool
            .workers
            .iter()
            .enumerate()
            .filter(|(i, w)| {
                w.health == crate::snapshot::Health::Healthy && pool.circuits[*i].available()
            })
            .count();
        let _ = writeln!(out, "router_eligible_workers {eligible}");
        for (i, w) in pool.workers.iter().enumerate() {
            let label = serde_json::to_string(&w.worker_id).unwrap();
            for (name, value) in [
                ("gpu", w.gpu_utilization),
                ("kv", w.kv_cache_usage),
                ("vram", w.vram_used_ratio),
                ("queue_depth", w.queue_depth as f64),
                ("queue_ms", w.estimated_queue_time_ms as f64),
                ("circuit_open", pool.circuits[i].is_open() as u8 as f64),
            ] {
                let _ = writeln!(out, "router_worker_{name}{{worker={label}}} {value}");
            }
        }
    }
    out
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn record_counts_once_and_cancellation_has_no_success() {
        let metrics = Arc::new(Metrics::default());
        let mut r = Record::new("test".into(), metrics.clone());
        r.priority = Some(Priority::High);
        drop(r);
        assert_eq!(metrics.outcomes[2][1].load(Ordering::Relaxed), 1);
        assert_eq!(metrics.outcomes[2][0].load(Ordering::Relaxed), 0);
    }
}
