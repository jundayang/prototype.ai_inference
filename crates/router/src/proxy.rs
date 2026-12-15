use crate::{config::Config, store::Store};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Priority {
    Low,
    Normal,
    High,
    Critical,
}
impl Priority {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "low" => Some(Self::Low),
            "normal" => Some(Self::Normal),
            "high" => Some(Self::High),
            "critical" => Some(Self::Critical),
            _ => None,
        }
    }
}
#[derive(Clone)]
pub struct App {
    pub config: Arc<Config>,
    pub store: Arc<Store>,
    pub client: reqwest::Client,
    pub active: Arc<Semaphore>,
    pub tier_active: Arc<[Arc<Semaphore>; 4]>,
    pub rates: Arc<[crate::limits::RateLimit; 4]>,
    pub queue: Arc<crate::scheduler::WaitQueue>,
    pub sequence: Arc<std::sync::atomic::AtomicU64>,
    pub ingress: Arc<Semaphore>,
    pub draining: tokio_util::sync::CancellationToken,
    pub abort: tokio_util::sync::CancellationToken,
}
impl App {
    pub fn new(config: Config, store: Arc<Store>) -> anyhow::Result<Self> {
        config.validate()?;
        crate::tls::install_provider();
        let client = reqwest::Client::builder()
            .https_only(true)
            .min_tls_version(reqwest::tls::Version::TLS_1_3)
            .redirect(reqwest::redirect::Policy::none())
            .tls_built_in_root_certs(false)
            .add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(&config.ca)?)?)
            .identity(reqwest::Identity::from_pem(&std::fs::read(
                &config.client_identity,
            )?)?)
            .connect_timeout(Duration::from_millis(config.first_chunk_ms))
            .build()?;
        Ok(Self {
            draining: Default::default(),
            abort: Default::default(),
            active: Arc::new(Semaphore::new(config.max_active)),
            tier_active: Arc::new(config.tier_active.map(|n| Arc::new(Semaphore::new(n)))),
            rates: Arc::new(std::array::from_fn(|_| Default::default())),
            ingress: Arc::new(Semaphore::new(config.max_active + config.max_queue)),
            queue: Arc::default(),
            sequence: Arc::default(),
            config: Arc::new(config),
            store,
            client,
        })
    }
}
pub fn app(state: App) -> Router {
    Router::new()
        .route("/v1/chat/completions", post(handle))
        .route(
            "/metrics",
            get(|State(s): State<App>| async move {
                (
                    [("content-type", "text/plain; version=0.0.4")],
                    crate::telemetry::render(&s),
                )
            }),
        )
        .with_state(state)
}
pub fn error(status: StatusCode, code: &str, id: &str) -> Response {
    let mut response = (
        status,
        axum::Json(serde_json::json!({"error":{"code":code,"message":code}})),
    )
        .into_response();
    response
        .headers_mut()
        .insert("x-request-id", id.parse().unwrap());
    response
}
fn validate(
    headers: &HeaderMap,
    body: &[u8],
    config: &Config,
) -> Result<(Priority, serde_json::Value), (StatusCode, &'static str)> {
    if headers.get_all("x-priority").iter().count() != 1 {
        return Err((StatusCode::BAD_REQUEST, "invalid_priority"));
    }
    let priority = headers
        .get("x-priority")
        .and_then(|s| s.to_str().ok())
        .and_then(Priority::parse)
        .ok_or((StatusCode::BAD_REQUEST, "invalid_priority"))?;
    if let Some(token) = &config.bearer_token {
        if headers.get("authorization").and_then(|s| s.to_str().ok())
            != Some(format!("Bearer {token}").as_str())
        {
            return Err((StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        if priority > Priority::parse(&config.max_priority).unwrap() {
            return Err((StatusCode::FORBIDDEN, "priority_forbidden"));
        }
    }
    if headers
        .get("content-type")
        .and_then(|s| s.to_str().ok())
        .and_then(|s| s.split(';').next())
        .map(str::trim)
        != Some("application/json")
    {
        return Err((StatusCode::BAD_REQUEST, "invalid_content_type"));
    }
    let mut value: serde_json::Value =
        serde_json::from_slice(body).map_err(|_| (StatusCode::BAD_REQUEST, "invalid_json"))?;
    if !value.is_object()
        || value.get("model").and_then(|x| x.as_str()) != Some(&config.model)
        || !value
            .get("messages")
            .and_then(|x| x.as_array())
            .is_some_and(|a| {
                !a.is_empty()
                    && a.iter().all(|m| {
                        m.get("role").and_then(|v| v.as_str()).is_some()
                            && m.get("content").is_some()
                    })
            })
    {
        return Err((StatusCode::BAD_REQUEST, "invalid_request"));
    }
    if value.get("stream").is_some_and(|v| v != true) {
        return Err((StatusCode::BAD_REQUEST, "stream_required"));
    }
    for key in ["max_tokens", "max_completion_tokens"] {
        if value
            .get(key)
            .is_some_and(|v| !v.as_u64().is_some_and(|n| n > 0))
        {
            return Err((StatusCode::BAD_REQUEST, "invalid_token_limit"));
        }
    }
    for (key, max) in [("temperature", 2.0), ("top_p", 1.0)] {
        if value.get(key).is_some_and(|v| {
            !v.as_f64()
                .is_some_and(|n| n.is_finite() && (0.0..=max).contains(&n))
        }) {
            return Err((StatusCode::BAD_REQUEST, "invalid_sampling"));
        }
    }
    value["stream"] = true.into();
    Ok((priority, value))
}
async fn handle(State(state): State<App>, request: Request) -> Response {
    let id = request
        .headers()
        .get("x-request-id")
        .and_then(|h| h.to_str().ok())
        .and_then(|s| uuid::Uuid::parse_str(s).ok())
        .unwrap_or_else(uuid::Uuid::new_v4)
        .to_string();
    let mut record = crate::telemetry::Record::new(id.clone(), state.store.metrics.clone());
    record.priority = request
        .headers()
        .get("x-priority")
        .and_then(|h| h.to_str().ok())
        .and_then(Priority::parse);
    if state.draining.is_cancelled() {
        return record.error(StatusCode::SERVICE_UNAVAILABLE, "shutting_down");
    }
    let _ingress = match state.ingress.clone().try_acquire_owned() {
        Ok(p) => p,
        Err(_) => return record.error(StatusCode::TOO_MANY_REQUESTS, "ingress_limit"),
    };
    let (parts, body) = request.into_parts();
    let read_body = tokio::time::timeout(
        Duration::from_millis(state.config.ingress_ms),
        to_bytes(body, state.config.max_body_bytes),
    );
    let bytes = match tokio::select! { _=state.draining.cancelled()=>return record.error(StatusCode::SERVICE_UNAVAILABLE,"shutting_down"), result=read_body=>result }
    {
        Ok(Ok(b)) => b,
        Ok(Err(_)) => return record.error(StatusCode::PAYLOAD_TOO_LARGE, "body_too_large"),
        Err(_) => return record.error(StatusCode::REQUEST_TIMEOUT, "ingress_timeout"),
    };
    let (priority, value) = match validate(&parts.headers, &bytes, &state.config) {
        Ok(v) => v,
        Err((s, c)) => return record.error(s, c),
    };
    record.priority = Some(priority);
    if !state.rates[priority as usize].allow(state.config.tier_rps[priority as usize]) {
        return record.error(StatusCode::TOO_MANY_REQUESTS, "rate_limit");
    }
    let queue_started = std::time::Instant::now();
    record.queue_started = Some(queue_started);
    let mut attempted = Vec::new();
    let mut admission = match state.admit(priority, &attempted).await {
        Ok(a) => a,
        Err((s, c)) => return record.error(s, c),
    };
    record.queue_us = queue_started.elapsed().as_micros() as u64;
    record.queue_started = None;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(state.config.first_chunk_ms);
    let (first, mut stream, mut tracker) = loop {
        let worker = &admission.pool.workers[admission.index];
        attempted.push(worker.worker_id.clone());
        record.worker = Some(worker.worker_id.clone());
        record.score = Some(admission.pool.scores[admission.index]);
        record.snapshot_age_ms =
            Some((chrono::Utc::now() - admission.pool.updated_at).num_milliseconds());
        record.attempts = attempted.len();
        let upstream = async {
            let response = state
                .client
                .post(format!(
                    "{}/v1/chat/completions",
                    worker.endpoint.trim_end_matches('/')
                ))
                .header("x-request-id", &id)
                .json(&value)
                .send()
                .await
                .map_err(|e| ("dispatch_failed", e.is_connect()))?;
            if !response.status().is_success()
                || !response
                    .headers()
                    .get("content-type")
                    .and_then(|h| h.to_str().ok())
                    .is_some_and(|v| v.starts_with("text/event-stream"))
            {
                return Err(("upstream_rejected", false));
            }
            let mut stream = response.bytes_stream();
            let mut first = Vec::new();
            let mut tracker = crate::sse::Tracker::default();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|_| ("upstream_interrupted", false))?;
                if first.len() + chunk.len() > 65536 {
                    return Err(("first_event_too_large", false));
                }
                tracker.feed(&chunk).map_err(|e| (e, false))?;
                first.extend_from_slice(&chunk);
                if tracker.saw_data {
                    return Ok((bytes::Bytes::from(first), stream, tracker));
                }
            }
            Err(("upstream_empty", false))
        };
        let result = tokio::select! {
            _=state.abort.cancelled()=>return record.error(StatusCode::SERVICE_UNAVAILABLE,"shutting_down"),
            result=tokio::time::timeout_at(deadline,upstream)=>result,
        };
        match result {
            Ok(Ok(result)) => break result,
            Err(_) => {
                admission.lease.failure(
                    state.config.circuit_failures,
                    state.config.circuit_cooldown_ms,
                );
                return record.error(StatusCode::GATEWAY_TIMEOUT, "first_chunk_timeout");
            }
            Ok(Err((code, retryable))) => {
                admission.lease.failure(
                    state.config.circuit_failures,
                    state.config.circuit_cooldown_ms,
                );
                if !retryable
                    || attempted.len() > state.config.max_retries
                    || state.draining.is_cancelled()
                {
                    return record.error(StatusCode::BAD_GATEWAY, code);
                }
                drop(admission);
                state
                    .store
                    .metrics
                    .retries
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::info!(request_id=%id,attempt=attempted.len(),"retry connection failure");
                admission = match tokio::time::timeout_at(
                    deadline,
                    state.admit(priority, &attempted),
                )
                .await
                {
                    Ok(Ok(a)) => a,
                    Ok(Err(_)) => {
                        return record.error(StatusCode::BAD_GATEWAY, "retry_unavailable");
                    }
                    Err(_) => {
                        return record.error(StatusCode::GATEWAY_TIMEOUT, "first_chunk_timeout");
                    }
                };
            }
        }
    };
    record.first_data(tracker.token);
    let body = Body::from_stream(async_stream::stream! {
        let _permit=admission.permit; let _tier_permit=admission.tier_permit; let mut lease=admission.lease;
        if tracker.done { lease.success(); record.finish(0); }
        yield Ok::<_,std::io::Error>(first);
        if tracker.done { return; }
        loop {
            let chunk=tokio::select! { _=state.abort.cancelled()=>{record.finish(7); return;}, chunk=stream.next()=>chunk };
            match chunk {
                Some(Ok(b))=>{
                    if tracker.feed(&b).is_err() { record.finish(6); lease.failure(state.config.circuit_failures,state.config.circuit_cooldown_ms); yield Err(std::io::Error::other("invalid upstream SSE")); return; }
                    if tracker.token { record.content(); }
                    if tracker.done { lease.success(); record.finish(0); }
                    yield Ok(b); if tracker.done { return; }
                }
                _=>{ record.finish(6); lease.failure(state.config.circuit_failures,state.config.circuit_cooldown_ms); yield Err(std::io::Error::other("upstream interrupted")); return; }
            }
        }
    });
    Response::builder()
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .header("x-request-id", id)
        .body(body)
        .unwrap()
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validation_matrix() {
        let config = Config::default();
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        let body = br#"{"model":"mock-model","messages":[{"role":"user","content":"hello"}]}"#;
        assert!(validate(&headers, body, &config).is_err());
        for tier in ["low", "normal", "high", "critical"] {
            headers.insert("x-priority", tier.parse().unwrap());
            assert!(validate(&headers, body, &config).is_ok());
        }
        for bad in [
            br#"{"stream":false}"#.as_slice(),
            b"{",
            br#"{"priority":"high"}"#,
        ] {
            assert!(validate(&headers, bad, &config).is_err());
        }
        let config = Config {
            bearer_token: Some("test-only".into()),
            max_priority: "normal".into(),
            ..config
        };
        assert_eq!(
            validate(&headers, body, &config).unwrap_err().0,
            StatusCode::UNAUTHORIZED
        );
        headers.insert("authorization", "Bearer test-only".parse().unwrap());
        assert_eq!(
            validate(&headers, body, &config).unwrap_err().0,
            StatusCode::FORBIDDEN
        );
    }
}
