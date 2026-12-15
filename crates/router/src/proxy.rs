use crate::{config::Config, snapshot::Health, store::Store};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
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
}
impl App {
    pub fn new(config: Config, store: Arc<Store>) -> anyhow::Result<Self> {
        config.validate()?;
        crate::tls::install_provider();
        let client = reqwest::Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .tls_built_in_root_certs(false)
            .add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(&config.ca)?)?)
            .identity(reqwest::Identity::from_pem(&std::fs::read(
                &config.client_identity,
            )?)?)
            .connect_timeout(Duration::from_millis(config.first_chunk_ms))
            .build()?;
        Ok(Self {
            active: Arc::new(Semaphore::new(config.max_active)),
            config: Arc::new(config),
            store,
            client,
        })
    }
}
pub fn app(state: App) -> Router {
    Router::new()
        .route("/v1/chat/completions", post(handle))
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
    let (parts, body) = request.into_parts();
    let bytes = match tokio::time::timeout(
        Duration::from_millis(state.config.ingress_ms),
        to_bytes(body, state.config.max_body_bytes),
    )
    .await
    {
        Ok(Ok(b)) => b,
        Ok(Err(_)) => return error(StatusCode::PAYLOAD_TOO_LARGE, "body_too_large", &id),
        Err(_) => return error(StatusCode::REQUEST_TIMEOUT, "ingress_timeout", &id),
    };
    let (_priority, value) = match validate(&parts.headers, &bytes, &state.config) {
        Ok(v) => v,
        Err((s, c)) => return error(s, c, &id),
    };
    let permit = match state.active.clone().try_acquire_owned() {
        Ok(p) => p,
        Err(_) => return error(StatusCode::TOO_MANY_REQUESTS, "active_limit", &id),
    };
    let snapshot = match state.store.current.load_full() {
        Some(s)
            if (chrono::Utc::now() - s.updated_at).num_milliseconds()
                <= state.config.stale_ms as i64 =>
        {
            s
        }
        _ => return error(StatusCode::SERVICE_UNAVAILABLE, "state_unavailable", &id),
    };
    let worker = match snapshot
        .workers
        .iter()
        .find(|w| w.health == Health::Healthy)
    {
        Some(w) => w,
        None => return error(StatusCode::SERVICE_UNAVAILABLE, "no_workers", &id),
    };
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
            .map_err(|_| "dispatch_failed")?;
        if !response.status().is_success()
            || !response
                .headers()
                .get("content-type")
                .and_then(|h| h.to_str().ok())
                .is_some_and(|v| v.starts_with("text/event-stream"))
        {
            return Err("upstream_rejected");
        }
        let mut stream = response.bytes_stream();
        loop {
            match stream.next().await {
                Some(Ok(b)) if !b.is_empty() => return Ok((b, stream)),
                Some(Ok(_)) => {}
                _ => return Err("upstream_empty"),
            }
        }
    };
    let (first, mut stream) =
        match tokio::time::timeout(Duration::from_millis(state.config.first_chunk_ms), upstream)
            .await
        {
            Ok(Ok(s)) => s,
            Ok(Err(c)) => return error(StatusCode::BAD_GATEWAY, c, &id),
            Err(_) => return error(StatusCode::GATEWAY_TIMEOUT, "first_chunk_timeout", &id),
        };
    let body = Body::from_stream(async_stream::stream! {
        let _permit = permit;
        yield Ok::<_, std::io::Error>(first);
        while let Some(chunk) = stream.next().await { match chunk { Ok(b) => yield Ok(b), Err(_) => { yield Err(std::io::Error::other("upstream interrupted")); break; } } }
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
