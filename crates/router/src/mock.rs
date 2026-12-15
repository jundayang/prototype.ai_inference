use axum::{
    Json, Router,
    extract::State,
    response::{Sse, sse::Event},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MockConfig {
    pub first_token_ms: u64,
    pub token_ms: u64,
    pub tokens: usize,
    pub queue_ms: u64,
    pub fail_after: Option<usize>,
    pub reject: bool,
    pub gpu: f64,
    pub kv: f64,
}
impl Default for MockConfig {
    fn default() -> Self {
        Self {
            first_token_ms: 10,
            token_ms: 5,
            tokens: 10,
            queue_ms: 0,
            fail_after: None,
            reject: false,
            gpu: 0.2,
            kv: 0.2,
        }
    }
}
#[derive(Clone, Default)]
pub struct MockState {
    pub config: MockConfig,
    pub active: Arc<AtomicUsize>,
    pub accepted: Arc<AtomicUsize>,
}
struct Active(Arc<AtomicUsize>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
pub fn app(state: MockState) -> Router {
    Router::new()
        .route("/v1/chat/completions", post(generate))
        .route("/status", get(status))
        .with_state(state)
}
async fn status(State(s): State<MockState>) -> Json<serde_json::Value> {
    Json(
        serde_json::json!({"active":s.active.load(Ordering::Relaxed),"accepted":s.accepted.load(Ordering::Relaxed),"gpu":s.config.gpu,"kv":s.config.kv,"queue_ms":s.config.queue_ms}),
    )
}
async fn generate(
    State(s): State<MockState>,
    Json(_): Json<serde_json::Value>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    if s.config.reject {
        return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    s.accepted.fetch_add(1, Ordering::Relaxed);
    s.active.fetch_add(1, Ordering::Relaxed);
    let guard = Active(s.active.clone());
    Sse::new(async_stream::stream! {
        let _guard = guard;
        tokio::time::sleep(Duration::from_millis(s.config.queue_ms + s.config.first_token_ms)).await;
        for i in 0..s.config.tokens {
            if s.config.fail_after == Some(i) { return; }
            yield Ok::<_, Infallible>(Event::default().data(serde_json::json!({"id":"mock","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"x"},"finish_reason":null}]}).to_string()));
            tokio::time::sleep(Duration::from_millis(s.config.token_ms)).await;
        }
        yield Ok(Event::default().data("[DONE]"));
    }).into_response()
}
#[cfg(test)]
mod tests {
    use super::*;
    use tower::ServiceExt;
    #[tokio::test]
    async fn stream_and_cancellation() {
        let state = MockState::default();
        let active = state.active.clone();
        let response = app(state)
            .oneshot(
                axum::http::Request::post("/v1/chat/completions")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(active.load(Ordering::Relaxed), 1);
        let data = axum::body::to_bytes(response.into_body(), 10000)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&data).contains("[DONE]"));
        assert_eq!(active.load(Ordering::Relaxed), 0);
        let state = MockState::default();
        let active = state.active.clone();
        let response = app(state)
            .oneshot(
                axum::http::Request::post("/v1/chat/completions")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        drop(response);
        assert_eq!(active.load(Ordering::Relaxed), 0);
    }
}
