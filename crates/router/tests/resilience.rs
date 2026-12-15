mod common;
use common::{Harness, request};
use inference_router::{
    mock::{MockConfig, MockState},
    proxy::{Priority, app},
};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tower::ServiceExt;
#[tokio::test]
async fn startup_stale_fallback_and_persistent_circuit() {
    let mut h = Harness::new(MockState::default()).await;
    let mut snapshot = h.state.store.current.load_full().unwrap().snapshot.clone();
    snapshot.updated_at = chrono::Utc::now() - chrono::Duration::seconds(10);
    h.state.store.publish(snapshot.clone());
    assert_eq!(
        app(h.state.clone())
            .oneshot(request())
            .await
            .unwrap()
            .status(),
        503
    );
    Arc::make_mut(&mut h.state.config).stale_fallback = true;
    assert_eq!(
        app(h.state.clone())
            .oneshot(request())
            .await
            .unwrap()
            .status(),
        200
    );
    h.state.store.current.load_full().unwrap().circuits[0]
        .acquire()
        .unwrap()
        .failure(1, 10000);
    snapshot.updated_at = chrono::Utc::now();
    h.state.store.publish(snapshot);
    assert_eq!(
        app(h.state.clone())
            .oneshot(request())
            .await
            .unwrap()
            .status(),
        503
    );
    h.state.store.current.store(None);
    assert_eq!(
        app(h.state.clone())
            .oneshot(request())
            .await
            .unwrap()
            .status(),
        503
    );
}
#[tokio::test]
async fn connection_retry_but_never_replay_accepted_generation() {
    let mut h = Harness::new(MockState::default()).await;
    let mut snapshot = h.state.store.current.load_full().unwrap().snapshot.clone();
    let mut bad = snapshot.workers[0].clone();
    bad.worker_id = "refused".into();
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    bad.endpoint = format!("https://localhost:{}", port.local_addr().unwrap().port());
    drop(port);
    bad.gpu_utilization = 0.;
    bad.kv_cache_usage = 0.;
    bad.vram_used_ratio = 0.;
    snapshot.workers.push(bad);
    h.state.store.publish(snapshot);
    let response = app(h.state.clone()).oneshot(request()).await.unwrap();
    assert_eq!(response.status(), 200);
    axum::body::to_bytes(response.into_body(), 10000)
        .await
        .unwrap();
    assert_eq!(h.mock.accepted.load(Ordering::Relaxed), 1);
    Arc::make_mut(&mut h.state.config).max_retries = 0;
    assert_eq!(
        app(h.state.clone())
            .oneshot(request())
            .await
            .unwrap()
            .status(),
        502
    );
    let h = Harness::new(MockState {
        config: MockConfig {
            fail_after: Some(1),
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    let response = app(h.state.clone()).oneshot(request()).await.unwrap();
    assert_eq!(response.status(), 200);
    assert!(
        axum::body::to_bytes(response.into_body(), 10000)
            .await
            .is_err()
    );
    assert_eq!(h.mock.accepted.load(Ordering::Relaxed), 1);
}
#[tokio::test]
async fn accepted_timeout_is_not_retried_and_shutdown_cancels() {
    let mut h = Harness::new(MockState {
        config: MockConfig {
            first_token_ms: 100,
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    Arc::make_mut(&mut h.state.config).first_chunk_ms = 30;
    assert_eq!(
        app(h.state.clone())
            .oneshot(request())
            .await
            .unwrap()
            .status(),
        504
    );
    assert_eq!(h.mock.accepted.load(Ordering::Relaxed), 1);
    Arc::make_mut(&mut h.state.config).first_chunk_ms = 1000;
    let state = h.state.clone();
    let pending = tokio::spawn(async move { app(state).oneshot(request()).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(20)).await;
    h.state.abort.cancel();
    assert_eq!(pending.await.unwrap().status(), 503);
    h.state.draining.cancel();
    assert_eq!(
        app(h.state.clone())
            .oneshot(request())
            .await
            .unwrap()
            .status(),
        503
    );
}
#[tokio::test]
async fn shutdown_wakes_queued_requests() {
    let h = Harness::new(MockState::default()).await;
    let mut s = h.state.store.current.load_full().unwrap().snapshot.clone();
    s.workers[0].gpu_utilization = 1.;
    h.state.store.publish(s);
    let state = h.state.clone();
    let task = tokio::spawn(async move { state.admit(Priority::Critical, &[]).await });
    tokio::time::timeout(Duration::from_secs(1), async {
        while h.state.queue.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    h.state.draining.cancel();
    assert!(matches!(
        task.await.unwrap(),
        Err((axum::http::StatusCode::SERVICE_UNAVAILABLE, _))
    ));
    assert!(h.state.queue.is_empty());
}
