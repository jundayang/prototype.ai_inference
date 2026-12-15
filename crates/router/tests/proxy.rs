mod common;
use common::{Harness, request};
use inference_router::{
    mock::{MockConfig, MockState},
    proxy::app,
    store::Store,
};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tower::ServiceExt;
#[tokio::test]
async fn mtls_stream_and_disconnect() {
    let h = Harness::new(MockState {
        config: MockConfig {
            tokens: 1000,
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    let response = app(h.state.clone()).oneshot(request()).await.unwrap();
    assert_eq!(response.status(), 200);
    assert!(response.headers().contains_key("x-request-id"));
    drop(response);
    tokio::time::timeout(Duration::from_secs(2), async {
        while h.mock.active.load(Ordering::Relaxed) != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let client = reqwest::Client::builder()
        .tls_built_in_root_certs(false)
        .add_root_certificate(
            reqwest::Certificate::from_pem(&std::fs::read(h.certs.path().join("ca.pem")).unwrap())
                .unwrap(),
        )
        .build()
        .unwrap();
    let url = h.state.store.current.load_full().unwrap().workers[0]
        .endpoint
        .clone();
    assert!(client.get(format!("{url}/status")).send().await.is_err());
}
#[tokio::test]
async fn complete_and_timeout() {
    let mut h = Harness::new(MockState::default()).await;
    let response = app(h.state.clone()).oneshot(request()).await.unwrap();
    assert_eq!(response.status(), 200);
    let bytes = axum::body::to_bytes(response.into_body(), 10000)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&bytes).contains("[DONE]"));
    Arc::make_mut(&mut h.state.config).first_chunk_ms = 1;
    let response = app(h.state.clone()).oneshot(request()).await.unwrap();
    assert_eq!(response.status(), 504);
}
#[tokio::test]
async fn ingestion_retains_last_valid_and_updates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot.json");
    let store = Arc::new(Store::default());
    let stop = tokio_util::sync::CancellationToken::new();
    let task = tokio::spawn(
        store
            .clone()
            .run(path.to_str().unwrap().into(), 5, stop.clone()),
    );
    let mut s: inference_router::snapshot::Snapshot =
        serde_json::from_str(include_str!("../../../config/pool.json")).unwrap();
    s.updated_at = chrono::Utc::now();
    s.publish(&path).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while store.current.load_full().is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    tokio::fs::write(&path, b"bad").await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(store.current.load_full().unwrap().updated_at, s.updated_at);
    s.workers[0].worker_id = "replacement".into();
    s.updated_at = chrono::Utc::now();
    s.publish(&path).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while store.current.load_full().unwrap().workers[0].worker_id != "replacement" {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    task.await.unwrap();
}

#[tokio::test]
async fn saturation_queue_expiry_and_cancellation() {
    let mut h = Harness::new(MockState::default()).await;
    Arc::make_mut(&mut h.state.config).queue_ms = 20;
    let mut snapshot = h.state.store.current.load_full().unwrap().snapshot.clone();
    snapshot.workers[0].gpu_utilization = 1.;
    h.state.store.publish(snapshot);
    let response = app(h.state.clone()).oneshot(request()).await.unwrap();
    assert_eq!(response.status(), 429);
    let mut urgent = request();
    urgent
        .headers_mut()
        .insert("x-priority", "critical".parse().unwrap());
    let response = app(h.state.clone()).oneshot(urgent).await.unwrap();
    assert_eq!(response.status(), 429);
    assert_eq!(h.state.queue.len(), 0);
    Arc::make_mut(&mut h.state.config).queue_ms = 10000;
    let state = h.state.clone();
    let task = tokio::spawn(async move {
        state
            .admit(inference_router::proxy::Priority::High, &[])
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while h.state.queue.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    task.abort();
    let _ = task.await;
    assert_eq!(h.state.queue.len(), 0);
}

#[tokio::test]
async fn atomic_replacement_under_concurrent_reads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot.json");
    let store = Arc::new(Store::default());
    let stop = tokio_util::sync::CancellationToken::new();
    let reader = tokio::spawn(
        store
            .clone()
            .run(path.to_str().unwrap().into(), 1, stop.clone()),
    );
    let mut snapshot: inference_router::snapshot::Snapshot =
        serde_json::from_str(include_str!("../../../config/pool.json")).unwrap();
    let readers: Vec<_> = (0..8)
        .map(|_| {
            let store = store.clone();
            tokio::spawn(async move {
                for _ in 0..1000 {
                    if let Some(pool) = store.current.load_full() {
                        assert_eq!(pool.scores.len(), pool.workers.len());
                        assert_eq!(pool.scores[0], pool.workers[0].score());
                    }
                    tokio::task::yield_now().await;
                }
            })
        })
        .collect();
    for i in 0..50 {
        snapshot.updated_at = chrono::Utc::now();
        snapshot.workers[0].gpu_utilization = i as f64 / 100.;
        snapshot.publish(&path).await.unwrap();
    }
    for reader in readers {
        reader.await.unwrap();
    }
    stop.cancel();
    reader.await.unwrap();
    assert!(store.current.load_full().is_some());
}

#[tokio::test]
async fn tier_concurrency_and_optional_rate_limit() {
    let mut h = Harness::new(MockState::default()).await;
    h.state.tier_active = Arc::new(std::array::from_fn(|_| {
        Arc::new(tokio::sync::Semaphore::new(1))
    }));
    let admission = h
        .state
        .admit(inference_router::proxy::Priority::Low, &[])
        .await
        .unwrap();
    assert!(matches!(
        h.state
            .admit(inference_router::proxy::Priority::Low, &[])
            .await,
        Err((axum::http::StatusCode::TOO_MANY_REQUESTS, _))
    ));
    assert!(
        h.state
            .admit(inference_router::proxy::Priority::Critical, &[])
            .await
            .is_ok()
    );
    drop(admission);
    Arc::make_mut(&mut h.state.config).tier_rps = [1; 4];
    let response = app(h.state.clone()).oneshot(request()).await.unwrap();
    assert_eq!(response.status(), 200);
    drop(response);
    assert_eq!(
        app(h.state.clone())
            .oneshot(request())
            .await
            .unwrap()
            .status(),
        429
    );
}
