mod common;
use common::Harness;
use futures_util::StreamExt;
use inference_router::mock::{MockConfig, MockState};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
fn payload() -> serde_json::Value {
    serde_json::json!({"model":"mock-model","messages":[{"role":"user","content":"test"}]})
}
async fn wait_until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn https_contract_and_metrics() {
    let h = Harness::new(MockState::default()).await;
    let edge = h.edge().await;
    let url = format!("{}/v1/chat/completions", edge.url);
    for tier in ["low", "normal", "high", "critical"] {
        let id = uuid::Uuid::new_v4().to_string();
        let response = edge
            .client
            .post(&url)
            .header("x-priority", tier)
            .header("x-request-id", &id)
            .json(&payload())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["x-request-id"], id);
        assert!(response.text().await.unwrap().ends_with("data: [DONE]\n\n"));
    }
    for body in [
        "{",
        r#"{"model":"mock-model","messages":[{"role":"user","content":"x"}],"stream":false}"#,
        r#"{"model":"wrong","messages":[]}"#,
    ] {
        assert_eq!(
            edge.client
                .post(&url)
                .header("x-priority", "normal")
                .header("content-type", "application/json")
                .body(body)
                .send()
                .await
                .unwrap()
                .status(),
            400
        );
    }
    assert_eq!(
        edge.client
            .post(&url)
            .json(&payload())
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    assert_eq!(h.mock.accepted.load(Ordering::Relaxed), 4);
    let text = edge
        .client
        .get(format!("{}/metrics", edge.url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(text.contains("router_requests_total{tier=\"critical\",outcome=\"complete\"} 1"));
    assert!(!text.contains("test"));
}
#[tokio::test]
async fn network_disconnect_while_queued_and_before_first_data() {
    let mut h = Harness::new(MockState {
        config: MockConfig {
            first_token_ms: 1000,
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    Arc::make_mut(&mut h.state.config).queue_ms = 10000;
    let mut s = h.state.store.current.load_full().unwrap().snapshot.clone();
    s.workers[0].gpu_utilization = 1.;
    h.state.store.publish(s.clone());
    let edge = h.edge().await;
    let url = format!("{}/v1/chat/completions", edge.url);
    let pending = edge
        .client
        .post(&url)
        .header("x-priority", "critical")
        .json(&payload())
        .send();
    let task = tokio::spawn(pending);
    wait_until(|| h.state.queue.len() == 1).await;
    task.abort();
    let _ = task.await;
    wait_until(|| h.state.queue.is_empty()).await;
    s.workers[0].gpu_utilization = 0.2;
    h.state.store.publish(s);
    let task = tokio::spawn(
        edge.client
            .post(&url)
            .header("x-priority", "normal")
            .json(&payload())
            .send(),
    );
    wait_until(|| h.mock.active.load(Ordering::Relaxed) == 1).await;
    task.abort();
    let _ = task.await;
    wait_until(|| h.mock.active.load(Ordering::Relaxed) == 0).await;
    assert!(!h.state.store.current.load_full().unwrap().circuits[0].is_open());
}
#[tokio::test]
async fn network_stream_abort_and_body_limit() {
    let mut h = Harness::new(MockState {
        config: MockConfig {
            tokens: 1000,
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    Arc::make_mut(&mut h.state.config).max_body_bytes = 200;
    let edge = h.edge().await;
    let url = format!("{}/v1/chat/completions", edge.url);
    assert_eq!(
        edge.client
            .post(&url)
            .header("x-priority", "normal")
            .header("content-type", "application/json")
            .body("x".repeat(201))
            .send()
            .await
            .unwrap()
            .status(),
        413
    );
    let response = edge
        .client
        .post(&url)
        .header("x-priority", "normal")
        .json(&payload())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let mut stream = response.bytes_stream();
    assert!(stream.next().await.unwrap().is_ok());
    drop(stream);
    wait_until(|| h.mock.active.load(Ordering::Relaxed) == 0).await;
}
#[tokio::test]
async fn unrelated_ca_cannot_authenticate_to_worker() {
    let h = Harness::new(MockState::default()).await;
    let other = Harness::new(MockState::default()).await;
    let client = reqwest::Client::builder()
        .tls_built_in_root_certs(false)
        .add_root_certificate(
            reqwest::Certificate::from_pem(&std::fs::read(&h.state.config.ca).unwrap()).unwrap(),
        )
        .identity(
            reqwest::Identity::from_pem(
                &std::fs::read(&other.state.config.client_identity).unwrap(),
            )
            .unwrap(),
        )
        .build()
        .unwrap();
    let endpoint = h.state.store.current.load_full().unwrap().workers[0]
        .endpoint
        .clone();
    assert!(
        client
            .get(format!("{endpoint}/status"))
            .send()
            .await
            .is_err()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn executable_sigterm_preserves_pending_503_and_exits() {
    let h = Harness::new(MockState {
        config: MockConfig {
            first_token_ms: 2000,
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let mut config = (*h.state.config).clone();
    config.listen = address.to_string();
    config.drain_ms = 20;
    config.shutdown_flush_ms = 100;
    config.snapshot_path = h
        .certs
        .path()
        .join("snapshot.json")
        .to_str()
        .unwrap()
        .into();
    h.state
        .store
        .current
        .load_full()
        .unwrap()
        .snapshot
        .publish(std::path::Path::new(&config.snapshot_path))
        .await
        .unwrap();
    let path = h.certs.path().join("config.json");
    std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_router"))
        .arg(path)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let client = reqwest::Client::builder()
        .tls_built_in_root_certs(false)
        .add_root_certificate(
            reqwest::Certificate::from_pem(&std::fs::read(&config.ca).unwrap()).unwrap(),
        )
        .build()
        .unwrap();
    let base = format!("https://localhost:{}", address.port());
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if client.get(format!("{base}/metrics")).send().await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let request = tokio::spawn(
        client
            .post(format!("{base}/v1/chat/completions"))
            .header("x-priority", "normal")
            .json(&payload())
            .send(),
    );
    wait_until(|| h.mock.active.load(Ordering::Relaxed) == 1).await;
    assert!(
        std::process::Command::new("kill")
            .args(["-TERM", &child.id().unwrap().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let response = tokio::time::timeout(Duration::from_secs(2), request)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), 503);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    wait_until(|| h.mock.active.load(Ordering::Relaxed) == 0).await;
}
