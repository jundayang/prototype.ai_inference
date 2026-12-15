//! Reproducible, opt-in local measurements. No assertions about machine-specific speed.
mod common;
use common::Harness;
use futures_util::StreamExt;
use inference_router::{
    mock::{MockConfig, MockState},
    proxy::Priority,
    scheduler::{Decision, choose},
    store::{Pool, Store},
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tracing_subscriber::{Layer, layer::SubscriberExt};
fn percentiles(mut values: Vec<u64>) -> Value {
    if values.is_empty() {
        return Value::Null;
    }
    values.sort_unstable();
    json!({"n":values.len(),"p50":values[(values.len()-1)*50/100],"p95":values[(values.len()-1)*95/100],"p99":values[(values.len()-1)*99/100]})
}
#[derive(Clone)]
struct Capture(Arc<Mutex<Vec<Value>>>);
struct Visitor(serde_json::Map<String, Value>);
impl tracing::field::Visit for Visitor {
    fn record_u64(&mut self, f: &tracing::field::Field, v: u64) {
        self.0.insert(f.name().into(), v.into());
    }
    fn record_str(&mut self, f: &tracing::field::Field, v: &str) {
        self.0.insert(f.name().into(), v.into());
    }
    fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
        self.0.insert(f.name().into(), format!("{v:?}").into());
    }
}
impl<S: tracing::Subscriber> Layer<S> for Capture {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut v = Visitor(Default::default());
        event.record(&mut v);
        if v.0.get("message").and_then(Value::as_str) == Some("request completed") {
            self.0.lock().unwrap().push(Value::Object(v.0));
        }
    }
}
fn rss_kib() -> u64 {
    String::from_utf8(
        std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &std::process::id().to_string()])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .parse()
    .unwrap()
}
fn body() -> Value {
    json!({"model":"mock-model","messages":[{"role":"user","content":"benchmark"}]})
}
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "run explicitly in release mode to collect local benchmark evidence"]
async fn measured_workloads() {
    let capture = Capture(Arc::default());
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();
    let mut report = json!({"units":"microseconds unless named otherwise","profile":"release","runtime_threads":8,"routing":[],"anti_herding":[],"saturation":[]});
    let h = Harness::new(MockState::default()).await;
    for size in [4, 32, 256] {
        for concurrency in [1, 16, 128] {
            let mut state = h.state.clone();
            state.store = Arc::new(Store::default());
            let mut snapshot = h.state.store.current.load_full().unwrap().snapshot.clone();
            let w = snapshot.workers[0].clone();
            snapshot.workers = (0..size)
                .map(|i| {
                    let mut w = w.clone();
                    w.worker_id = format!("w{i}");
                    w.gpu_utilization = 0.1 + (i % 5) as f64 * 0.02;
                    w
                })
                .collect();
            state.store.publish(snapshot.clone());
            let stop = Arc::new(AtomicBool::new(false));
            let stop2 = stop.clone();
            let store = state.store.clone();
            let writer = tokio::spawn(async move {
                while !stop2.load(Ordering::Relaxed) {
                    snapshot.updated_at = chrono::Utc::now();
                    store.publish(snapshot.clone());
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            });
            let mut tasks = tokio::task::JoinSet::new();
            let each = 20000 / concurrency;
            for _ in 0..concurrency {
                let state = state.clone();
                tasks.spawn(async move {
                    let mut times = Vec::new();
                    for _ in 0..each {
                        let start = Instant::now();
                        let admission = state.admit(Priority::Normal, &[]).await.unwrap();
                        std::hint::black_box(admission.index);
                        times.push(start.elapsed().as_nanos() as u64);
                        drop(admission);
                        tokio::task::yield_now().await;
                    }
                    times
                });
            }
            let mut times = Vec::new();
            while let Some(r) = tasks.join_next().await {
                times.extend(r.unwrap());
            }
            stop.store(true, Ordering::Relaxed);
            writer.await.unwrap();
            report["routing"].as_array_mut().unwrap().push(json!({"workers":size,"concurrency":concurrency,"refresh_ms":1,"latency_ns":percentiles(times)}));
        }
    }
    for tier in [Priority::Normal, Priority::High, Priority::Critical] {
        for refresh_ms in [10, 100, 1000, 10000] {
            let mut snapshot = h.state.store.current.load_full().unwrap().snapshot.clone();
            let w = snapshot.workers[0].clone();
            snapshot.workers = (0..8)
                .map(|i| {
                    let mut w = w.clone();
                    w.worker_id = i.to_string();
                    w
                })
                .collect();
            let mut shares = [0u64; 8];
            let mut peak = 0.;
            let mut counts = [0u64; 8];
            let mut pool = Pool::new(snapshot.clone());
            for i in 0..10000 {
                if i % refresh_ms == 0 {
                    if i > 0 {
                        peak = f64::max(
                            peak,
                            *counts.iter().max().unwrap() as f64 / refresh_ms as f64,
                        );
                    }
                    counts = [0; 8];
                    let leader = (i / refresh_ms) % 8;
                    let mut s = snapshot.clone();
                    s.workers[leader].gpu_utilization = 0.;
                    pool = Pool::new(s);
                }
                if let Decision::Worker(index) = choose(&pool, tier, i as u64 + 42, &[]) {
                    shares[index] += 1;
                    counts[index] += 1;
                }
            }
            peak = f64::max(
                peak,
                *counts.iter().max().unwrap() as f64 / refresh_ms as f64,
            );
            report["anti_herding"].as_array_mut().unwrap().push(json!({"tier":tier,"modeled_refresh_ms":refresh_ms,"modeled_arrivals_per_ms":1,"dispatch_shares":shares,"max_window_concentration":peak,"argmin_window_concentration":1.0}));
        }
    }
    let short = Harness::new(MockState {
        config: MockConfig {
            tokens: 5,
            token_ms: 2,
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    let long_mock = MockState {
        config: MockConfig {
            tokens: 40,
            token_ms: 3,
            ..Default::default()
        },
        ..Default::default()
    };
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let tls = inference_router::tls::server(
        &short.state.config.cert,
        &short.state.config.key,
        Some(&short.state.config.ca),
    )
    .await
    .unwrap();
    let long_handle = axum_server::Handle::new();
    let handle = long_handle.clone();
    let service = inference_router::mock::app(long_mock.clone());
    tokio::spawn(async move {
        axum_server::from_tcp_rustls(listener, tls)
            .unwrap()
            .handle(handle)
            .serve(service.into_make_service())
            .await
            .unwrap();
    });
    long_handle.listening().await.unwrap();
    let base_snapshot = short
        .state
        .store
        .current
        .load_full()
        .unwrap()
        .snapshot
        .clone();
    for (name, pressure) in [
        ("light", 0.2),
        ("moderate", 0.75),
        ("heavy", 0.95),
        ("hard_then_release", 1.0),
    ] {
        let mut state = short.state.clone();
        Arc::make_mut(&mut state.config).max_active = 64;
        Arc::make_mut(&mut state.config).queue_ms = 500;
        state.active = Arc::new(tokio::sync::Semaphore::new(64));
        let mut snapshot = base_snapshot.clone();
        let mut long_worker = base_snapshot.workers[0].clone();
        long_worker.endpoint = format!("https://localhost:{}", addr.port());
        long_worker.worker_id = "long".into();
        snapshot.workers.push(long_worker);
        for w in &mut snapshot.workers {
            w.gpu_utilization = pressure;
            w.kv_cache_usage = pressure;
            w.vram_used_ratio = pressure;
        }
        snapshot.updated_at = chrono::Utc::now();
        state.store.publish(snapshot.clone());
        let edge = Harness::edge_for(state).await;
        capture.0.lock().unwrap().clear();
        let started = Instant::now();
        let mut tasks = tokio::task::JoinSet::new();
        for i in 0..128 {
            let client = edge.client.clone();
            let url = format!("{}/v1/chat/completions", edge.url);
            tasks.spawn(async move {
                let tier = ["low", "normal", "high", "critical"][i % 4];
                let start = Instant::now();
                let response = client
                    .post(url)
                    .header("x-priority", tier)
                    .json(&body())
                    .send()
                    .await
                    .unwrap();
                let status = response.status().as_u16();
                assert!(
                    status == 200 || status == 429,
                    "unexpected benchmark response: {status}"
                );
                let text = response.text().await.unwrap();
                if status == 200 {
                    assert!(text.contains("[DONE]"));
                }
                (tier, status, start.elapsed().as_micros() as u64)
            });
        }
        if pressure == 1.0 {
            tokio::time::sleep(Duration::from_millis(30)).await;
            for w in &mut snapshot.workers {
                w.gpu_utilization = 0.2;
                w.kv_cache_usage = 0.2;
                w.vram_used_ratio = 0.2;
            }
            snapshot.updated_at = chrono::Utc::now();
            short.state.store.publish(snapshot);
        }
        let mut responses = Vec::new();
        while let Some(r) = tasks.join_next().await {
            responses.push(r.unwrap());
        }
        let elapsed = started.elapsed().as_secs_f64();
        let records = std::mem::take(&mut *capture.0.lock().unwrap());
        let mut tiers = serde_json::Map::new();
        for tier in ["low", "normal", "high", "critical"] {
            let rows: Vec<_> = responses.iter().filter(|r| r.0 == tier).collect();
            let logs: Vec<_> = records.iter().filter(|r| r["priority"] == tier).collect();
            let ttft: Vec<u64> = logs
                .iter()
                .filter_map(|r| {
                    r["ttft_us"]
                        .as_str()?
                        .strip_prefix("Some(")?
                        .strip_suffix(')')?
                        .parse()
                        .ok()
                })
                .collect();
            tiers.insert(tier.into(),json!({"offered":rows.len(),"completed":rows.iter().filter(|r|r.1==200).count(),"rejected":rows.iter().filter(|r|r.1==429).count(),"queue_and_decision_us":percentiles(logs.iter().filter_map(|r|r["queue_us"].as_u64()).collect()),"ttft_us":percentiles(ttft),"client_e2e_us":percentiles(rows.iter().filter(|r|r.1==200).map(|r|r.2).collect())}));
        }
        report["saturation"].as_array_mut().unwrap().push(json!({"scenario":name,"offered_burst":128,"max_active":64,"elapsed_seconds":elapsed,"completed_per_second":responses.iter().filter(|r|r.1==200).count() as f64/elapsed,"tiers":tiers}));
    }
    assert!(long_mock.accepted.load(Ordering::Relaxed) > 0);
    long_handle.shutdown();
    let h = Harness::new(MockState {
        config: MockConfig {
            tokens: 40,
            token_ms: 5,
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    let edge = h.edge().await;
    let baseline = rss_kib();
    let peak = Arc::new(AtomicUsize::new(0));
    let peak2 = peak.clone();
    let active = h.mock.active.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let stop2 = stop.clone();
    let sampler = tokio::spawn(async move {
        let mut rss = 0;
        while !stop2.load(Ordering::Relaxed) {
            peak2.fetch_max(active.load(Ordering::Relaxed), Ordering::Relaxed);
            rss = rss.max(tokio::task::spawn_blocking(rss_kib).await.unwrap());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        rss
    });
    let started = Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..256 {
        let client = edge.client.clone();
        let url = format!("{}/v1/chat/completions", edge.url);
        tasks.spawn(async move {
            let response = client
                .post(url)
                .header("x-priority", "normal")
                .json(&body())
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            let mut stream = response.bytes_stream();
            let mut bytes = Vec::new();
            while let Some(b) = stream.next().await {
                bytes.extend_from_slice(&b.unwrap());
                if i % 4 == 0 {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            }
            assert!(String::from_utf8_lossy(&bytes).contains("[DONE]"));
            bytes.len()
        });
    }
    let mut bytes = 0;
    while let Some(r) = tasks.join_next().await {
        bytes += r.unwrap();
    }
    let elapsed = started.elapsed().as_secs_f64();
    stop.store(true, Ordering::Relaxed);
    let rss_peak = sampler.await.unwrap();
    assert_eq!(h.mock.active.load(Ordering::Relaxed), 0);
    assert_eq!(
        h.state.active.available_permits(),
        h.state.config.max_active
    );
    assert!(h.state.queue.is_empty());
    assert!(peak.load(Ordering::Relaxed) >= 100);
    report["streaming"] = json!({"streams":256,"slow_readers":64,"peak_worker_active":peak.load(Ordering::Relaxed),"elapsed_seconds":elapsed,"streams_per_second":256./elapsed,"bytes":bytes,"rss_baseline_kib":baseline,"rss_sampled_peak_kib":rss_peak,"active_after":0,"queued_after":0});
    let response = edge
        .client
        .post(format!("{}/v1/chat/completions", edge.url))
        .header("x-priority", "normal")
        .json(&body())
        .send()
        .await
        .unwrap();
    let started = Instant::now();
    drop(response);
    tokio::time::timeout(Duration::from_secs(2), async {
        while h.mock.active.load(Ordering::Relaxed) != 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    report["streaming"]["single_cancellation_observed_us"] = json!(started.elapsed().as_micros());
    let output =
        std::env::var("BENCHMARK_OUT").unwrap_or_else(|_| "/tmp/inference-benchmarks.json".into());
    std::fs::write(&output, serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    println!("Benchmark report: {output}");
}
