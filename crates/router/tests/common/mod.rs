use inference_router::{
    config::Config,
    mock::{MockState, app},
    proxy::App,
    snapshot::Snapshot,
    store::Store,
    tls,
};
use std::{process::Command, sync::Arc};
pub struct Harness {
    pub state: App,
    pub mock: MockState,
    pub handle: axum_server::Handle<std::net::SocketAddr>,
    pub certs: tempfile::TempDir,
}
impl Drop for Harness {
    fn drop(&mut self) {
        self.handle.shutdown();
    }
}
impl Harness {
    pub async fn new(mock: MockState) -> Self {
        let certs = tempfile::tempdir().unwrap();
        assert!(
            Command::new("sh")
                .arg(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../scripts/dev-certs.sh"
                ))
                .arg(certs.path())
                .output()
                .unwrap()
                .status
                .success()
        );
        let path = |s: &str| certs.path().join(s).to_str().unwrap().to_owned();
        let config = Config {
            ca: path("ca.pem"),
            client_identity: path("router-identity.pem"),
            cert: path("server.pem"),
            key: path("server.key"),
            ..Config::default()
        };
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let tls = tls::server(&config.cert, &config.key, Some(&config.ca))
            .await
            .unwrap();
        let handle = axum_server::Handle::new();
        let server_handle = handle.clone();
        let service = app(mock.clone());
        tokio::spawn(async move {
            axum_server::from_tcp_rustls(listener, tls)
                .unwrap()
                .handle(server_handle)
                .serve(service.into_make_service())
                .await
                .unwrap();
        });
        tokio::time::timeout(std::time::Duration::from_secs(2), handle.listening())
            .await
            .unwrap()
            .unwrap();
        let mut snapshot: Snapshot =
            serde_json::from_str(include_str!("../../../../config/pool.json")).unwrap();
        snapshot.updated_at = chrono::Utc::now();
        snapshot.workers[0].endpoint = format!("https://localhost:{}", addr.port());
        let store = Arc::new(Store::default());
        store.publish(snapshot);
        Self {
            state: App::new(config, store).unwrap(),
            mock,
            handle,
            certs,
        }
    }
}
pub fn request() -> axum::http::Request<axum::body::Body> {
    axum::http::Request::post("/v1/chat/completions")
        .header("content-type", "application/json")
        .header("x-priority", "normal")
        .body(axum::body::Body::from(
            r#"{"model":"mock-model","messages":[{"role":"user","content":"test"}]}"#,
        ))
        .unwrap()
}
