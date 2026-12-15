use inference_router::{
    mock::{MockConfig, MockState, app},
    tls,
};
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let listen = args.get(1).map(String::as_str).unwrap_or("127.0.0.1:9443");
    let config = match args.get(2) {
        Some(path) => serde_json::from_slice::<MockConfig>(&std::fs::read(path)?)?,
        None => MockConfig::default(),
    };
    let tls = tls::server(
        ".dev-certs/server.pem",
        ".dev-certs/server.key",
        Some(".dev-certs/ca.pem"),
    )
    .await?;
    axum_server::bind_rustls(listen.parse::<std::net::SocketAddr>()?, tls)
        .serve(
            app(MockState {
                config,
                ..Default::default()
            })
            .into_make_service(),
        )
        .await?;
    Ok(())
}
