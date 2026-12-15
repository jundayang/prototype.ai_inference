use inference_router::{
    config::Config,
    proxy::{App, app},
    store::Store,
    tls,
};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let config = Config::load(
        std::env::args()
            .nth(1)
            .unwrap_or_else(|| "config/router.json".into()),
    )?;
    let store = Arc::new(Store::default());
    let stop = CancellationToken::new();
    let reader = tokio::spawn(store.clone().run(
        config.snapshot_path.clone(),
        config.poll_ms,
        stop.clone(),
    ));
    let state = App::new(config.clone(), store)?;
    let tls = tls::server(&config.cert, &config.key, None).await?;
    let handle = axum_server::Handle::new();
    let shutdown = handle.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        shutdown.graceful_shutdown(Some(std::time::Duration::from_secs(5)));
    });
    axum_server::bind_rustls(config.listen.parse::<std::net::SocketAddr>()?, tls)
        .handle(handle)
        .serve(app(state).into_make_service())
        .await?;
    stop.cancel();
    reader.await?;
    Ok(())
}
