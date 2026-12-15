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
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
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
    let lifecycle = state.clone();
    let drain_ms = config.drain_ms;
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            let mut terminate =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler");
            tokio::select! { _=tokio::signal::ctrl_c()=>{}, _=terminate.recv()=>{} }
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
        tracing::info!(drain_ms, "shutdown draining");
        lifecycle.draining.cancel();
        lifecycle.store.changed.notify_waiters();
        shutdown.graceful_shutdown(Some(std::time::Duration::from_millis(drain_ms)));
        tokio::time::sleep(std::time::Duration::from_millis(drain_ms)).await;
        lifecycle.abort.cancel();
        tracing::info!(
            active = lifecycle.config.max_active - lifecycle.active.available_permits(),
            "shutdown deadline reached"
        );
    });
    axum_server::bind_rustls(config.listen.parse::<std::net::SocketAddr>()?, tls)
        .handle(handle)
        .serve(app(state).into_make_service())
        .await?;
    stop.cancel();
    reader.await?;
    Ok(())
}
