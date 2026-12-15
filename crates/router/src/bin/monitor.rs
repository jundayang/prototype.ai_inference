use inference_router::snapshot::Snapshot;
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let input = args
        .get(1)
        .map(String::as_str)
        .unwrap_or("config/pool.json");
    let output = args
        .get(2)
        .map(String::as_str)
        .unwrap_or("run/snapshot.json");
    let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
    loop {
        tokio::select! { _ = tokio::signal::ctrl_c() => break, _ = interval.tick() => {
            let result = async {
                let mut snapshot: Snapshot = serde_json::from_slice(&tokio::fs::read(input).await?)?;
                snapshot.updated_at = chrono::Utc::now(); snapshot.publish(std::path::Path::new(output)).await
            }.await;
            if let Err(error) = result { eprintln!("monitor publish failed: {error}"); }
        } }
    }
    Ok(())
}
