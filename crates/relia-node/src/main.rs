use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use relia_api::Backend;
use relia_node::{load_or_create_seed, wal_path, NodeConfig, NodeService, SystemClock};
use tokio::net::TcpListener;
use tracing::info;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let bind: std::net::SocketAddr = std::env::var("RELIA_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8080".into())
        .parse()?;
    let data_dir = std::env::var("RELIA_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(".relia"));
    let seed_path = std::env::var("RELIA_SEED_FILE")
        .map(PathBuf::from)
        .unwrap_or_else(|_| data_dir.join("demo-seed.json"));
    let password_override = std::env::var("RELIA_DEMO_PASSWORD").ok();
    let seed = load_or_create_seed(&seed_path, password_override.as_deref())?;
    let ttl_secs: u64 = std::env::var("RELIA_SESSION_TTL_SECONDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3600);
    let mut config = NodeConfig::new(&data_dir);
    config.session_ttl_micros = ttl_secs.saturating_mul(1_000_000);
    let service = NodeService::open(config, seed, Arc::new(SystemClock)).await?;

    let ticker_service = service.clone();
    let ticker = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(1000));
        loop {
            interval.tick().await;
            if let Err(err) = ticker_service.tick_quotes(false).await {
                tracing::warn!(error = %err.message, "quote tick failed");
            }
        }
    });

    let backend: Arc<dyn Backend> = service.clone();
    let app = relia_api::router(backend);
    let listener = TcpListener::bind(bind).await?;
    info!(
        bind = %bind,
        data_dir = %data_dir.display(),
        wal = %wal_path(&data_dir).display(),
        seed_file = %seed_path.display(),
        "relia node listening"
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    ticker.abort();
    let _ = ticker.await;
    if let Err(err) = service.trigger_snapshot().await {
        tracing::warn!(error = %err.message, "shutdown snapshot failed");
    }
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    info!("shutdown signal received");
}
