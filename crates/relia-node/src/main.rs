use std::error::Error;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::serve::ListenerExt;
use relia_api::Backend;
use relia_node::{load_or_create_seed, wal_path, NodeConfig, NodeService, SystemClock};
use relia_store::diagnostics::{Stage, Timer};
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
    relia_node::service::check_node_wal(&data_dir)?;
    let fixture_mode = relia_node::service::fixture_wal_requested()?;
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("--audit-export")) {
        if fixture_mode {
            return Err("segmented fixture directory cannot be exported as legacy".into());
        }
        let store = relia_node::compliance::ComplianceStore::open_existing(
            data_dir.join("compliance"),
            2_555,
        )?;
        serde_json::to_writer(std::io::stdout().lock(), &store.export_audit()?)?;
        println!();
        return Ok(());
    }
    let seed_path = match std::env::var("RELIA_SEED_FILE") {
        Ok(path) => PathBuf::from(path),
        Err(_) if fixture_mode => {
            return Err(
                "segmented fixture mode requires RELIA_SEED_FILE outside RELIA_DATA_DIR".into(),
            )
        }
        Err(_) => data_dir.join("demo-seed.json"),
    };
    if fixture_mode && path_is_within(&seed_path, &data_dir) {
        return Err("segmented fixture seed file must be outside RELIA_DATA_DIR".into());
    }
    let password_override = std::env::var("RELIA_DEMO_PASSWORD").ok();
    let seed = load_or_create_seed(&seed_path, password_override.as_deref())?;
    let ttl_secs: u64 = std::env::var("RELIA_SESSION_TTL_SECONDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3600);
    let mut config = NodeConfig::new(&data_dir);
    config.session_ttl_micros = ttl_secs.saturating_mul(1_000_000);
    config.allow_demo_dealing = std::env::var("RELIA_ALLOW_DEMO_DEALING").as_deref() == Ok("1");
    if let Ok(value) = std::env::var("RELIA_SNAPSHOT_EVERY_ENTRIES") {
        config.snapshot_every_entries = value.parse()?;
    }
    if let Ok(value) = std::env::var("RELIA_SNAPSHOT_INTERVAL_SECONDS") {
        config.snapshot_interval_micros = value.parse::<u64>()?.saturating_mul(1_000_000);
    }
    if let Ok(value) = std::env::var("RELIA_COMPACTION_KEEP_ENTRIES") {
        config.compaction_keep_entries = value.parse()?;
    }
    if let Ok(value) = std::env::var("RELIA_AUDIT_RETENTION_DAYS") {
        config.audit_retention_days = value.parse()?;
    }
    if let Ok(node_id) = std::env::var("RELIA_NODE_ID") {
        config.node_id = node_id.parse()?;
    }
    if let Ok(addr) = std::env::var("RELIA_RAFT_ADDR") {
        config.raft_listen_addr = Some(addr);
    }
    if let Ok(peers) = std::env::var("RELIA_RAFT_PEERS") {
        for entry in peers.split(',').filter(|s| !s.trim().is_empty()) {
            let (id, addr) = entry
                .split_once('=')
                .ok_or("invalid RELIA_RAFT_PEERS entry")?;
            let addr: SocketAddr = addr.trim().parse()?;
            if addr.ip().is_unspecified() || addr.port() == 0 {
                return Err("Raft peer addresses must be reachable, non-wildcard sockets".into());
            }
            if config
                .raft_peers
                .insert(id.trim().parse()?, addr.to_string())
                .is_some()
            {
                return Err("duplicate Raft peer ID".into());
            }
        }
        config.raft_initial_members = config.raft_peers.keys().copied().collect();
        config.raft_initial_members.insert(config.node_id);
    }
    if let Ok(members) = std::env::var("RELIA_RAFT_INITIAL_MEMBERS") {
        config.raft_initial_members = members
            .split(',')
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.trim().parse())
            .collect::<Result<_, _>>()?;
    }
    let service = NodeService::open(config, seed, Arc::new(SystemClock)).await?;

    let quote_ticker = relia_node::service::spawn_quote_ticker(service.clone());
    let snapshot_worker = relia_node::service::spawn_snapshot_worker(service.clone());

    let audit_service = service.clone();
    let audit_worker = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if let Err(err) = audit_service.sync_committed_audit().await {
                tracing::error!(error = %err, "audit reconciliation failed");
            }
        }
    });
    let export_worker = if std::env::var("RELIA_SQL_EXPORT").as_deref() == Ok("1") {
        if service.raft_addr().is_some() {
            return Err("RELIA_SQL_EXPORT requires a single configured projection publisher; use the offline spool API for clustered nodes".into());
        }
        let spool = data_dir.join("export/spool");
        let export_service = service.clone();
        Some(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let (service, spool) = (export_service.clone(), spool.clone());
                let result = tokio::task::spawn_blocking(move || {
                    let _scope = Timer::scope(Stage::Export, None, 1);
                    let mut sink = relia_node::export::FileSqlSink::open(spool)?;
                    service
                        .export_projections(&mut sink)
                        .map_err(|err| relia_node::NodeError::Serialization(err.message))
                })
                .await;
                match result {
                    Ok(Ok(_)) => {}
                    Ok(Err(err)) => tracing::warn!(error = %err, "SQL spool export failed"),
                    Err(err) => tracing::warn!(error = %err, "SQL spool worker failed"),
                }
            }
        }))
    } else {
        None
    };

    let edge_config = relia_api::EdgeConfig {
        rate_limit_per_second: std::env::var("RELIA_RATE_LIMIT_RPS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0),
        rate_limit_burst: std::env::var("RELIA_RATE_LIMIT_BURST")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(200),
        bar_cache_ttl_micros: std::env::var("RELIA_BAR_CACHE_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map(|ms| ms.saturating_mul(1_000))
            .unwrap_or(0),
        mask_client_ips: std::env::var("RELIA_MASK_CLIENT_IPS")
            .map(|v| v != "0" && !v.eq_ignore_ascii_case("false"))
            .unwrap_or(true),
    };
    let backend: Arc<dyn Backend> = service.clone();
    let app = relia_api::router_with_edge(backend, edge_config);
    let listener = TcpListener::bind(bind).await?;
    let tls_cert = std::env::var("RELIA_TLS_CERT").ok();
    let tls_key = std::env::var("RELIA_TLS_KEY").ok();
    let tls = match (tls_cert, tls_key) {
        (Some(cert), Some(key)) => Some(relia_node::tls::load_server_config(
            PathBuf::from(cert).as_path(),
            PathBuf::from(key).as_path(),
        )?),
        (None, None) => None,
        _ => return Err("set both RELIA_TLS_CERT and RELIA_TLS_KEY or neither".into()),
    };
    info!(
        bind = %bind,
        data_dir = %data_dir.display(),
        wal = %wal_path(&data_dir).display(),
        seed_file = %seed_path.display(),
        tls = tls.is_some(),
        "relia node listening"
    );
    let mut failure_signal = service.failure_signal();
    let storage_failure = Arc::new(Mutex::new(None::<String>));
    let failure_seen = storage_failure.clone();
    let shutdown = async move {
        if let Some(mut rx) = failure_signal.take() {
            tokio::select! {
                _ = shutdown_signal() => {}
                message = wait_storage_failure(&mut rx) => {
                    if let Ok(mut guard) = failure_seen.lock() {
                        *guard = Some(message);
                    }
                }
            }
        } else {
            shutdown_signal().await;
        }
    };
    if let Some(tls_config) = tls {
        axum::serve(
            relia_node::tls::TlsListener::new(listener, tls_config).tap_io(|_| {}),
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown)
        .await?;
    } else {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown)
        .await?;
    }
    quote_ticker.abort();
    snapshot_worker.abort();
    audit_worker.abort();
    if let Some(worker) = export_worker {
        worker.abort();
        let _ = worker.await;
    }
    let _ = quote_ticker.await;
    let _ = snapshot_worker.await;
    let _ = audit_worker.await;
    if let Some(message) = storage_failure
        .lock()
        .ok()
        .and_then(|mut guard| guard.take())
    {
        service.shutdown_unclean().await;
        return Err(std::io::Error::other(format!("WAL unavailable: {message}")).into());
    }
    if let Err(err) = service.trigger_snapshot().await {
        tracing::warn!(error = %err.message, "shutdown snapshot failed");
    }
    service.shutdown_checked().await?;
    service.sync_committed_audit().await?;
    Ok(())
}

async fn wait_storage_failure(
    receiver: &mut tokio::sync::watch::Receiver<Option<String>>,
) -> String {
    loop {
        if let Some(message) = receiver.borrow().clone() {
            return message;
        }
        if receiver.changed().await.is_err() {
            return "storage worker channel closed".into();
        }
    }
}

fn path_is_within(path: &Path, root: &Path) -> bool {
    let absolute = |value: &Path| {
        if value.is_absolute() {
            value.to_path_buf()
        } else {
            std::env::current_dir()
                .map(|cwd| cwd.join(value))
                .unwrap_or_else(|_| value.to_path_buf())
        }
    };
    absolute(path).starts_with(absolute(root))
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
