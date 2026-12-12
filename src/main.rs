//! Token Trail: single-binary local log observability server.

mod adapter;
mod config;
mod ingestion;
mod server;
mod storage;
mod watcher;

use adapter::AdapterRegistry;
use config::Config;
use ingestion::{IngestionConfig, IngestionMonitor, TailerMetrics};
use server::AppState;
use std::process;
use storage::Storage;
use tokio::net::TcpListener;
use tokio::signal;
use tokio::sync::{mpsc, watch};
use tracing::{error, info};
use tracing_subscriber::EnvFilter;
use watcher::PassiveWatcher;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| "token_trail=info".into()),
        )
        .init();

    if let Err(err) = run().await {
        error!(error = %err, "fatal error");
        process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::from_env()?;
    let storage = Storage::open(&config.db_path)?;

    let ingestion_config = IngestionConfig::default();
    let (tx_raw, rx_raw) = mpsc::channel(ingestion_config.raw_channel_capacity);
    let (dropped_tx, dropped_rx) = watch::channel(0_u64);
    let (tailer_tx, tailer_rx) = watch::channel(TailerMetrics::default());

    let watcher = PassiveWatcher::start(&config.watch_paths, tx_raw, dropped_tx)?;
    let ingestion = ingestion::start_pipeline(
        storage.clone(),
        AdapterRegistry::with_defaults(),
        watcher.active_paths().to_vec(),
        rx_raw,
        ingestion_config,
        tailer_tx,
    )
    .await?;

    let state = AppState {
        storage: storage.clone(),
        watched_path_count: watcher.active_count(),
        ingestion_monitor: IngestionMonitor::new(tailer_rx, dropped_rx),
    };

    let listener = TcpListener::bind(config.bind_addr)
        .await
        .map_err(|err| format!("failed to bind {}: {err}", config.bind_addr))?;

    info!(url = %format!("http://{}", config.bind_addr), "token-trail listening");

    axum::serve(listener, server::router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|err| format!("server error: {err}"))?;

    drop(watcher);
    ingestion.shutdown().await;
    storage.shutdown().await;
    info!("shutdown complete");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sigterm) = signal::unix::signal(signal::unix::SignalKind::terminate()) {
            sigterm.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}
