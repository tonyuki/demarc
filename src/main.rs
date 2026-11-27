use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Parser;
use demarc::config::{Config, LogFormat};
use demarc::server::Server;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

/// demarc — receiver and protocol-adapter layer for FreeSWITCH audio.
#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// Path to the TOML config file.
    #[arg(long, default_value = "/etc/demarc/config.toml")]
    config: PathBuf,

    /// Probe this instance's own `/healthz` and exit 0 if it answers 200 (for the Docker
    /// HEALTHCHECK; the runtime image has no curl).
    #[arg(long)]
    healthcheck: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let cfg = Config::load(&args.config)?;
    if args.healthcheck {
        return healthcheck(&cfg).await;
    }

    init_tracing(&cfg);
    init_metrics(&cfg)?;

    // Install before anything is spawned: a failure here must stop startup, not
    // silently leave the process without graceful shutdown.
    let shutdown_signal = install_signal_handlers()?;

    let health_listen = cfg.health.listen.clone();
    let server = Server::bind(cfg).await?;
    if !health_listen.is_empty() {
        let listener = tokio::net::TcpListener::bind(&health_listen)
            .await
            .with_context(|| format!("binding [health].listen {health_listen:?}"))?;
        tracing::info!(addr = %listener.local_addr()?, "health endpoints listening");
        tokio::spawn(demarc::health::serve(listener, server.health()));
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        shutdown_signal.await;
        tracing::info!("shutdown signal received");
        let _ = shutdown_tx.send(true);
    });

    server.run(shutdown_rx).await;
    Ok(())
}

/// `--healthcheck`: ask the running instance (same config file) whether it is alive.
async fn healthcheck(cfg: &Config) -> Result<()> {
    anyhow::ensure!(
        !cfg.health.listen.is_empty(),
        "[health].listen is empty; the health endpoints are disabled"
    );
    // Resolve it the way the listener's bind does, so a hostname such as "localhost:9091"
    // works here too.
    let mut addr = tokio::net::lookup_host(&cfg.health.listen)
        .await
        .ok()
        .and_then(|mut addrs| addrs.next())
        .with_context(|| format!("bad [health].listen address {:?}", cfg.health.listen))?;
    // A wildcard bind is reachable on loopback.
    if addr.ip().is_unspecified() {
        addr.set_ip(if addr.is_ipv4() {
            std::net::Ipv4Addr::LOCALHOST.into()
        } else {
            std::net::Ipv6Addr::LOCALHOST.into()
        });
    }
    demarc::health::probe(addr, "/healthz").await
}

fn init_tracing(cfg: &Config) {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(cfg.log.level.clone()));
    match cfg.log.format {
        LogFormat::Pretty => tracing_subscriber::fmt().with_env_filter(filter).init(),
        LogFormat::Json => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .init(),
    }
}

fn init_metrics(cfg: &Config) -> Result<()> {
    if cfg.metrics.listen.is_empty() {
        return Ok(());
    }
    let addr: std::net::SocketAddr = cfg
        .metrics
        .listen
        .parse()
        .with_context(|| format!("bad [metrics].listen address {:?}", cfg.metrics.listen))?;
    demarc::telemetry::with_buckets(metrics_exporter_prometheus::PrometheusBuilder::new())
        .context("configuring histogram buckets")?
        .with_http_listener(addr)
        .install()
        .context("starting Prometheus exporter")?;

    demarc::telemetry::describe_all();
    install_process_metrics();
    tracing::info!(addr = %addr, "metrics exporter listening");
    Ok(())
}

/// Process metrics (`process_cpu_seconds_total`, `process_resident_memory_bytes`,
/// `process_open_fds`, ...) from `metrics-process`, refreshed every 10 s. Collected on a
/// timer because the Prometheus exporter has no scrape hook.
fn install_process_metrics() {
    let collector = metrics_process::Collector::default();
    collector.describe();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(10));
        loop {
            tick.tick().await;
            collector.collect();
        }
    });
}

/// Registers the SIGINT/SIGTERM handlers now; the returned future resolves on the first one.
#[cfg(unix)]
fn install_signal_handlers() -> Result<impl std::future::Future<Output = ()>> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut sigint = signal(SignalKind::interrupt()).context("installing SIGINT handler")?;
    let mut sigterm = signal(SignalKind::terminate()).context("installing SIGTERM handler")?;
    Ok(async move {
        tokio::select! {
            _ = sigint.recv() => {},
            _ = sigterm.recv() => {},
        }
    })
}

#[cfg(not(unix))]
fn install_signal_handlers() -> Result<impl std::future::Future<Output = ()>> {
    Ok(async {
        let _ = tokio::signal::ctrl_c().await;
    })
}
