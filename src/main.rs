#![forbid(unsafe_code)]

use std::{
    ffi::OsString,
    fmt,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::Context;
use clap::Parser;
use tokio::net::TcpListener;
use tracing::{
    Event, Level, Subscriber, error,
    field::{Field, Visit},
    info,
};
use tracing_subscriber::{
    EnvFilter, Layer, layer::Context as LayerContext, prelude::*, reload,
};

use torrserver_rs::{
    api::build_router,
    cli::Args,
    db::TorrDb,
    state::{
        AppConfig, AppState, SERVER_VERSION, ShutdownAction, apply_debug_logging,
        register_log_reload_handle, upnp_telemetry,
    },
    tls::resolve_bind_addrs,
};

#[derive(Default)]
struct UpnpEventFields {
    message: String,
    local_ip: Option<String>,
    port: Option<u16>,
}

impl Visit for UpnpEventFields {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        match field.name() {
            "message" => self.message = format!("{value:?}").trim_matches('"').to_owned(),
            "local_ip" => self.local_ip = Some(format!("{value:?}").trim_matches('"').to_owned()),
            _ => {}
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "message" => self.message = value.to_owned(),
            "local_ip" => self.local_ip = Some(value.to_owned()),
            _ => {}
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "port" {
            self.port = u16::try_from(value).ok();
        }
    }
}

struct UpnpMonitorLayer;

impl<S: Subscriber> Layer<S> for UpnpMonitorLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: LayerContext<'_, S>) {
        let meta = event.metadata();
        let target = meta.target();
        if !target.starts_with("librqbit_upnp") && !target.starts_with("librqbit::session") {
            return;
        }

        let mut fields = UpnpEventFields::default();
        event.record(&mut fields);
        if fields.message.is_empty() {
            return;
        }

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);

        if target.starts_with("librqbit_upnp") {
            let mut st = upnp_telemetry().write();
            if fields.message.contains("successfully port forwarded") {
                st.state = "mapped".to_owned();
                st.success_count += 1;
                st.last_error = None;
                st.last_attempt_unix = Some(now);
                if let Some(p) = fields.port {
                    st.mapped_port = Some(p);
                }
                if let Some(ip) = fields.local_ip {
                    st.local_ip = Some(ip);
                }
            } else if *meta.level() <= Level::WARN {
                st.state = "error".to_owned();
                st.error_count += 1;
                st.last_error = Some(fields.message);
                st.last_attempt_unix = Some(now);
            } else if fields.message.contains("discovered") && st.state == "idle" {
                st.state = "discovering".to_owned();
                st.last_attempt_unix = Some(now);
            }
        } else if fields.message.contains("starting UPnP port forwarder") {
            let mut st = upnp_telemetry().write();
            if st.state == "idle" {
                st.state = "discovering".to_owned();
            }
            if let Some(p) = fields.port {
                st.mapped_port.get_or_insert(p);
            }
            st.last_attempt_unix = Some(now);
        }
    }
}

fn main() -> anyhow::Result<()> {
    // Install the pure-Rust RustCrypto provider before any TLS client/server runs.
    torrserver_rs::init_crypto_provider();

    // Capture executable path and CLI args before any update or CWD changes.
    let exe_path = std::env::current_exe()
        .map(|p| p.canonicalize().unwrap_or(p))
        .ok();
    let orig_args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let restarted = std::env::var_os("TORRSERVER_RESTARTED").is_some();

    let args = Args::parse();
    let threads = args.effective_threads();

    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,librqbit_upnp=error"));
    let (filter_layer, reload_handle) = reload::Layer::new(env_filter);
    register_log_reload_handle(reload_handle);
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_filter(filter_layer))
        .with(UpnpMonitorLayer)
        .init();

    args.warn_unsupported_flags();

    if let Some(ref import_path) = args.import_db {
        let data_dir = args.effective_path();
        let db = TorrDb::open(&data_dir, args.read_only)?;
        let stats = db.import_bbolt_file(import_path)?;
        info!(
            source = %import_path.display(),
            settings = stats.imported_settings,
            torrents = stats.imported_torrents,
            viewed = stats.imported_viewed,
            "imported legacy Go TorrServer config.db"
        );
        if args.import_only {
            return Ok(());
        }
    } else if args.import_only {
        anyhow::bail!("--import-only requires --import-db <path>");
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .context("failed to build Tokio multi-threaded runtime")?;

    let action = runtime.block_on(async_main(args, threads, exe_path.clone(), restarted))?;
    drop(runtime);

    if action == ShutdownAction::Restart {
        let target = exe_path
            .or_else(|| std::env::current_exe().ok())
            .context("failed to resolve executable path for restart")?;
        info!(exe = %target.display(), "restarting torrserver-rs");
        restart_current_process(&target, &orig_args)?;
    }

    Ok(())
}

async fn async_main(
    args: Args,
    threads: usize,
    exe_path: Option<PathBuf>,
    restarted: bool,
) -> anyhow::Result<ShutdownAction> {
    let mut config = AppConfig::from(&args);
    if exe_path.is_some() {
        config.exe_path = exe_path;
    }
    info!(
        version = SERVER_VERSION,
        threads,
        port = config.port,
        data_dir = %config.data_dir.display(),
        read_only = config.read_only,
        http_auth = config.http_auth,
        restarted,
        "starting torrserver-rs"
    );

    let (state, mut shutdown_rx) = initialize_state_with_retry(&config, restarted).await?;
    apply_debug_logging(state.settings.read().enable_debug);
    let engine_for_start = state.engine.clone();
    let engine_for_shutdown = state.engine.clone();
    let tls_manager = state.tls.clone();
    let initial_sets = state.settings.read().clone();
    let shutdown_tx = state.shutdown_tx.clone();
    let app = build_router(state);

    let mut handles = Vec::new();
    if config.ssl_only {
        if initial_sets.ssl_port <= 0 {
            anyhow::bail!(
                "--ssl-only enabled but SslPort is 0; pass --sslport <port> or configure SslPort in settings"
            );
        }
        attach_tls_with_retry(
            &tls_manager,
            config.effective_tls_ips().to_vec(),
            0,
            app,
            shutdown_rx.clone(),
            &initial_sets,
            restarted,
        )
        .await
        .context("--ssl-only enabled but HTTPS/TLS listener failed to start")?;
    } else {
        let addrs = resolve_bind_addrs(&config.ips, config.port)?;
        handles.reserve(addrs.len());

        for addr in addrs {
            let listener = bind_listener_with_retry(addr, restarted)
                .await
                .with_context(|| format!("failed to bind HTTP listener on {addr}"))?;
            let local_addr = listener.local_addr()?;
            info!(%local_addr, "HTTP server listening");

            let router = app.clone();
            let mut rx = shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                axum::serve(
                    listener,
                    router.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .with_graceful_shutdown(async move {
                    wait_for_shutdown(&mut rx).await;
                })
                .await
            }));
        }

        if let Err(err) = attach_tls_with_retry(
            &tls_manager,
            config.effective_tls_ips().to_vec(),
            config.port,
            app,
            shutdown_rx.clone(),
            &initial_sets,
            restarted,
        )
        .await
        {
            error!(error = %err, "failed to start built-in HTTPS/TLS listener");
        }
    }

    // Only remove prior `.old` backup and stale `.torrserver-rs.update-*.tmp` files after
    // DB initialization and listeners succeed, keeping `.old` intact on failed upgrade boot.
    cleanup_update_artifacts(config.exe_path.as_deref());

    tokio::spawn(async move {
        if let Err(err) = engine_for_start.start().await {
            error!(error = %err, "failed to start torrent engine");
        }
    });

    let action = tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("received Ctrl+C, shutting down");
            ShutdownAction::Stop
        }
        _ = wait_unix_sigterm() => {
            info!("received SIGTERM, shutting down");
            ShutdownAction::Stop
        }
        act = wait_for_shutdown(&mut shutdown_rx) => {
            match act {
                ShutdownAction::Restart => info!("received restart request, restarting"),
                _ => info!("received /shutdown request, shutting down"),
            }
            if act == ShutdownAction::None {
                ShutdownAction::Stop
            } else {
                act
            }
        }
    };

    // Wake every listener's graceful_shutdown future immediately (incl. Ctrl+C / SIGTERM).
    let _ = shutdown_tx.send(action);
    let _ = shutdown_rx;
    // Drain active HTTP & HTTPS connections within a bounded timeout so open media streams
    // cannot stall TorrEngine cleanup until SIGKILL.
    let drain_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    if tokio::time::timeout_at(drain_deadline, tls_manager.shutdown())
        .await
        .is_err()
    {
        info!("HTTPS drain timeout elapsed");
    }
    for mut handle in handles {
        match tokio::time::timeout_at(drain_deadline, &mut handle).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(err))) => error!(error = %err, "HTTP server exited with error"),
            Ok(Err(err)) => error!(error = %err, "server task join error"),
            Err(_) => {
                info!("HTTP drain timeout elapsed; aborting remaining listeners");
                handle.abort();
            }
        }
    }

    engine_for_shutdown.stop().await;

    Ok(action)
}

const RESTART_RETRY_ATTEMPTS: usize = 25;
const RESTART_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(200);

fn is_transient_restart_db_error(err: &anyhow::Error) -> bool {
    for cause in err.chain() {
        if let Some(io_err) = cause.downcast_ref::<std::io::Error>()
            && (matches!(
                io_err.kind(),
                std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::WouldBlock
            ) || matches!(io_err.raw_os_error(), Some(32) | Some(33)))
        {
            return true;
        }
        let msg = cause.to_string().to_ascii_lowercase();
        if msg.contains("already open")
            || msg.contains("sharing violation")
            || msg.contains("being used by another process")
        {
            return true;
        }
    }
    false
}

fn is_transient_bind_io_error(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::AddrInUse | std::io::ErrorKind::PermissionDenied
    ) || matches!(err.raw_os_error(), Some(98) | Some(10013) | Some(10048))
}

fn is_transient_tls_bind_error(err: &anyhow::Error) -> bool {
    for cause in err.chain() {
        if let Some(io_err) = cause.downcast_ref::<std::io::Error>()
            && is_transient_bind_io_error(io_err)
        {
            return true;
        }
        let msg = cause.to_string().to_ascii_lowercase();
        if msg.contains("address already in use")
            || msg.contains("os error 98")
            || msg.contains("os error 10013")
            || msg.contains("os error 10048")
        {
            return true;
        }
    }
    false
}

async fn initialize_state_with_retry(
    config: &AppConfig,
    restarted: bool,
) -> anyhow::Result<(
    AppState,
    tokio::sync::watch::Receiver<ShutdownAction>,
)> {
    let max_attempts = if restarted { RESTART_RETRY_ATTEMPTS } else { 1 };
    let mut attempt = 0usize;
    loop {
        attempt += 1;
        match AppState::initialize(config.clone()) {
            Ok(pair) => return Ok(pair),
            Err(err) if restarted && attempt < max_attempts && is_transient_restart_db_error(&err) => {
                tokio::time::sleep(RESTART_RETRY_DELAY).await;
            }
            Err(err) => return Err(err),
        }
    }
}

async fn bind_listener_with_retry(addr: SocketAddr, restarted: bool) -> std::io::Result<TcpListener> {
    let max_attempts = if restarted { RESTART_RETRY_ATTEMPTS } else { 1 };
    let mut attempt = 0usize;
    loop {
        attempt += 1;
        match TcpListener::bind(addr).await {
            Ok(l) => return Ok(l),
            Err(err) if restarted && attempt < max_attempts && is_transient_bind_io_error(&err) => {
                tokio::time::sleep(RESTART_RETRY_DELAY).await;
            }
            Err(err) => return Err(err),
        }
    }
}

async fn attach_tls_with_retry(
    tls_manager: &torrserver_rs::tls::TlsServerManager,
    bind_ips: Vec<String>,
    http_port: u16,
    router: axum::Router,
    shutdown_rx: tokio::sync::watch::Receiver<ShutdownAction>,
    initial_sets: &torrserver_rs::models::BTSets,
    restarted: bool,
) -> anyhow::Result<()> {
    let max_attempts = if restarted { RESTART_RETRY_ATTEMPTS } else { 1 };
    let mut attempt = 0usize;
    loop {
        attempt += 1;
        match tls_manager
            .attach_and_start(
                bind_ips.clone(),
                http_port,
                router.clone(),
                shutdown_rx.clone(),
                initial_sets,
            )
            .await
        {
            Ok(()) => return Ok(()),
            Err(err)
                if restarted
                    && attempt < max_attempts
                    && is_transient_tls_bind_error(&err) =>
            {
                tokio::time::sleep(RESTART_RETRY_DELAY).await;
            }
            Err(err) => return Err(err),
        }
    }
}

fn cleanup_update_artifacts(exe_path: Option<&Path>) {
    let Some(exe) = exe_path else {
        return;
    };
    #[cfg(windows)]
    {
        let mut old = exe.as_os_str().to_os_string();
        old.push(".old");
        let _ = std::fs::remove_file(PathBuf::from(old));
    }
    if let Some(parent) = exe.parent()
        && let Ok(entries) = std::fs::read_dir(parent)
    {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let s = name.to_string_lossy();
            if s.starts_with(".torrserver-rs.update-") && s.ends_with(".tmp") {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
}

#[cfg(unix)]
fn restart_current_process(exe: &Path, args: &[OsString]) -> anyhow::Result<()> {
    use std::os::unix::process::CommandExt;
    let err = std::process::Command::new(exe)
        .args(args)
        .env("TORRSERVER_RESTARTED", "1")
        .exec();
    Err(anyhow::anyhow!(
        "failed to exec {} during restart: {err}",
        exe.display()
    ))
}

#[cfg(not(unix))]
fn restart_current_process(exe: &Path, args: &[OsString]) -> anyhow::Result<()> {
    std::process::Command::new(exe)
        .args(args)
        .env("TORRSERVER_RESTARTED", "1")
        .spawn()
        .with_context(|| format!("failed to spawn {} during restart", exe.display()))?;
    Ok(())
}

#[cfg(unix)]
async fn wait_unix_sigterm() {
    match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        Ok(mut sigterm) => {
            sigterm.recv().await;
        }
        Err(_) => std::future::pending::<()>().await,
    }
}

#[cfg(not(unix))]
async fn wait_unix_sigterm() {
    std::future::pending::<()>().await;
}

async fn wait_for_shutdown(rx: &mut tokio::sync::watch::Receiver<ShutdownAction>) -> ShutdownAction {
    loop {
        let cur = *rx.borrow_and_update();
        if cur != ShutdownAction::None {
            return cur;
        }
        if rx.changed().await.is_err() {
            return ShutdownAction::Stop;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_bind_addrs_handles_default_list_and_invalid_ip() {
        let def = resolve_bind_addrs(&[], 8090).expect("default");
        assert_eq!(def, vec![SocketAddr::from(([0, 0, 0, 0], 8090))]);

        let custom = resolve_bind_addrs(&["127.0.0.1".to_owned(), "::1".to_owned()], 9000)
            .expect("custom ips");
        assert_eq!(custom.len(), 2);
        assert_eq!(custom[0].port(), 9000);

        let dedup = resolve_bind_addrs(
            &["127.0.0.1".to_owned(), "127.0.0.1".to_owned()],
            8090,
        )
        .expect("dedup ips");
        assert_eq!(dedup.len(), 1);

        let err = resolve_bind_addrs(&["not-an-ip".to_owned()], 8090).expect_err("invalid ip");
        assert!(err.to_string().contains("invalid bind IP address"));
    }

    #[tokio::test]
    async fn wait_for_shutdown_unblocks_on_signal_or_drop() {
        let (tx, mut rx) = tokio::sync::watch::channel(ShutdownAction::None);
        let h = tokio::spawn(async move { wait_for_shutdown(&mut rx).await });
        let _ = tx.send(ShutdownAction::Restart);
        assert_eq!(h.await.expect("join signaled"), ShutdownAction::Restart);

        let (tx2, mut rx2) = tokio::sync::watch::channel(ShutdownAction::None);
        drop(tx2);
        assert_eq!(wait_for_shutdown(&mut rx2).await, ShutdownAction::Stop);
    }
}
