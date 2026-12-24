#![forbid(unsafe_code)]

use std::{
    fmt,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::Context;
use tokio::{net::TcpListener, sync::watch};
use tokio_util::sync::CancellationToken;
use tracing::{
    Event, Level, Subscriber, error,
    field::{Field, Visit},
    info,
};
use tracing_subscriber::{EnvFilter, Layer, layer::Context as LayerContext};

use crate::{
    api::build_router,
    cli::Args,
    state::{
        AppConfig, AppState, SERVER_VERSION, ShutdownAction, apply_debug_logging, upnp_telemetry,
    },
    tls::{TlsServerManager, resolve_bind_addrs},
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

/// Captures `librqbit_upnp` and `librqbit::session` port-forwarding telemetry regardless of console filter.
pub struct UpnpMonitorLayer;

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

pub fn default_env_filter() -> EnvFilter {
    EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,librqbit_upnp=error"))
}

/// Pre-bound embedded server ready to serve without calling `std::process::exit`.
pub struct BoundEmbeddedServer {
    state: AppState,
    shutdown_rx: watch::Receiver<ShutdownAction>,
    listener: TcpListener,
}

/// Reason/origin returned when [`BoundEmbeddedServer::serve_until_shutdown`] exits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddedShutdownOutcome {
    pub stopped_externally: bool,
    pub reason: String,
}

impl BoundEmbeddedServer {
    /// Initializes `AppState` and binds `bind_addr` synchronously before returning so FFI callers
    /// know immediately if port binding or DB initialization failed.
    pub async fn bind(config: AppConfig, bind_addr: SocketAddr) -> anyhow::Result<Self> {
        crate::state::reset_upnp_telemetry();
        let (state, shutdown_rx) = AppState::initialize(config)?;
        apply_debug_logging(state.settings.read().enable_debug);
        let listener = TcpListener::bind(bind_addr)
            .await
            .with_context(|| format!("failed to bind HTTP listener on {bind_addr}"))?;
        let local_addr = listener.local_addr()?;
        info!(%local_addr, data_dir = %state.config.data_dir.display(), "embedded HTTP server bound");
        Ok(Self {
            state,
            shutdown_rx,
            listener,
        })
    }

    pub async fn serve_until_shutdown(self, cancel: CancellationToken) -> EmbeddedShutdownOutcome {
        let BoundEmbeddedServer {
            state,
            mut shutdown_rx,
            listener,
        } = self;

        let local_port = listener
            .local_addr()
            .map(|a| a.port())
            .unwrap_or(state.config.port);
        let engine_for_start = state.engine.clone();
        let engine_for_shutdown = state.engine.clone();
        let tls_manager = state.tls.clone();
        let initial_sets = state.settings.read().clone();
        let shutdown_tx = state.shutdown_tx.clone();
        let shutdown_reason = std::sync::Arc::clone(&state.shutdown_reason);
        let tls_ips = state.config.effective_tls_ips().to_vec();
        let app = build_router(state);

        let mut server_rx = shutdown_rx.clone();
        let http_router = app.clone();
        let http_handle = tokio::spawn(async move {
            axum::serve(
                listener,
                http_router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = wait_for_shutdown(&mut server_rx).await;
            })
            .await
        });

        if let Err(err) = tls_manager
            .attach_and_start(tls_ips, local_port, app, shutdown_rx.clone(), &initial_sets)
            .await
        {
            error!(error = %err, "failed to start embedded HTTPS/TLS listener");
        }

        let mut engine_start_handle = tokio::spawn(async move {
            if let Err(err) = engine_for_start.start().await {
                error!(error = %err, "failed to start embedded torrent engine");
            }
        });

        let stopped_externally = tokio::select! {
            _ = cancel.cancelled() => {
                info!("embedded server received cancellation signal");
                true
            }
            _ = wait_for_shutdown(&mut shutdown_rx) => {
                info!("embedded server received /shutdown request");
                false
            }
        };

        let _ = shutdown_tx.send(ShutdownAction::Stop);
        let _ = shutdown_rx;
        let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let tls_drain = async {
            if tokio::time::timeout_at(drain_deadline, tls_manager.shutdown())
                .await
                .is_err()
            {
                info!("embedded HTTPS drain timeout elapsed");
            }
        };
        let http_drain = async {
            let mut h = http_handle;
            match tokio::time::timeout_at(drain_deadline, &mut h).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(err))) => error!(error = %err, "embedded HTTP server exited with error"),
                Ok(Err(err)) => error!(error = %err, "embedded HTTP server task join error"),
                Err(_) => {
                    info!("embedded HTTP drain timeout elapsed; aborting listener");
                    h.abort();
                }
            }
        };
        let engine_drain = async {
            engine_start_handle.abort();
            let abort_budget = drain_deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .min(Duration::from_millis(250));
            if tokio::time::timeout(abort_budget, &mut engine_start_handle)
                .await
                .is_err()
            {
                tracing::debug!("embedded engine start abort timeout elapsed");
            }
            if tokio::time::timeout_at(drain_deadline, engine_for_shutdown.stop())
                .await
                .is_err()
            {
                info!("embedded engine stop timeout elapsed");
            }
        };
        tokio::join!(tls_drain, http_drain, engine_drain);

        let reason = shutdown_reason.lock().take().unwrap_or_else(|| {
            if stopped_externally {
                "stopped".to_owned()
            } else {
                "user".to_owned()
            }
        });
        EmbeddedShutdownOutcome {
            stopped_externally,
            reason,
        }
    }
}

/// Runs the standalone CLI server lifecycle until `Ctrl+C`, `SIGTERM`, `/shutdown`, or `/restart`.
pub async fn run_cli_server(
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

    cleanup_update_artifacts(config.exe_path.as_deref());

    let mut engine_start_handle = tokio::spawn(async move {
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

    let _ = shutdown_tx.send(action);
    let _ = shutdown_rx;
    let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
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

    engine_start_handle.abort();
    if tokio::time::timeout(Duration::from_millis(250), &mut engine_start_handle)
        .await
        .is_err()
    {
        tracing::debug!("engine start abort timeout elapsed");
    }
    engine_for_shutdown.stop().await;

    Ok(action)
}

const RESTART_RETRY_ATTEMPTS: usize = 25;
const RESTART_RETRY_DELAY: Duration = Duration::from_millis(200);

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
) -> anyhow::Result<(AppState, watch::Receiver<ShutdownAction>)> {
    let max_attempts = if restarted { RESTART_RETRY_ATTEMPTS } else { 1 };
    let mut attempt = 0usize;
    loop {
        attempt += 1;
        match AppState::initialize(config.clone()) {
            Ok(pair) => return Ok(pair),
            Err(err)
                if restarted && attempt < max_attempts && is_transient_restart_db_error(&err) =>
            {
                tokio::time::sleep(RESTART_RETRY_DELAY).await;
            }
            Err(err) => return Err(err),
        }
    }
}

async fn bind_listener_with_retry(
    addr: SocketAddr,
    restarted: bool,
) -> std::io::Result<TcpListener> {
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
    tls_manager: &TlsServerManager,
    bind_ips: Vec<String>,
    http_port: u16,
    router: axum::Router,
    shutdown_rx: watch::Receiver<ShutdownAction>,
    initial_sets: &crate::models::BTSets,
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
                if restarted && attempt < max_attempts && is_transient_tls_bind_error(&err) =>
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

pub async fn wait_for_shutdown(rx: &mut watch::Receiver<ShutdownAction>) -> ShutdownAction {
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
    use bytes::Bytes;
    use tokio::io::AsyncWriteExt;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bound_embedded_server_stops_within_2s_with_open_stream() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cfg = AppConfig {
            port: 0,
            ips: vec!["127.0.0.1".to_owned()],
            data_dir: tmp.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: Some("127.0.0.1:0".to_owned()),
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: Vec::new(),
            ssl_only: false,
            exe_path: None,
            embedded_android: true,
        };
        let bound = BoundEmbeddedServer::bind(cfg, SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("bind embedded server");
        let port = bound.listener.local_addr().expect("local_addr").port();
        let state = bound.state.clone();

        let cancel = CancellationToken::new();
        let cancel_serve = cancel.clone();
        let serve_task =
            tokio::spawn(async move { bound.serve_until_shutdown(cancel_serve).await });

        // Wait briefly for engine start task, then add a 1-piece torrent with no peers
        // so `/stream/...&play` blocks on `FileStream` until `engine.stop()` unblocks it.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut info = Vec::new();
        info.extend_from_slice(
            b"d6:lengthi16384e4:name8:demo.mkv12:piece lengthi16384e6:pieces20:",
        );
        info.extend_from_slice(&[0x11u8; 20]);
        info.push(b'e');
        let mut torrent = Vec::new();
        torrent.extend_from_slice(b"d4:info");
        torrent.extend_from_slice(&info);
        torrent.push(b'e');
        let added = state
            .engine
            .add_torrent_bytes(
                Bytes::from(torrent),
                "Embedded Drain Test",
                "",
                "",
                "",
                true,
            )
            .await
            .expect("add torrent");

        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connect HTTP");
        let req = format!(
            "GET /stream/demo.mkv?link={}&index=1&play HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n",
            added.hash
        );
        stream.write_all(req.as_bytes()).await.expect("write GET");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let start = tokio::time::Instant::now();
        cancel.cancel();
        let outcome = tokio::time::timeout(Duration::from_secs(2), serve_task)
            .await
            .expect("serve_until_shutdown should finish within 2s")
            .expect("serve_task join");
        assert!(outcome.stopped_externally);
        assert!(start.elapsed() < Duration::from_secs(2));
        drop(stream);
    }
}
