use std::{
    fs::File,
    io::BufReader,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use axum::{Router, body::Body, extract::ConnectInfo};
use hyper::{Request, service::service_fn};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder as AutoConnBuilder,
};
use parking_lot::RwLock;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use serde::Serialize;
use tokio::{
    net::TcpListener,
    sync::{Mutex, Semaphore, watch},
    task::JoinHandle,
};
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt;
use tracing::{debug, info, warn};

use crate::models::BTSets;

const MAX_CONCURRENT_TLS_HANDSHAKES: usize = 128;
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Marker extension inserted on requests accepted over the built-in HTTPS/TLS listener.
#[derive(Debug, Clone, Copy)]
pub struct TlsConnection;

/// Runtime HTTPS/TLS status exposed via `GET /network/status` and `GET /tls/status`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct TlsRuntimeStatus {
    pub enabled: bool,
    pub active: bool,
    pub port: u16,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EffectiveTlsConfig {
    port: u16,
    cert: String,
    key: String,
}

struct RunningTls {
    config: EffectiveTlsConfig,
    acceptor_cfg: Arc<RwLock<Arc<rustls::ServerConfig>>>,
    stop_tx: watch::Sender<bool>,
    handles: Vec<JoinHandle<()>>,
    bound_addrs: Vec<SocketAddr>,
}

struct TlsManagerInner {
    bind_ips: RwLock<Vec<String>>,
    http_port: RwLock<u16>,
    ssl_only: RwLock<bool>,
    shutting_down: AtomicBool,
    active_stop_tx: RwLock<Option<watch::Sender<bool>>>,
    router: RwLock<Option<Router>>,
    app_shutdown_rx: RwLock<Option<watch::Receiver<crate::state::ShutdownAction>>>,
    running: Mutex<Option<RunningTls>>,
    status: RwLock<TlsRuntimeStatus>,
}

/// Live-reloadable pure-Rust HTTPS/TLS listener manager (`tokio-rustls` + `rustls-rustcrypto`).
#[derive(Clone)]
pub struct TlsServerManager {
    inner: Arc<TlsManagerInner>,
}

impl Default for TlsServerManager {
    fn default() -> Self {
        Self::new(Vec::new(), 0, false)
    }
}

impl TlsServerManager {
    pub fn new(bind_ips: Vec<String>, http_port: u16, ssl_only: bool) -> Self {
        Self {
            inner: Arc::new(TlsManagerInner {
                bind_ips: RwLock::new(bind_ips),
                http_port: RwLock::new(http_port),
                ssl_only: RwLock::new(ssl_only),
                shutting_down: AtomicBool::new(false),
                active_stop_tx: RwLock::new(None),
                router: RwLock::new(None),
                app_shutdown_rx: RwLock::new(None),
                running: Mutex::new(None),
                status: RwLock::new(TlsRuntimeStatus::default()),
            }),
        }
    }

    pub fn is_ssl_only(&self) -> bool {
        *self.inner.ssl_only.read()
    }

    pub fn status(&self) -> TlsRuntimeStatus {
        self.inner.status.read().clone()
    }

    pub async fn bound_addrs(&self) -> Vec<SocketAddr> {
        let guard = self.inner.running.lock().await;
        guard
            .as_ref()
            .map(|r| r.bound_addrs.clone())
            .unwrap_or_default()
    }

    /// Attaches the HTTP router + shutdown signal and starts the HTTPS listener if configured.
    pub async fn attach_and_start(
        &self,
        bind_ips: Vec<String>,
        http_port: u16,
        router: Router,
        shutdown_rx: watch::Receiver<crate::state::ShutdownAction>,
        initial_sets: &BTSets,
    ) -> anyhow::Result<()> {
        if self.inner.shutting_down.load(Ordering::Acquire) {
            anyhow::bail!("TLS server is shutting down");
        }
        *self.inner.bind_ips.write() = bind_ips;
        *self.inner.http_port.write() = http_port;
        *self.inner.router.write() = Some(router);
        *self.inner.app_shutdown_rx.write() = Some(shutdown_rx);
        self.apply_settings(initial_sets).await
    }

    fn validate_settings_paths(
        &self,
        sets: &BTSets,
    ) -> anyhow::Result<Option<(u16, std::path::PathBuf, std::path::PathBuf)>> {
        let ssl_only = *self.inner.ssl_only.read();
        if sets.ssl_port <= 0 {
            if ssl_only {
                anyhow::bail!("cannot disable TLS (SslPort = 0) while --ssl-only is enabled");
            }
            return Ok(None);
        }
        let port = u16::try_from(sets.ssl_port)
            .map_err(|_| anyhow::anyhow!("SslPort out of range (1..=65535)"))?;
        if port == 0 {
            if ssl_only {
                anyhow::bail!("cannot disable TLS (SslPort = 0) while --ssl-only is enabled");
            }
            return Ok(None);
        }
        let http_port = *self.inner.http_port.read();
        if !ssl_only && http_port != 0 && port == http_port {
            anyhow::bail!("SslPort ({port}) must differ from HTTP --port ({http_port})");
        }
        let cert = sets.ssl_cert.trim();
        let key = sets.ssl_key.trim();
        if cert.is_empty() || key.is_empty() {
            anyhow::bail!("SslCert and SslKey are required when SslPort > 0");
        }
        Ok(Some((
            port,
            std::path::PathBuf::from(cert),
            std::path::PathBuf::from(key),
        )))
    }

    /// Validates TLS settings (`port != http_port`, non-empty cert/key, valid matching PEM files) without stopping live TLS.
    pub fn validate_settings(
        &self,
        sets: &BTSets,
    ) -> anyhow::Result<Option<Arc<rustls::ServerConfig>>> {
        let Some((_, cert_path, key_path)) = self.validate_settings_paths(sets)? else {
            return Ok(None);
        };
        let cfg = load_rustls_server_config(&cert_path, &key_path)?;
        Ok(Some(cfg))
    }

    /// Non-blocking variant of [`Self::validate_settings`] that reads PEM files via `spawn_blocking`.
    pub async fn validate_settings_async(
        &self,
        sets: &BTSets,
    ) -> anyhow::Result<Option<Arc<rustls::ServerConfig>>> {
        let Some((_, cert_path, key_path)) = self.validate_settings_paths(sets)? else {
            return Ok(None);
        };
        let cfg =
            tokio::task::spawn_blocking(move || load_rustls_server_config(&cert_path, &key_path))
                .await
                .context("TLS certificate loading task panicked")??;
        Ok(Some(cfg))
    }

    /// Validates and applies updated `BTSets` TLS parameters, hot-restarting or reloading only the TLS listener.
    pub async fn apply_settings(&self, sets: &BTSets) -> anyhow::Result<()> {
        if self.inner.shutting_down.load(Ordering::Acquire) {
            anyhow::bail!("TLS server is shutting down");
        }

        // Load and validate PEM files outside `inner.running` so stalled storage cannot block shutdown drain.
        let validated = self.validate_settings_async(sets).await;
        if self.inner.shutting_down.load(Ordering::Acquire) {
            anyhow::bail!("TLS server is shutting down");
        }

        let mut guard = self.inner.running.lock().await;
        if self.inner.shutting_down.load(Ordering::Acquire) {
            anyhow::bail!("TLS server is shutting down");
        }

        let server_cfg = match validated {
            Ok(Some(cfg)) => cfg,
            Ok(None) => {
                if let Some(prev) = guard.take() {
                    stop_running_tls(prev).await;
                }
                *self.inner.status.write() = TlsRuntimeStatus::default();
                return Ok(());
            }
            Err(err) => {
                self.record_error(guard.as_ref(), err.to_string());
                return Err(err);
            }
        };

        let port = sets.ssl_port as u16;
        let next_cfg = EffectiveTlsConfig {
            port,
            cert: sets.ssl_cert.trim().to_owned(),
            key: sets.ssl_key.trim().to_owned(),
        };

        let router_opt = self.inner.router.read().clone();
        let Some(router) = router_opt else {
            // Router not attached yet (early validation path); record configured state only.
            return Ok(());
        };

        if let Some(ref mut running) = *guard
            && (running.config.port == next_cfg.port
                || running
                    .bound_addrs
                    .iter()
                    .any(|a| a.port() == next_cfg.port))
        {
            *running.acceptor_cfg.write() = server_cfg;
            running.config = next_cfg;
            let actual_port = running
                .bound_addrs
                .first()
                .map(|a| a.port())
                .unwrap_or(port);
            *self.inner.status.write() = TlsRuntimeStatus {
                enabled: true,
                active: true,
                port: actual_port,
                last_error: None,
            };
            info!(port = actual_port, "reloaded TLS server configuration");
            return Ok(());
        }

        self.start_or_swap_locked(&mut guard, next_cfg, server_cfg, router)
            .await
    }

    /// Re-reads certificate and private key PEM files from disk for the currently active TLS listener.
    pub async fn reload_certificates(&self, sets: &BTSets) -> anyhow::Result<TlsRuntimeStatus> {
        self.apply_settings(sets).await?;
        Ok(self.status())
    }

    /// Starts HTTPS directly on an explicit port (`0` allowed in tests for OS ephemeral binding).
    #[cfg(test)]
    pub async fn start_for_tests(
        &self,
        router: Router,
        shutdown_rx: watch::Receiver<crate::state::ShutdownAction>,
        port: u16,
        cert_path: &Path,
        key_path: &Path,
    ) -> anyhow::Result<u16> {
        *self.inner.bind_ips.write() = vec!["127.0.0.1".to_owned()];
        *self.inner.http_port.write() = 0;
        *self.inner.router.write() = Some(router.clone());
        *self.inner.app_shutdown_rx.write() = Some(shutdown_rx);

        let server_cfg = load_rustls_server_config(cert_path, key_path)?;
        let next_cfg = EffectiveTlsConfig {
            port,
            cert: cert_path.to_string_lossy().into_owned(),
            key: key_path.to_string_lossy().into_owned(),
        };
        let mut guard = self.inner.running.lock().await;
        self.start_or_swap_locked(&mut guard, next_cfg, server_cfg, router)
            .await?;
        Ok(self.status().port)
    }

    async fn start_or_swap_locked(
        &self,
        guard: &mut Option<RunningTls>,
        next_cfg: EffectiveTlsConfig,
        server_cfg: Arc<rustls::ServerConfig>,
        router: Router,
    ) -> anyhow::Result<()> {
        let bind_ips = self.inner.bind_ips.read().clone();
        let addrs = match resolve_bind_addrs(&bind_ips, next_cfg.port) {
            Ok(a) => a,
            Err(err) => {
                self.record_error(guard.as_ref(), err.to_string());
                return Err(err);
            }
        };

        let mut listeners = Vec::with_capacity(addrs.len());
        let mut bound_addrs = Vec::with_capacity(addrs.len());
        for addr in addrs {
            match TcpListener::bind(addr).await {
                Ok(l) => {
                    let local = l
                        .local_addr()
                        .with_context(|| format!("failed to read local TLS address for {addr}"))?;
                    bound_addrs.push(local);
                    listeners.push(l);
                }
                Err(err) => {
                    let msg = format!("failed to bind HTTPS listener on {addr}: {err}");
                    self.record_error(guard.as_ref(), msg.clone());
                    anyhow::bail!(msg);
                }
            }
        }

        // Stop old TLS listener only after the new sockets & ServerConfig are ready.
        if let Some(prev) = guard.take() {
            stop_running_tls(prev).await;
        }

        let (stop_tx, stop_rx) = watch::channel(false);
        *self.inner.active_stop_tx.write() = Some(stop_tx.clone());
        let app_shutdown = self.inner.app_shutdown_rx.read().clone();
        let acceptor_cfg = Arc::new(RwLock::new(server_cfg));
        let handshake_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_TLS_HANDSHAKES));

        let mut handles = Vec::with_capacity(listeners.len());
        for listener in listeners {
            let local_addr = listener.local_addr()?;
            info!(%local_addr, "HTTPS/TLS server listening");
            let loop_router = router.clone();
            let loop_cfg = Arc::clone(&acceptor_cfg);
            let loop_sem = Arc::clone(&handshake_sem);
            let loop_stop = stop_rx.clone();
            let loop_app_stop = app_shutdown.clone();
            handles.push(tokio::spawn(async move {
                run_tls_accept_loop(
                    listener,
                    loop_router,
                    loop_cfg,
                    loop_sem,
                    loop_stop,
                    loop_app_stop,
                )
                .await;
            }));
        }

        let actual_port = bound_addrs
            .first()
            .map(|a| a.port())
            .unwrap_or(next_cfg.port);
        *guard = Some(RunningTls {
            config: next_cfg,
            acceptor_cfg,
            stop_tx,
            handles,
            bound_addrs,
        });
        *self.inner.status.write() = TlsRuntimeStatus {
            enabled: true,
            active: true,
            port: actual_port,
            last_error: None,
        };
        Ok(())
    }

    fn record_error(&self, running: Option<&RunningTls>, err: String) {
        let mut st = self.inner.status.write();
        if let Some(r) = running {
            st.enabled = true;
            st.active = true;
            st.port = r
                .bound_addrs
                .first()
                .map(|a| a.port())
                .unwrap_or(r.config.port);
        } else {
            st.enabled = false;
            st.active = false;
            st.port = 0;
        }
        st.last_error = Some(err);
    }

    pub async fn shutdown(&self) {
        struct ShutdownResetGuard<'a>(&'a TlsManagerInner);
        impl Drop for ShutdownResetGuard<'_> {
            fn drop(&mut self) {
                self.0.shutting_down.store(true, Ordering::Release);
                *self.0.router.write() = None;
                *self.0.app_shutdown_rx.write() = None;
            }
        }

        // Synchronously break Router <-> AppState Arc cycles before any `.await` so drain
        // cancellation cannot leak the router or keep redb/sockets alive across restarts.
        self.inner.shutting_down.store(true, Ordering::Release);
        if let Some(stop_tx) = self.inner.active_stop_tx.write().take() {
            let _ = stop_tx.send(true);
        }
        *self.inner.router.write() = None;
        *self.inner.app_shutdown_rx.write() = None;
        self.inner.status.write().active = false;
        let _reset_guard = ShutdownResetGuard(&self.inner);

        let prev = {
            let mut guard = self.inner.running.lock().await;
            guard.take()
        };
        if let Some(running) = prev {
            stop_running_tls(running).await;
        }
    }
}

async fn stop_running_tls(running: RunningTls) {
    let _ = running.stop_tx.send(true);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    for mut handle in running.handles {
        if tokio::time::timeout_at(deadline, &mut handle)
            .await
            .is_err()
        {
            handle.abort();
        }
    }
}

async fn run_tls_accept_loop(
    listener: TcpListener,
    router: Router,
    acceptor_cfg: Arc<RwLock<Arc<rustls::ServerConfig>>>,
    handshake_sem: Arc<Semaphore>,
    mut stop_rx: watch::Receiver<bool>,
    mut app_shutdown_rx: Option<watch::Receiver<crate::state::ShutdownAction>>,
) {
    loop {
        let permit = tokio::select! {
            res = handshake_sem.clone().acquire_owned() => match res {
                Ok(p) => p,
                Err(_) => break,
            },
            _ = wait_watch_true(&mut stop_rx) => break,
            _ = wait_optional_app_shutdown(&mut app_shutdown_rx) => break,
        };

        let accepted = tokio::select! {
            res = listener.accept() => res,
            _ = wait_watch_true(&mut stop_rx) => break,
            _ = wait_optional_app_shutdown(&mut app_shutdown_rx) => break,
        };

        let (stream, peer_addr) = match accepted {
            Ok(pair) => pair,
            Err(err) => {
                warn!(error = %err, "HTTPS listener accept error");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };

        let cfg = Arc::clone(&*acceptor_cfg.read());
        let acceptor = TlsAcceptor::from(cfg);
        let conn_router = router.clone();
        let mut conn_stop = stop_rx.clone();
        let mut conn_app_stop = app_shutdown_rx.clone();

        tokio::spawn(async move {
            let _permit = permit;
            let tls_stream =
                match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                    Ok(Ok(s)) => s,
                    Ok(Err(err)) => {
                        debug!(%peer_addr, error = %err, "TLS handshake failed");
                        return;
                    }
                    Err(_) => {
                        debug!(%peer_addr, "TLS handshake timed out");
                        return;
                    }
                };
            // Release handshake slot immediately so long-lived streams do not block new handshakes.
            drop(_permit);

            let io = TokioIo::new(tls_stream);
            let svc = service_fn(move |mut req: Request<hyper::body::Incoming>| {
                let svc = conn_router.clone();
                req.extensions_mut().insert(ConnectInfo(peer_addr));
                req.extensions_mut().insert(TlsConnection);
                async move {
                    let axum_req = req.map(Body::new);
                    svc.oneshot(axum_req).await
                }
            });

            let builder = AutoConnBuilder::new(TokioExecutor::new());
            let conn = builder.serve_connection_with_upgrades(io, svc);
            tokio::pin!(conn);
            tokio::select! {
                res = conn.as_mut() => {
                    if let Err(err) = res {
                        debug!(%peer_addr, error = %err, "HTTPS connection ended");
                    }
                }
                _ = wait_watch_true(&mut conn_stop) => {
                    conn.as_mut().graceful_shutdown();
                    let _ = tokio::time::timeout(Duration::from_secs(2), conn).await;
                }
                _ = wait_optional_app_shutdown(&mut conn_app_stop) => {
                    conn.as_mut().graceful_shutdown();
                    let _ = tokio::time::timeout(Duration::from_secs(2), conn).await;
                }
            }
        });
    }
}

async fn wait_watch_true(rx: &mut watch::Receiver<bool>) {
    while !*rx.borrow_and_update() {
        if rx.changed().await.is_err() {
            break;
        }
    }
}

async fn wait_optional_app_shutdown(
    rx_opt: &mut Option<watch::Receiver<crate::state::ShutdownAction>>,
) {
    match rx_opt {
        Some(rx) => {
            while *rx.borrow_and_update() == crate::state::ShutdownAction::None {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        }
        None => std::future::pending::<()>().await,
    }
}

/// Loads certificate chain and private key PEM files into a pure-Rust `rustls::ServerConfig`.
/// Never embeds raw private key bytes/contents in returned errors.
pub fn load_rustls_server_config(
    cert_path: &Path,
    key_path: &Path,
) -> anyhow::Result<Arc<rustls::ServerConfig>> {
    let cert_file = File::open(cert_path).map_err(|err| {
        anyhow::anyhow!(
            "failed to open TLS certificate {}: {err}",
            cert_path.display()
        )
    })?;
    let mut cert_reader = BufReader::new(cert_file);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| {
            anyhow::anyhow!(
                "failed to parse TLS certificate PEM {}: {err}",
                cert_path.display()
            )
        })?;
    if certs.is_empty() {
        anyhow::bail!(
            "TLS certificate PEM {} contains no certificates",
            cert_path.display()
        );
    }

    let key_file = File::open(key_path).map_err(|err| {
        anyhow::anyhow!(
            "failed to open TLS private key {}: {err}",
            key_path.display()
        )
    })?;
    let mut key_reader = BufReader::new(key_file);
    let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut key_reader)
        .map_err(|_| {
            anyhow::anyhow!(
                "invalid TLS private key PEM format in {}",
                key_path.display()
            )
        })?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "TLS private key PEM {} contains no private key",
                key_path.display()
            )
        })?;

    let provider = Arc::new(rustls_rustcrypto::provider());
    let certified_key =
        rustls::sign::CertifiedKey::from_der(certs.clone(), key.clone_key(), provider.as_ref())
            .map_err(|err| anyhow::anyhow!("invalid TLS certificate/private key pair: {err}"))?;
    verify_cert_key_match(&certified_key, &certs[0], provider.as_ref())?;

    let mut cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|err| anyhow::anyhow!("TLS protocol version config error: {err}"))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|err| anyhow::anyhow!("invalid TLS certificate/private key pair: {err}"))?;
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(Arc::new(cfg))
}

fn verify_cert_key_match(
    certified_key: &rustls::sign::CertifiedKey,
    leaf_cert: &CertificateDer<'_>,
    provider: &rustls::crypto::CryptoProvider,
) -> anyhow::Result<()> {
    match certified_key.keys_match() {
        Ok(()) => Ok(()),
        Err(rustls::Error::InconsistentKeys(rustls::InconsistentKeys::KeyMismatch)) => {
            anyhow::bail!("TLS certificate public key does not match private key")
        }
        Err(rustls::Error::InconsistentKeys(rustls::InconsistentKeys::Unknown)) => {
            // Providers like rustls-rustcrypto omit SigningKey::public_key(); verify with a probe signature.
            const PROBE_MSG: &[u8] = b"torrserver-rs-cert-key-probe";
            let schemes: Vec<rustls::SignatureScheme> = provider
                .signature_verification_algorithms
                .mapping
                .iter()
                .map(|(s, _)| *s)
                .collect();
            let signer = certified_key.key.choose_scheme(&schemes).ok_or_else(|| {
                anyhow::anyhow!("TLS private key offers no supported signature scheme")
            })?;
            let scheme = signer.scheme();
            let sig = signer
                .sign(PROBE_MSG)
                .map_err(|err| anyhow::anyhow!("TLS private key failed probe signature: {err}"))?;
            let end_entity = webpki::EndEntityCert::try_from(leaf_cert)
                .map_err(|err| anyhow::anyhow!("invalid leaf TLS certificate: {err}"))?;
            let (_, algs) = provider
                .signature_verification_algorithms
                .mapping
                .iter()
                .find(|(s, _)| *s == scheme)
                .ok_or_else(|| {
                    anyhow::anyhow!("no verification algorithm for TLS signature scheme {scheme:?}")
                })?;
            let verified = algs
                .iter()
                .any(|alg| end_entity.verify_signature(*alg, PROBE_MSG, &sig).is_ok());
            if !verified {
                anyhow::bail!("TLS certificate public key does not match private key");
            }
            Ok(())
        }
        Err(err) => anyhow::bail!("invalid TLS certificate/private key pair: {err}"),
    }
}

/// Resolves bind IP strings into socket addresses (`0.0.0.0:port` when `ips` is empty).
pub fn resolve_bind_addrs(ips: &[String], port: u16) -> anyhow::Result<Vec<SocketAddr>> {
    if ips.is_empty() {
        return Ok(vec![SocketAddr::new(
            IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            port,
        )]);
    }

    let mut out = Vec::with_capacity(ips.len());
    for ip in ips {
        let parsed: IpAddr = ip
            .parse()
            .with_context(|| format!("invalid bind IP address: {ip}"))?;
        let addr = SocketAddr::new(parsed, port);
        if !out.contains(&addr) {
            out.push(addr);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_rustls_server_config_rejects_mismatched_cert_and_key() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        // Valid cert for key A, paired with unrelated key B -> keys_match() must reject.
        const CERT_A: &str = "\
-----BEGIN CERTIFICATE-----
MIIBmzCCAUGgAwIBAgIUMnIKMvc0L4m6cpGA9oUjvEaZedswCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIwNjA4MTQyNloYDzIwNzYxMTIz
MDgxNDI2WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAQQo4v9kIrxMc2qXV3ZcaaEvFwL1JQaC7tnNTrvOQyV9GfcCw+L0+3v
UNuTScrHcPLxXctwtXHnPOKk8w3+x5suo28wbTAdBgNVHQ4EFgQUSn2q1MY7WEP5
dTK9AHgIcXhL3iAwHwYDVR0jBBgwFoAUSn2q1MY7WEP5dTK9AHgIcXhL3iAwDwYD
VR0TAQH/BAUwAwEB/zAaBgNVHREEEzARgglsb2NhbGhvc3SHBH8AAAEwCgYIKoZI
zj0EAwIDSAAwRQIgJD0E+BQqkGtVtyXah2au9JR8NPw0dYcdEq5NR0ydDLMCIQCw
GZxrkV5QecMCPn2raeoZPCxMqi5sUUwAor3YNsnn8A==
-----END CERTIFICATE-----
";
        const KEY_B: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgjEspFUU4Aq6mmS50
e29CdN33gHZ2g7dsBRHd7//RKtehRANCAAR7IQTl84QDttqRXHyfItXCkDQUX+sX
u+SMGfVwpywkKKu4mzxTazYH/2ng2JDJhbtOPqG3ft8r5w7KpbVIAYpl
-----END PRIVATE KEY-----
";
        let cert_path = dir.path().join("cert_a.pem");
        let key_path = dir.path().join("key_b.pem");
        std::fs::write(&cert_path, CERT_A).expect("write cert");
        std::fs::write(&key_path, KEY_B).expect("write key");

        let err = load_rustls_server_config(&cert_path, &key_path)
            .expect_err("mismatched cert+key pair must fail immediately");
        let msg = err.to_string();
        assert!(
            msg.contains("does not match"),
            "expected key mismatch error from keys_match(), got: {msg}"
        );
        assert!(!msg.contains("BEGIN PRIVATE KEY"), "error leaked key PEM");
    }

    #[tokio::test]
    async fn shutdown_clears_router_and_app_shutdown_rx() {
        crate::init_crypto_provider();
        let dir = tempfile::TempDir::new().expect("temp dir");
        let cert_path = dir.path().join("cert.pem");
        let key_path = dir.path().join("key.pem");
        const CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBmzCCAUGgAwIBAgIUMnIKMvc0L4m6cpGA9oUjvEaZedswCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIwNjA4MTQyNloYDzIwNzYxMTIz
MDgxNDI2WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAQQo4v9kIrxMc2qXV3ZcaaEvFwL1JQaC7tnNTrvOQyV9GfcCw+L0+3v
UNuTScrHcPLxXctwtXHnPOKk8w3+x5suo28wbTAdBgNVHQ4EFgQUSn2q1MY7WEP5
dTK9AHgIcXhL3iAwHwYDVR0jBBgwFoAUSn2q1MY7WEP5dTK9AHgIcXhL3iAwDwYD
VR0TAQH/BAUwAwEB/zAaBgNVHREEEzARgglsb2NhbGhvc3SHBH8AAAEwCgYIKoZI
zj0EAwIDSAAwRQIgJD0E+BQqkGtVtyXah2au9JR8NPw0dYcdEq5NR0ydDLMCIQCw
GZxrkV5QecMCPn2raeoZPCxMqi5sUUwAor3YNsnn8A==
-----END CERTIFICATE-----
";
        const KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgTXQ0Fi8oI8qimXwx
YsNdbItdWXu8gB6ofob8zV2mlOyhRANCAAQQo4v9kIrxMc2qXV3ZcaaEvFwL1JQa
C7tnNTrvOQyV9GfcCw+L0+3vUNuTScrHcPLxXctwtXHnPOKk8w3+x5su
-----END PRIVATE KEY-----
";
        std::fs::write(&cert_path, CERT_PEM).expect("write cert");
        std::fs::write(&key_path, KEY_PEM).expect("write key");

        let sentinel = Arc::new(());
        let captured = Arc::clone(&sentinel);
        let router = Router::new().route(
            "/",
            axum::routing::get(move || {
                let _keep = Arc::clone(&captured);
                async { "ok" }
            }),
        );
        let (_tx, rx) = watch::channel(crate::state::ShutdownAction::None);
        let mgr = TlsServerManager::default();
        let port = mgr
            .start_for_tests(router, rx, 0, &cert_path, &key_path)
            .await
            .expect("start_for_tests");
        assert_ne!(port, 0);
        assert!(Arc::strong_count(&sentinel) > 1);

        mgr.shutdown().await;
        assert!(mgr.inner.router.read().is_none());
        assert!(mgr.inner.app_shutdown_rx.read().is_none());
        assert_eq!(Arc::strong_count(&sentinel), 1);
    }

    #[tokio::test]
    async fn cancelled_shutdown_breaks_router_cycle_and_rejects_apply_settings() {
        crate::init_crypto_provider();
        let dir = tempfile::TempDir::new().expect("temp dir");
        let cert_path = dir.path().join("cert.pem");
        let key_path = dir.path().join("key.pem");
        const CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBmzCCAUGgAwIBAgIUMnIKMvc0L4m6cpGA9oUjvEaZedswCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIwNjA4MTQyNloYDzIwNzYxMTIz
MDgxNDI2WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAQQo4v9kIrxMc2qXV3ZcaaEvFwL1JQaC7tnNTrvOQyV9GfcCw+L0+3v
UNuTScrHcPLxXctwtXHnPOKk8w3+x5suo28wbTAdBgNVHQ4EFgQUSn2q1MY7WEP5
dTK9AHgIcXhL3iAwHwYDVR0jBBgwFoAUSn2q1MY7WEP5dTK9AHgIcXhL3iAwDwYD
VR0TAQH/BAUwAwEB/zAaBgNVHREEEzARgglsb2NhbGhvc3SHBH8AAAEwCgYIKoZI
zj0EAwIDSAAwRQIgJD0E+BQqkGtVtyXah2au9JR8NPw0dYcdEq5NR0ydDLMCIQCw
GZxrkV5QecMCPn2raeoZPCxMqi5sUUwAor3YNsnn8A==
-----END CERTIFICATE-----
";
        const KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgTXQ0Fi8oI8qimXwx
YsNdbItdWXu8gB6ofob8zV2mlOyhRANCAAQQo4v9kIrxMc2qXV3ZcaaEvFwL1JQa
C7tnNTrvOQyV9GfcCw+L0+3vUNuTScrHcPLxXctwtXHnPOKk8w3+x5su
-----END PRIVATE KEY-----
";
        std::fs::write(&cert_path, CERT_PEM).expect("write cert");
        std::fs::write(&key_path, KEY_PEM).expect("write key");

        let db = crate::db::TorrDb::open(dir.path(), false).expect("open db");
        let db_sentinel = Arc::new(db);
        let captured_db = Arc::clone(&db_sentinel);
        let router = Router::new().route(
            "/",
            axum::routing::get(move || {
                let _hold = Arc::clone(&captured_db);
                async { "ok" }
            }),
        );
        let (_tx, rx) = watch::channel(crate::state::ShutdownAction::None);
        let mgr = TlsServerManager::default();
        let _port = mgr
            .start_for_tests(router, rx, 0, &cert_path, &key_path)
            .await
            .expect("start_for_tests");

        // Hold `running` lock so `shutdown()` suspends at `running.lock().await` and gets cancelled.
        let lock_guard = mgr.inner.running.lock().await;
        let cancel_res = tokio::time::timeout(Duration::from_millis(5), mgr.shutdown()).await;
        assert!(
            cancel_res.is_err(),
            "shutdown should time out while lock is held"
        );
        drop(lock_guard);
        for _ in 0..20 {
            if Arc::strong_count(&db_sentinel) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert!(mgr.inner.router.read().is_none());
        assert!(mgr.inner.app_shutdown_rx.read().is_none());
        assert_eq!(Arc::strong_count(&db_sentinel), 1);
        drop(db_sentinel);

        // Reopening config.redb on the same data_dir must succeed immediately without lock held.
        let reopened = crate::db::TorrDb::open(dir.path(), false).expect("reopen redb");
        drop(reopened);

        // New apply_settings / reload calls must be rejected after shutdown started.
        let sets = BTSets {
            ssl_port: 8443,
            ssl_cert: cert_path.to_string_lossy().into_owned(),
            ssl_key: key_path.to_string_lossy().into_owned(),
            ..BTSets::default()
        };
        assert!(mgr.apply_settings(&sets).await.is_err());

        mgr.shutdown().await;
    }

    #[tokio::test]
    async fn reqwest_client_uses_pure_rust_platform_verifier_shim() {
        crate::init_crypto_provider();

        let default_client = reqwest::Client::builder()
            .build()
            .expect("default reqwest client should build via Verifier::new");

        let dir = tempfile::TempDir::new().expect("temp dir");
        let cert_path = dir.path().join("cert.pem");
        let key_path = dir.path().join("key.pem");
        const CA_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIICzDCCAbSgAwIBAgIJAP1mnHlpNvUSMA0GCSqGSIb3DQEBCwUAMBIxEDAOBgNVBAMTB1Rlc3Qg
Q0EwIBcNMjYxMjE0MjAwMzUxWhgPMjA3NTAxMDEwMDAwMDBaMBIxEDAOBgNVBAMTB1Rlc3QgQ0Ew
ggEiMA0GCSqGSIb3DQEBAQUAA4IBDwAwggEKAoIBAQC7+2+/pC/C6XdVdBpJG6q9UKHZE0PDe2s2
MR4EuPB6E9nYC4EzaFOWhuIpnSWXF/bz3qwJtaKGG7U7B/JjwZMr8QBcyhF3vKpaYz2PS8TKOeR7
tQ7mc27BvNscqXk1dt5N7h1zRzAzV4hkZpWdUmMd21oFnqv2E79MoC882D1O0f5iAlsJs1Jxtcj3
cR+DUfb2UlKhVx9onqOJjtNLPWaYunVHjsd5HcOipe15zqH9o0SZ88tny+WYJjAI6Mu5ZfSwBxVD
HpZ5GuSBFWasQo5xNi4teBHsMct78j1UrxipPa57dN1CBGBXyqu284Ifp0mGs9vlapnWZvy36XUj
EnOVAgMBAAGjIzAhMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0PAQH/BAQDAgIEMA0GCSqGSIb3DQEB
CwUAA4IBAQAy2kAVDLOF1nx9qeqD2qo39iBseoQZgNGPxKh5WUGAQMkcEyit4cf4X+ib7EcOEbJH
JFC1AGU5M9X8LOvQsaO2owYM1xtg8eOkI46Jm/npsj+SObAKrdu2DCyWBF/QTPoPF6qhqrltNIFd
2VP1+sFs3L7slTYSEaKr+K9tpRrAHLQG438WpSVze+guPvARLw6D4AFYhTyf3cJyr1dY1ZqAWdkJ
+NOapHEabEfgBcZhF1u7qfyCrk9uVmenLOHvZuXvQwpJ+9ph8W/8Oe4UU6pdixf0fKkAwbWiG+Wa
qEGb+QiRwu/to8u9LMsDj8GoTO4Bae4scsPGuOjk5DirYcHM
-----END CERTIFICATE-----
";
        const LEAF_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIICGzCCAQOgAwIBAgIIAQIDBAUGBwgwDQYJKoZIhvcNAQELBQAwEjEQMA4GA1UEAxMHVGVzdCBD
QTAgFw0yNjEyMTQyMDAzNTFaGA8yMDc1MDEwMTAwMDAwMFowFDESMBAGA1UEAxMJbG9jYWxob3N0
MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEoY2rBIP9K29+a/lb9gFYT0loHEAWQu40tCN3oNF9
NcrKJXkuL+KSdGLV7FMB6RL2C78KOAX8vrbR8IpixEhuV6M8MDowDAYDVR0TAQH/BAIwADAOBgNV
HQ8BAf8EBAMCB4AwGgYDVR0RBBMwEYIJbG9jYWxob3N0hwR/AAABMA0GCSqGSIb3DQEBCwUAA4IB
AQC61qPoL5cnciYx6uGIcdJ+CpU6StaOrSSeRcGU+Ax4GnAOv8rAU/a+LW80q1v/XSZquYwq6Yzu
uRVFNO69FK5IIMSeLSe9GKoZIYNpwgKh2vkcoPlXQ4Hy9MOngn642cOF+lVfy0TqHO5QUqkBgv+r
+lp2zewQ6fyC7pMQWqUzw9diiyiCw9vmMA/iyWQ8l6vhqda+qtWw0g3BpBOJqyp7Fcdh+o/GzHhP
9TkMQ1LuL76Zj2K4v2qd1z8v/st2/wtX54b5m4fDz5DFA01jJptkgCcmjPr+Y1vCTivwWyXLT8hw
ktw7ZlFb8So2zlWVqCBds1C5a+WSxe5PIZiysnxR
-----END CERTIFICATE-----
";
        const LEAF_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGiAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBHkwdwIBAQQgHKWEvVd+GEoAtJzWQNusbd9mCyql
GwP95Li+TUS4XfqgCgYIKoZIzj0DAQehRANCAAShjasEg/0rb35r+Vv2AVhPSWgcQBZC7jS0I3eg
0X01ysoleS4v4pJ0YtXsUwHpEvYLvwo4Bfy+ttHwimLESG5XoA0wCwYDVR0PMQQDAgCA
-----END PRIVATE KEY-----
";
        std::fs::write(&cert_path, LEAF_CERT_PEM).expect("write cert");
        std::fs::write(&key_path, LEAF_KEY_PEM).expect("write key");

        let router = Router::new().route("/", axum::routing::get(|| async { "ok" }));
        let (_tx, rx) = watch::channel(crate::state::ShutdownAction::None);
        let mgr = TlsServerManager::default();
        let port = mgr
            .start_for_tests(router, rx, 0, &cert_path, &key_path)
            .await
            .expect("start_for_tests");
        let url = format!("https://127.0.0.1:{port}/");

        let default_err = default_client
            .get(&url)
            .send()
            .await
            .expect_err("default client must reject untrusted self-signed CA cert");
        assert!(
            default_err.is_connect() || default_err.is_request(),
            "unexpected error kind from default client: {default_err:?}"
        );

        let root_cert = reqwest::Certificate::from_pem(CA_CERT_PEM.as_bytes()).expect("parse cert");
        let custom_client = reqwest::Client::builder()
            .add_root_certificate(root_cert)
            .build()
            .expect("custom root reqwest client should build via Verifier::new_with_extra_roots");
        let resp = custom_client
            .get(&url)
            .send()
            .await
            .expect("custom root client should trust self-signed cert");
        assert!(resp.status().is_success());
        assert_eq!(resp.text().await.expect("body"), "ok");

        mgr.shutdown().await;
    }
}
