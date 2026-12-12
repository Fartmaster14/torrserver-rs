use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex, Once,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use tokio_util::sync::CancellationToken;
use torrserver_rs::{
    server::{BoundEmbeddedServer, UpnpMonitorLayer, default_env_filter},
    state::{AppConfig, SERVER_VERSION, register_log_reload_handle},
};
use tracing::error;
use tracing_subscriber::{Layer, prelude::*, reload};

uniffi::setup_scaffolding!();

#[derive(uniffi::Record)]
pub struct FfiServerConfig {
    pub bind_addr: String,         // e.g. "0.0.0.0:8090"
    pub data_dir: String,          // Android context.filesDir.absolutePath
    pub read_only: bool,           // --rdb equivalent
    pub http_auth: bool,           // --httpauth equivalent (accs.db in data_dir)
    pub search_without_auth: bool, // --searchwa equivalent
    pub worker_threads: u8,        // Tokio worker threads (clamped 2..=4 for low-RAM TV boxes)
}

#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum FfiServerError {
    #[error("Server is already running")]
    AlreadyRunning,
    #[error("Failed to bind address: {msg}")]
    BindFailed { msg: String },
    #[error("Server initialization failed: {msg}")]
    InitFailed { msg: String },
}

#[uniffi::export(callback_interface)]
pub trait ServerLifecycleCallback: Send + Sync {
    /// Called from Rust when the server stops on its own (e.g. HTTP GET /shutdown).
    fn on_stopped(&self, reason: String);
}

struct RunningServerHandle {
    cancel: CancellationToken,
    done: Arc<(Mutex<bool>, Condvar)>,
    thread: Option<std::thread::JoinHandle<()>>,
}

static INIT_ONCE: Once = Once::new();
static START_STOP_LOCK: Mutex<()> = Mutex::new(());
static SERVER_RUNNING: AtomicBool = AtomicBool::new(false);
static SERVER_HANDLE: Mutex<Option<RunningServerHandle>> = Mutex::new(None);

fn init_logging_and_panic_hook() {
    INIT_ONCE.call_once(|| {
        torrserver_rs::init_crypto_provider();

        let (filter_layer, reload_handle) = reload::Layer::new(default_env_filter());
        register_log_reload_handle(reload_handle);

        #[cfg(target_os = "android")]
        {
            if let Ok(android_layer) = tracing_android::layer("TorrServerRust") {
                let _ = tracing_subscriber::registry()
                    .with(android_layer.with_filter(filter_layer))
                    .with(UpnpMonitorLayer)
                    .try_init();
            } else {
                let _ = tracing_subscriber::registry()
                    .with(tracing_subscriber::fmt::layer().with_filter(filter_layer))
                    .with(UpnpMonitorLayer)
                    .try_init();
            }
        }

        #[cfg(not(target_os = "android"))]
        {
            let _ = tracing_subscriber::registry()
                .with(tracing_subscriber::fmt::layer().with_filter(filter_layer))
                .with(UpnpMonitorLayer)
                .try_init();
        }

        std::panic::set_hook(Box::new(|panic_info| {
            let bt = std::backtrace::Backtrace::force_capture();
            error!(
                panic = %panic_info,
                backtrace = %bt,
                "unhandled panic inside torrserver_core"
            );
        }));
    });
}

fn lock_unpoisoned<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Starts the embedded HTTP & BitTorrent server inside `:server` (`Ok(())` idempotent if already running).
#[uniffi::export]
pub fn start_server(
    cfg: FfiServerConfig,
    callback: Box<dyn ServerLifecycleCallback>,
) -> Result<(), FfiServerError> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        start_server_inner(cfg, callback)
    })) {
        Ok(res) => res,
        Err(_) => Err(FfiServerError::InitFailed {
            msg: "panic during start_server".to_owned(),
        }),
    }
}

fn start_server_inner(
    cfg: FfiServerConfig,
    callback: Box<dyn ServerLifecycleCallback>,
) -> Result<(), FfiServerError> {
    init_logging_and_panic_hook();

    let _op_guard = lock_unpoisoned(&START_STOP_LOCK);
    if SERVER_RUNNING.load(Ordering::Acquire) {
        return Ok(());
    }

    let raw_data_dir = cfg.data_dir.trim();
    if raw_data_dir.is_empty() {
        return Err(FfiServerError::InitFailed {
            msg: "data_dir must not be empty".to_owned(),
        });
    }
    let data_dir = PathBuf::from(raw_data_dir);
    if let Err(err) = std::fs::create_dir_all(&data_dir) {
        return Err(FfiServerError::InitFailed {
            msg: format!("failed to prepare data_dir {}: {err}", data_dir.display()),
        });
    }

    let bind_addr: SocketAddr =
        cfg.bind_addr
            .trim()
            .parse()
            .map_err(|err| FfiServerError::BindFailed {
                msg: format!("invalid bind_addr {:?}: {err}", cfg.bind_addr),
            })?;

    let worker_threads = (cfg.worker_threads as usize).clamp(2, 4);
    let app_config = AppConfig {
        port: bind_addr.port(),
        ips: vec![bind_addr.ip().to_string()],
        data_dir,
        http_auth: cfg.http_auth,
        read_only: cfg.read_only,
        search_without_auth: cfg.search_without_auth,
        max_size: 0,
        web_dir: None,
        torrent_addr: None,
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

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .thread_name("torrserver-rt")
        .enable_all()
        .build()
        .map_err(|err| FfiServerError::InitFailed {
            msg: format!("failed to build Tokio runtime: {err}"),
        })?;

    let cancel = CancellationToken::new();
    let thread_cancel = cancel.clone();
    let done = Arc::new((Mutex::new(false), Condvar::new()));
    let thread_done = Arc::clone(&done);
    let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), FfiServerError>>(1);

    let join_handle = std::thread::Builder::new()
        .name("torrserver-main".to_owned())
        .spawn(move || {
            let bound = match runtime.block_on(BoundEmbeddedServer::bind(app_config, bind_addr)) {
                Ok(server) => server,
                Err(err) => {
                    let msg = format!("{err:#}");
                    let mapped = if msg.to_ascii_lowercase().contains("bind")
                        || msg.to_ascii_lowercase().contains("address")
                    {
                        FfiServerError::BindFailed { msg }
                    } else {
                        FfiServerError::InitFailed { msg }
                    };
                    let _ = ready_tx.send(Err(mapped));
                    runtime.shutdown_timeout(Duration::from_secs(1));
                    let (lk, cv) = &*thread_done;
                    *lock_unpoisoned(lk) = true;
                    cv.notify_all();
                    return;
                }
            };

            SERVER_RUNNING.store(true, Ordering::Release);
            let _ = ready_tx.send(Ok(()));

            let outcome = runtime.block_on(bound.serve_until_shutdown(thread_cancel.clone()));
            SERVER_RUNNING.store(false, Ordering::Release);
            runtime.shutdown_timeout(Duration::from_secs(1));

            let (lk, cv) = &*thread_done;
            *lock_unpoisoned(lk) = true;
            cv.notify_all();

            if !outcome.stopped_externally {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    callback.on_stopped(outcome.reason);
                }));
            }
        })
        .map_err(|err| FfiServerError::InitFailed {
            msg: format!("failed to spawn server supervisor thread: {err}"),
        })?;

    match ready_rx.recv() {
        Ok(Ok(())) => {
            *lock_unpoisoned(&SERVER_HANDLE) = Some(RunningServerHandle {
                cancel,
                done,
                thread: Some(join_handle),
            });
            Ok(())
        }
        Ok(Err(err)) => {
            let _ = join_handle.join();
            Err(err)
        }
        Err(_) => {
            let _ = join_handle.join();
            Err(FfiServerError::InitFailed {
                msg: "server thread exited before binding socket".to_owned(),
            })
        }
    }
}

/// Gracefully stops the embedded server with a bounded drain/shutdown timeout.
#[uniffi::export]
pub fn stop_server() {
    let _ = std::panic::catch_unwind(|| {
        init_logging_and_panic_hook();
        let _op_guard = lock_unpoisoned(&START_STOP_LOCK);
        let handle = lock_unpoisoned(&SERVER_HANDLE).take();
        let Some(mut running) = handle else {
            SERVER_RUNNING.store(false, Ordering::Release);
            return;
        };

        running.cancel.cancel();

        let (lk, cv) = &*running.done;
        let deadline = Instant::now() + Duration::from_secs(4);
        let mut guard = lock_unpoisoned(lk);
        while !*guard {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let (next_guard, wait_res) = cv.wait_timeout(guard, remaining).unwrap_or_else(|e| e.into_inner());
            guard = next_guard;
            if wait_res.timed_out() {
                break;
            }
        }
        let finished = *guard;
        drop(guard);

        if finished
            && let Some(th) = running.thread.take()
            && th.thread().id() != std::thread::current().id()
        {
            let _ = th.join();
        }
        SERVER_RUNNING.store(false, Ordering::Release);
    });
}

#[uniffi::export]
pub fn is_server_running() -> bool {
    std::panic::catch_unwind(|| SERVER_RUNNING.load(Ordering::Acquire)).unwrap_or(false)
}

#[uniffi::export]
pub fn get_server_version() -> String {
    std::panic::catch_unwind(|| SERVER_VERSION.to_owned())
        .unwrap_or_else(|_| env!("CARGO_PKG_VERSION").to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    struct TestCallback {
        tx: mpsc::Sender<String>,
    }

    impl ServerLifecycleCallback for TestCallback {
        fn on_stopped(&self, reason: String) {
            let _ = self.tx.send(reason);
        }
    }

    #[test]
    fn ffi_server_starts_binds_handles_idempotency_and_stops_via_http_shutdown() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("ephemeral port");
        let port = probe.local_addr().expect("addr").port();
        drop(probe);

        let bind_addr = format!("127.0.0.1:{port}");
        let (stop_tx, stop_rx) = mpsc::channel::<String>();

        let cfg = FfiServerConfig {
            bind_addr: bind_addr.clone(),
            data_dir: dir.path().to_string_lossy().into_owned(),
            read_only: false,
            http_auth: false,
            search_without_auth: false,
            worker_threads: 1, // clamped to 2
        };

        start_server(
            cfg,
            Box::new(TestCallback {
                tx: stop_tx.clone(),
            }),
        )
        .expect("start_server");
        assert!(is_server_running());
        assert_eq!(get_server_version(), SERVER_VERSION);

        // Idempotent second call succeeds without re-binding.
        start_server(
            FfiServerConfig {
                bind_addr: bind_addr.clone(),
                data_dir: dir.path().to_string_lossy().into_owned(),
                read_only: false,
                http_auth: false,
                search_without_auth: false,
                worker_threads: 4,
            },
            Box::new(TestCallback { tx: stop_tx }),
        )
        .expect("idempotent start_server");

        // Trigger HTTP GET /shutdown/android_test -> triggers ServerLifecycleCallback::on_stopped
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(&bind_addr).expect("connect");
        stream
            .write_all(b"GET /shutdown/android_test HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
            .expect("write HTTP GET");
        let mut resp = String::new();
        let _ = stream.read_to_string(&mut resp);
        assert!(resp.starts_with("HTTP/1.1 200"), "unexpected resp: {resp}");

        let reason = stop_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("on_stopped callback");
        assert_eq!(reason, "android_test");

        stop_server();
        assert!(!is_server_running());
    }
}
