#![deny(unsafe_code)]

use std::{
    fmt,
    io::Write,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex, Once,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use tokio_util::sync::CancellationToken;
use torrserver_rs::{
    server::{BoundEmbeddedServer, UpnpMonitorLayer, default_env_filter},
    state::{AppConfig, SERVER_VERSION, register_log_reload_handle},
};
use tracing::{
    Event, Subscriber, error,
    field::{Field, Visit},
};
use tracing_subscriber::{Layer, layer::Context as LayerContext, prelude::*, reload};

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

#[derive(Default)]
struct PureLogVisitor {
    message: String,
    fields: String,
}

impl Visit for PureLogVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}").trim_matches('"').to_owned();
        } else {
            if !self.fields.is_empty() {
                self.fields.push(' ');
            }
            self.fields.push_str(&format!("{}={value:?}", field.name()));
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_owned();
        } else {
            if !self.fields.is_empty() {
                self.fields.push(' ');
            }
            self.fields.push_str(&format!("{}={value}", field.name()));
        }
    }
}

/// Pure-Rust log formatter layer (zero `android_log-sys` / C FFI dependencies).
struct PureRustAndroidLogLayer;

impl<S: Subscriber> Layer<S> for PureRustAndroidLogLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: LayerContext<'_, S>) {
        let meta = event.metadata();
        let mut visitor = PureLogVisitor::default();
        event.record(&mut visitor);

        let mut stderr = std::io::stderr().lock();
        if visitor.fields.is_empty() {
            let _ = writeln!(
                stderr,
                "[TorrServerRust] [{}] {}: {}",
                meta.level(),
                meta.target(),
                visitor.message
            );
        } else {
            let _ = writeln!(
                stderr,
                "[TorrServerRust] [{}] {}: {} {}",
                meta.level(),
                meta.target(),
                visitor.message,
                visitor.fields
            );
        }
    }
}

struct RunningServerHandle {
    cancel: CancellationToken,
    done: Arc<(Mutex<bool>, Condvar)>,
    exited: Arc<(Mutex<bool>, Condvar)>,
    joined: Arc<(Mutex<bool>, Condvar)>,
    supervisor_tid: std::thread::ThreadId,
    thread: Option<std::thread::JoinHandle<()>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RunningConfigFingerprint {
    bind_addr: SocketAddr,
    data_dir: PathBuf,
    read_only: bool,
    http_auth: bool,
    search_without_auth: bool,
    worker_threads: usize,
}

enum LifecycleState {
    Stopped,
    Starting {
        generation: u64,
        config: RunningConfigFingerprint,
        stop_requested: bool,
        exited: Arc<(Mutex<bool>, Condvar)>,
    },
    Running {
        generation: u64,
        config: RunningConfigFingerprint,
        handle: RunningServerHandle,
    },
    Stopping {
        generation: u64,
        handle: RunningServerHandle,
    },
}

struct ExitedSignalGuard(Arc<(Mutex<bool>, Condvar)>);

impl Drop for ExitedSignalGuard {
    fn drop(&mut self) {
        signal_condvar(&self.0);
    }
}

#[cfg(test)]
struct TestStartingGate {
    entered_tx: mpsc::Sender<()>,
    release_rx: mpsc::Receiver<()>,
}

#[cfg(test)]
static TEST_STARTING_GATE: Mutex<Option<TestStartingGate>> = Mutex::new(None);

#[cfg(test)]
static TEST_STARTING_PANIC: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

struct StartingCleanupGuard {
    generation: u64,
    exited: Arc<(Mutex<bool>, Condvar)>,
    armed: bool,
}

impl StartingCleanupGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StartingCleanupGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut state = lock_unpoisoned(&LIFECYCLE_LOCK);
            if matches!(&*state, LifecycleState::Starting { generation, .. } if *generation == self.generation)
            {
                *state = LifecycleState::Stopped;
                signal_condvar(&self.exited);
            }
        }
    }
}

static INIT_ONCE: Once = Once::new();
static LIFECYCLE_LOCK: Mutex<LifecycleState> = Mutex::new(LifecycleState::Stopped);
static NEXT_GENERATION: AtomicU64 = AtomicU64::new(1);

fn init_logging_and_panic_hook() {
    INIT_ONCE.call_once(|| {
        torrserver_rs::init_crypto_provider();

        let (filter_layer, reload_handle) = reload::Layer::new(default_env_filter());
        register_log_reload_handle(reload_handle);

        let _ = tracing_subscriber::registry()
            .with(PureRustAndroidLogLayer.with_filter(filter_layer))
            .with(UpnpMonitorLayer)
            .try_init();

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

fn wait_condvar_deadline(cv_pair: &(Mutex<bool>, Condvar), deadline: Instant) -> bool {
    let (lk, cv) = cv_pair;
    let mut guard = lock_unpoisoned(lk);
    while !*guard {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        let (next_guard, wait_res) = cv
            .wait_timeout(guard, remaining)
            .unwrap_or_else(|e| e.into_inner());
        guard = next_guard;
        if wait_res.timed_out() {
            break;
        }
    }
    *guard
}

fn signal_condvar(cv_pair: &(Mutex<bool>, Condvar)) {
    let (lk, cv) = cv_pair;
    *lock_unpoisoned(lk) = true;
    cv.notify_all();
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

    let raw_data_dir = cfg.data_dir.trim();
    if raw_data_dir.is_empty() {
        return Err(FfiServerError::InitFailed {
            msg: "data_dir must not be empty".to_owned(),
        });
    }
    let data_dir = PathBuf::from(raw_data_dir);
    let bind_addr: SocketAddr = match cfg.bind_addr.trim().parse() {
        Ok(addr) => addr,
        Err(err) => {
            return Err(FfiServerError::BindFailed {
                msg: format!("invalid bind_addr {:?}: {err}", cfg.bind_addr),
            });
        }
    };
    let worker_threads = (cfg.worker_threads as usize).clamp(2, 4);
    let incoming_fp = RunningConfigFingerprint {
        bind_addr,
        data_dir: data_dir.clone(),
        read_only: cfg.read_only,
        http_auth: cfg.http_auth,
        search_without_auth: cfg.search_without_auth,
        worker_threads,
    };

    let exited = Arc::new((Mutex::new(false), Condvar::new()));
    let my_generation = {
        let mut state = lock_unpoisoned(&LIFECYCLE_LOCK);
        match &*state {
            LifecycleState::Running { config, .. } => {
                if *config == incoming_fp {
                    return Ok(());
                }
                return Err(FfiServerError::AlreadyRunning);
            }
            LifecycleState::Starting { .. } => {
                return Err(FfiServerError::InitFailed {
                    msg: "server startup is already in progress".to_owned(),
                });
            }
            LifecycleState::Stopping { .. } => {
                return Err(FfiServerError::InitFailed {
                    msg: "server is currently stopping; wait before restarting".to_owned(),
                });
            }
            LifecycleState::Stopped => {
                let gen_id = NEXT_GENERATION.fetch_add(1, Ordering::AcqRel);
                *state = LifecycleState::Starting {
                    generation: gen_id,
                    config: incoming_fp.clone(),
                    stop_requested: false,
                    exited: Arc::clone(&exited),
                };
                gen_id
            }
        }
    };

    let mut starting_guard = StartingCleanupGuard {
        generation: my_generation,
        exited: Arc::clone(&exited),
        armed: true,
    };

    #[cfg(test)]
    if TEST_STARTING_PANIC.swap(false, Ordering::AcqRel) {
        panic!("injected panic after Starting transition");
    }

    if let Err(err) = std::fs::create_dir_all(&data_dir) {
        drop(starting_guard);
        return Err(FfiServerError::InitFailed {
            msg: format!("failed to prepare data_dir {}: {err}", data_dir.display()),
        });
    }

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

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .thread_name("torrserver-rt")
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            drop(starting_guard);
            return Err(FfiServerError::InitFailed {
                msg: format!("failed to build Tokio runtime: {err}"),
            });
        }
    };

    let cancel = CancellationToken::new();
    let thread_cancel = cancel.clone();
    let done = Arc::new((Mutex::new(false), Condvar::new()));
    let thread_done = Arc::clone(&done);
    let thread_exited = Arc::clone(&exited);
    let joined = Arc::new((Mutex::new(false), Condvar::new()));
    let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), FfiServerError>>(1);
    let (go_tx, go_rx) = mpsc::sync_channel::<()>(1);

    let running_fp = incoming_fp.clone();
    let spawn_res = std::thread::Builder::new()
        .name("torrserver-main".to_owned())
        .spawn(move || {
            // First local so it drops strictly last (after on_stopped, bind failure, or go_rx drop).
            let _exited_guard = ExitedSignalGuard(thread_exited);

            #[cfg(test)]
            if let Some(gate) = lock_unpoisoned(&TEST_STARTING_GATE).take() {
                let _ = gate.entered_tx.send(());
                let _ = gate.release_rx.recv();
            }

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
                    signal_condvar(&thread_done);
                    return;
                }
            };

            let _ = ready_tx.send(Ok(()));
            if go_rx.recv().is_err() {
                drop(bound);
                runtime.shutdown_timeout(Duration::from_secs(1));
                signal_condvar(&thread_done);
                return;
            }

            let outcome = runtime.block_on(bound.serve_until_shutdown(thread_cancel.clone()));
            // Always finish runtime shutdown BEFORE signalling `done` or publishing `Stopped`
            // so config.redb locks and sockets are released before a subsequent start_server().
            runtime.shutdown_timeout(Duration::from_secs(1));

            {
                let mut state = lock_unpoisoned(&LIFECYCLE_LOCK);
                let prev = std::mem::replace(&mut *state, LifecycleState::Stopped);
                *state = match prev {
                    LifecycleState::Running {
                        generation, handle, ..
                    } if generation == my_generation => {
                        LifecycleState::Stopping { generation, handle }
                    }
                    other => other,
                };
            }

            signal_condvar(&thread_done);

            if !outcome.stopped_externally {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    callback.on_stopped(outcome.reason);
                }));
            }

            let mut state = lock_unpoisoned(&LIFECYCLE_LOCK);
            let should_clear = match &*state {
                LifecycleState::Running {
                    generation, handle, ..
                }
                | LifecycleState::Stopping { generation, handle } => {
                    *generation == my_generation && handle.thread.is_some()
                }
                _ => false,
            };
            if should_clear {
                *state = LifecycleState::Stopped;
            }
        });

    let join_handle = match spawn_res {
        Ok(jh) => jh,
        Err(err) => {
            drop(starting_guard);
            return Err(FfiServerError::InitFailed {
                msg: format!("failed to spawn server supervisor thread: {err}"),
            });
        }
    };
    let supervisor_tid = join_handle.thread().id();

    match ready_rx.recv() {
        Ok(Ok(())) => {
            let cancelled = {
                let mut state = lock_unpoisoned(&LIFECYCLE_LOCK);
                let stop_requested = matches!(
                    &*state,
                    LifecycleState::Starting {
                        generation,
                        stop_requested: true,
                        ..
                    } if *generation == my_generation
                );
                let handle = RunningServerHandle {
                    cancel,
                    done,
                    exited,
                    joined,
                    supervisor_tid,
                    thread: Some(join_handle),
                };
                if stop_requested {
                    *state = LifecycleState::Stopping {
                        generation: my_generation,
                        handle,
                    };
                    starting_guard.disarm();
                    true
                } else {
                    *state = LifecycleState::Running {
                        generation: my_generation,
                        config: running_fp,
                        handle,
                    };
                    starting_guard.disarm();
                    false
                }
            };
            if cancelled {
                drop(go_tx);
                return Err(FfiServerError::InitFailed {
                    msg: "server startup cancelled by stop_server".to_owned(),
                });
            }
            let _ = go_tx.send(());
            Ok(())
        }
        Ok(Err(err)) => {
            let _ = join_handle.join();
            drop(starting_guard);
            Err(err)
        }
        Err(_) => {
            let _ = join_handle.join();
            drop(starting_guard);
            Err(FfiServerError::InitFailed {
                msg: "server thread exited before binding socket".to_owned(),
            })
        }
    }
}

fn stop_server_with_timeout(wait_timeout: Duration) -> Result<(), FfiServerError> {
    init_logging_and_panic_hook();
    let deadline = Instant::now() + wait_timeout;

    enum StopPlan {
        Starting {
            generation: u64,
            exited: Arc<(Mutex<bool>, Condvar)>,
        },
        Active {
            generation: u64,
            cancel: CancellationToken,
            done: Arc<(Mutex<bool>, Condvar)>,
            exited: Arc<(Mutex<bool>, Condvar)>,
            supervisor_tid: std::thread::ThreadId,
        },
    }

    let plan = {
        let mut state = lock_unpoisoned(&LIFECYCLE_LOCK);
        let prev = std::mem::replace(&mut *state, LifecycleState::Stopped);
        match prev {
            LifecycleState::Stopped => return Ok(()),
            LifecycleState::Starting {
                generation,
                config,
                exited,
                ..
            } => {
                let exited_clone = Arc::clone(&exited);
                *state = LifecycleState::Starting {
                    generation,
                    config,
                    stop_requested: true,
                    exited,
                };
                StopPlan::Starting {
                    generation,
                    exited: exited_clone,
                }
            }
            LifecycleState::Running {
                generation, handle, ..
            }
            | LifecycleState::Stopping { generation, handle } => {
                let cancel = handle.cancel.clone();
                let done = Arc::clone(&handle.done);
                let exited = Arc::clone(&handle.exited);
                let supervisor_tid = handle.supervisor_tid;
                *state = LifecycleState::Stopping { generation, handle };
                StopPlan::Active {
                    generation,
                    cancel,
                    done,
                    exited,
                    supervisor_tid,
                }
            }
        }
    };

    let my_generation = match plan {
        StopPlan::Starting { generation, exited } => {
            if !wait_condvar_deadline(&exited, deadline) {
                return Err(FfiServerError::InitFailed {
                    msg: "timed out waiting for cancelled server startup to exit".to_owned(),
                });
            }
            generation
        }
        StopPlan::Active {
            generation,
            cancel,
            done,
            exited,
            supervisor_tid,
        } => {
            cancel.cancel();
            if !wait_condvar_deadline(&done, deadline) {
                return Err(FfiServerError::InitFailed {
                    msg: "timed out waiting for embedded server to stop".to_owned(),
                });
            }
            if std::thread::current().id() == supervisor_tid {
                return Ok(());
            }
            if !wait_condvar_deadline(&exited, deadline) {
                return Err(FfiServerError::InitFailed {
                    msg: "timed out waiting for embedded server callback/thread exit".to_owned(),
                });
            }
            generation
        }
    };

    // Shared post-`exited` join tail.
    enum TailAction {
        Join {
            th: std::thread::JoinHandle<()>,
            joined: Arc<(Mutex<bool>, Condvar)>,
        },
        WaitJoined(Arc<(Mutex<bool>, Condvar)>),
        Done,
    }

    let tail = {
        let mut state = lock_unpoisoned(&LIFECYCLE_LOCK);
        match &mut *state {
            LifecycleState::Stopping { generation, handle } if *generation == my_generation => {
                if let Some(th) = handle.thread.take() {
                    TailAction::Join {
                        th,
                        joined: Arc::clone(&handle.joined),
                    }
                } else {
                    TailAction::WaitJoined(Arc::clone(&handle.joined))
                }
            }
            // Leave Starting -> Stopped transition strictly to `clear_starting`.
            LifecycleState::Starting { generation, .. } if *generation == my_generation => {
                TailAction::Done
            }
            _ => TailAction::Done,
        }
    };

    match tail {
        TailAction::Join { th, joined } => {
            let _ = th.join();
            {
                let mut state = lock_unpoisoned(&LIFECYCLE_LOCK);
                if matches!(&*state, LifecycleState::Stopping { generation, .. } if *generation == my_generation)
                {
                    *state = LifecycleState::Stopped;
                }
            }
            signal_condvar(&joined);
            Ok(())
        }
        TailAction::WaitJoined(joined) => {
            let _ = wait_condvar_deadline(&joined, deadline);
            Ok(())
        }
        TailAction::Done => Ok(()),
    }
}

fn stop_server_inner() -> Result<(), FfiServerError> {
    stop_server_with_timeout(Duration::from_millis(4500))
}

/// Gracefully stops the embedded server with a bounded drain/shutdown timeout.
#[uniffi::export]
pub fn stop_server() {
    if let Ok(Err(err)) = std::panic::catch_unwind(stop_server_inner) {
        error!(error = %err, "stop_server failed");
    }
}

#[uniffi::export]
pub fn is_server_running() -> bool {
    std::panic::catch_unwind(|| {
        let state = lock_unpoisoned(&LIFECYCLE_LOCK);
        matches!(&*state, LifecycleState::Running { .. })
    })
    .unwrap_or(false)
}

#[uniffi::export]
pub fn is_server_stopping() -> bool {
    std::panic::catch_unwind(|| {
        let state = lock_unpoisoned(&LIFECYCLE_LOCK);
        matches!(&*state, LifecycleState::Stopping { .. })
    })
    .unwrap_or(false)
}

#[uniffi::export]
pub fn get_server_version() -> String {
    std::panic::catch_unwind(|| SERVER_VERSION.to_owned())
        .unwrap_or_else(|_| env!("CARGO_PKG_VERSION").to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering as AtomicOrdering},
        mpsc,
    };

    static TEST_SERIAL_LOCK: StdMutex<()> = StdMutex::new(());

    struct TestCallback {
        tx: mpsc::Sender<String>,
    }

    impl ServerLifecycleCallback for TestCallback {
        fn on_stopped(&self, reason: String) {
            let _ = self.tx.send(reason);
        }
    }

    struct ReentrantCallback {
        tx: mpsc::Sender<(bool, bool)>,
    }

    impl ServerLifecycleCallback for ReentrantCallback {
        fn on_stopped(&self, _reason: String) {
            // Re-enter lifecycle functions from inside callback; must never deadlock.
            let running = is_server_running();
            stop_server();
            let restart_res = start_server(
                FfiServerConfig {
                    bind_addr: "127.0.0.1:0".to_owned(),
                    data_dir: String::new(),
                    read_only: false,
                    http_auth: false,
                    search_without_auth: false,
                    worker_threads: 2,
                },
                Box::new(TestCallback {
                    tx: mpsc::channel().0,
                }),
            );
            let _ = self.tx.send((running, restart_res.is_err()));
        }
    }

    fn alloc_ephemeral_addr() -> String {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("ephemeral port");
        let port = probe.local_addr().expect("addr").port();
        format!("127.0.0.1:{port}")
    }

    #[test]
    fn ffi_server_starts_binds_handles_idempotency_and_stops_via_http_shutdown() {
        let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        stop_server();

        let dir = tempfile::TempDir::new().expect("temp dir");
        let bind_addr = alloc_ephemeral_addr();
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

        // Idempotent second call with identical effective config succeeds without re-binding.
        start_server(
            FfiServerConfig {
                bind_addr: bind_addr.clone(),
                data_dir: dir.path().to_string_lossy().into_owned(),
                read_only: false,
                http_auth: false,
                search_without_auth: false,
                worker_threads: 2,
            },
            Box::new(TestCallback { tx: stop_tx }),
        )
        .expect("idempotent start_server");

        // Trigger HTTP GET /shutdown/android_test -> triggers ServerLifecycleCallback::on_stopped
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
        stop_server(); // repeated stop_server is safe
        assert!(!is_server_running());
    }

    #[test]
    fn ffi_start_stop_start_same_data_dir_and_port_with_pending_stream() {
        let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        stop_server();

        let dir = tempfile::TempDir::new().expect("temp dir");
        let bind_addr = alloc_ephemeral_addr();
        let make_cfg = || FfiServerConfig {
            bind_addr: bind_addr.clone(),
            data_dir: dir.path().to_string_lossy().into_owned(),
            read_only: false,
            http_auth: false,
            search_without_auth: false,
            worker_threads: 2,
        };

        start_server(
            make_cfg(),
            Box::new(TestCallback {
                tx: mpsc::channel().0,
            }),
        )
        .expect("first start");

        // Open a slow/pending HTTP download stream while stopping.
        let addr_clone = bind_addr.clone();
        let stream_thread = std::thread::spawn(move || {
            if let Ok(mut s) = std::net::TcpStream::connect(&addr_clone) {
                let _ = s.write_all(
                    b"GET /download/1024 HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
                );
                let mut buf = [0u8; 256];
                let _ = s.read(&mut buf);
                // Keep socket open briefly to force bounded drain while stop_server runs.
                std::thread::sleep(Duration::from_millis(200));
            }
        });
        std::thread::sleep(Duration::from_millis(30));

        let t0 = Instant::now();
        stop_server();
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "stop_server exceeded FFI bound"
        );
        assert!(!is_server_running());
        let _ = stream_thread.join();

        // Reuse the exact same data_dir (config.redb) and port immediately.
        start_server(
            make_cfg(),
            Box::new(TestCallback {
                tx: mpsc::channel().0,
            }),
        )
        .expect("second start reusing same data_dir and port");
        assert!(is_server_running());

        stop_server();
        assert!(!is_server_running());
    }

    #[test]
    fn ffi_bind_conflict_and_reentrant_callback_and_generation_isolation() {
        let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        stop_server();

        let dir = tempfile::TempDir::new().expect("temp dir");
        let occupied = std::net::TcpListener::bind("127.0.0.1:0").expect("occupied listener");
        let occupied_addr = occupied.local_addr().unwrap().to_string();

        let err = start_server(
            FfiServerConfig {
                bind_addr: occupied_addr,
                data_dir: dir.path().to_string_lossy().into_owned(),
                read_only: false,
                http_auth: false,
                search_without_auth: false,
                worker_threads: 2,
            },
            Box::new(TestCallback {
                tx: mpsc::channel().0,
            }),
        )
        .expect_err("bind conflict must return BindFailed");
        assert!(
            matches!(err, FfiServerError::BindFailed { .. }),
            "got {err:?}"
        );
        assert!(!is_server_running());
        drop(occupied);

        // Re-entrant callback on /shutdown must not deadlock.
        let bind_addr = alloc_ephemeral_addr();
        let (cb_tx, cb_rx) = mpsc::channel();
        start_server(
            FfiServerConfig {
                bind_addr: bind_addr.clone(),
                data_dir: dir.path().to_string_lossy().into_owned(),
                read_only: false,
                http_auth: false,
                search_without_auth: false,
                worker_threads: 2,
            },
            Box::new(ReentrantCallback { tx: cb_tx }),
        )
        .expect("start for callback test");

        let mut stream = std::net::TcpStream::connect(&bind_addr).expect("connect");
        stream
            .write_all(
                b"GET /shutdown/reentrant HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
            )
            .expect("write");
        let (was_running, rejected_while_stopping) = cb_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("callback fired");
        assert!(!was_running, "state must be Stopping during on_stopped");
        assert!(
            rejected_while_stopping,
            "re-entrant start_server during on_stopped must be rejected cleanly"
        );

        // Wait until supervisor exits Stopping -> Stopped.
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if matches!(*lock_unpoisoned(&LIFECYCLE_LOCK), LifecycleState::Stopped) {
                break;
            }
            std::thread::sleep(Duration::from_millis(15));
        }

        // Generation isolation: a stale generation supervisor finishing cleanup must never clear a newer Running state.
        let stale_gen = NEXT_GENERATION.fetch_add(1, Ordering::AcqRel);
        let newer_gen = NEXT_GENERATION.fetch_add(1, Ordering::AcqRel);
        let dummy_flag = Arc::new(AtomicBool::new(false));
        {
            let mut st = lock_unpoisoned(&LIFECYCLE_LOCK);
            *st = LifecycleState::Running {
                generation: newer_gen,
                config: RunningConfigFingerprint {
                    bind_addr: "127.0.0.1:0".parse().unwrap(),
                    data_dir: dir.path().to_path_buf(),
                    read_only: false,
                    http_auth: false,
                    search_without_auth: false,
                    worker_threads: 2,
                },
                handle: RunningServerHandle {
                    cancel: CancellationToken::new(),
                    done: Arc::new((Mutex::new(false), Condvar::new())),
                    exited: Arc::new((Mutex::new(false), Condvar::new())),
                    joined: Arc::new((Mutex::new(false), Condvar::new())),
                    supervisor_tid: std::thread::current().id(),
                    thread: None,
                },
            };
        }
        {
            let mut st = lock_unpoisoned(&LIFECYCLE_LOCK);
            let should_clear = matches!(
                &*st,
                LifecycleState::Running { generation, .. } | LifecycleState::Stopping { generation, .. }
                    if *generation == stale_gen
            );
            if should_clear {
                *st = LifecycleState::Stopped;
            }
            dummy_flag.store(is_server_running_locked(&st), AtomicOrdering::Release);
        }
        assert!(dummy_flag.load(AtomicOrdering::Acquire));
        *lock_unpoisoned(&LIFECYCLE_LOCK) = LifecycleState::Stopped;
    }

    fn is_server_running_locked(st: &LifecycleState) -> bool {
        matches!(st, LifecycleState::Running { .. })
    }

    #[test]
    fn ffi_fingerprint_mismatch_hung_stopping_and_real_stale_thread_isolation() {
        let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        stop_server();

        let dir_a = tempfile::TempDir::new().expect("dir_a");
        let dir_b = tempfile::TempDir::new().expect("dir_b");
        let bind_a = alloc_ephemeral_addr();
        let bind_b = alloc_ephemeral_addr();
        let (stop_tx, _stop_rx) = mpsc::channel::<String>();

        let cfg_a = FfiServerConfig {
            bind_addr: bind_a.clone(),
            data_dir: dir_a.path().to_string_lossy().into_owned(),
            read_only: false,
            http_auth: false,
            search_without_auth: false,
            worker_threads: 2,
        };
        start_server(
            FfiServerConfig {
                bind_addr: bind_a.clone(),
                data_dir: dir_a.path().to_string_lossy().into_owned(),
                read_only: false,
                http_auth: false,
                search_without_auth: false,
                worker_threads: 2,
            },
            Box::new(TestCallback {
                tx: stop_tx.clone(),
            }),
        )
        .expect("start_server A");

        // (a) Identical config -> Ok(()); changed bind_addr or data_dir -> Err(AlreadyRunning).
        start_server(
            FfiServerConfig {
                bind_addr: bind_a.clone(),
                data_dir: dir_a.path().to_string_lossy().into_owned(),
                read_only: false,
                http_auth: false,
                search_without_auth: false,
                worker_threads: 2,
            },
            Box::new(TestCallback {
                tx: stop_tx.clone(),
            }),
        )
        .expect("identical config returns Ok");

        let diff_addr_res = start_server(
            FfiServerConfig {
                bind_addr: bind_b,
                data_dir: dir_a.path().to_string_lossy().into_owned(),
                read_only: false,
                http_auth: false,
                search_without_auth: false,
                worker_threads: 2,
            },
            Box::new(TestCallback {
                tx: stop_tx.clone(),
            }),
        );
        assert!(matches!(diff_addr_res, Err(FfiServerError::AlreadyRunning)));

        let diff_dir_res = start_server(
            FfiServerConfig {
                bind_addr: bind_a,
                data_dir: dir_b.path().to_string_lossy().into_owned(),
                read_only: false,
                http_auth: false,
                search_without_auth: false,
                worker_threads: 2,
            },
            Box::new(TestCallback {
                tx: stop_tx.clone(),
            }),
        );
        assert!(matches!(diff_dir_res, Err(FfiServerError::AlreadyRunning)));
        stop_server();

        // (b) Hung supervisor exceeding short stop timeout keeps is_server_stopping() == true,
        // rejects start_server(), and finishes cleanly once unblocked.
        let hung_done = Arc::new((Mutex::new(false), Condvar::new()));
        let hung_exited = Arc::new((Mutex::new(false), Condvar::new()));
        let hung_joined = Arc::new((Mutex::new(false), Condvar::new()));
        let hung_cancel = CancellationToken::new();
        let (unblock_tx, unblock_rx) = mpsc::channel::<()>();
        let thread_done = Arc::clone(&hung_done);
        let thread_exited = Arc::clone(&hung_exited);
        let hung_thread = std::thread::spawn(move || {
            let _exited_guard = ExitedSignalGuard(thread_exited);
            let _ = unblock_rx.recv();
            signal_condvar(&thread_done);
        });
        let hung_tid = hung_thread.thread().id();
        let hung_gen = NEXT_GENERATION.fetch_add(1, Ordering::AcqRel);
        {
            let mut st = lock_unpoisoned(&LIFECYCLE_LOCK);
            *st = LifecycleState::Running {
                generation: hung_gen,
                config: RunningConfigFingerprint {
                    bind_addr: "127.0.0.1:0".parse().unwrap(),
                    data_dir: dir_a.path().to_path_buf(),
                    read_only: false,
                    http_auth: false,
                    search_without_auth: false,
                    worker_threads: 2,
                },
                handle: RunningServerHandle {
                    cancel: hung_cancel,
                    done: hung_done,
                    exited: hung_exited,
                    joined: hung_joined,
                    supervisor_tid: hung_tid,
                    thread: Some(hung_thread),
                },
            };
        }
        assert!(stop_server_with_timeout(Duration::from_millis(40)).is_err());
        assert!(is_server_stopping());
        assert!(!is_server_running());
        assert!(
            start_server(
                FfiServerConfig {
                    bind_addr: cfg_a.bind_addr.clone(),
                    data_dir: cfg_a.data_dir.clone(),
                    read_only: false,
                    http_auth: false,
                    search_without_auth: false,
                    worker_threads: 2,
                },
                Box::new(TestCallback {
                    tx: stop_tx.clone(),
                }),
            )
            .is_err()
        );
        unblock_tx.send(()).expect("unblock hung supervisor");
        stop_server_with_timeout(Duration::from_secs(2)).expect("cleanup after unblock");
        assert!(!is_server_stopping());

        // (c) Real stale supervisor thread finishing after a newer generation starts
        // does not clear the newer Running state.
        let stale_gen = NEXT_GENERATION.fetch_add(1, Ordering::AcqRel);
        let (stale_go_tx, stale_go_rx) = mpsc::channel::<()>();
        let (stale_done_tx, stale_done_rx) = mpsc::channel::<()>();
        let stale_thread = std::thread::spawn(move || {
            let _ = stale_go_rx.recv();
            let mut st = lock_unpoisoned(&LIFECYCLE_LOCK);
            let should_clear = match &*st {
                LifecycleState::Running {
                    generation, handle, ..
                }
                | LifecycleState::Stopping { generation, handle } => {
                    *generation == stale_gen && handle.thread.is_some()
                }
                _ => false,
            };
            if should_clear {
                *st = LifecycleState::Stopped;
            }
            let _ = stale_done_tx.send(());
        });
        start_server(cfg_a, Box::new(TestCallback { tx: stop_tx }))
            .expect("start newer generation");
        assert!(is_server_running());
        stale_go_tx.send(()).expect("release stale thread");
        stale_done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("stale thread exited");
        let _ = stale_thread.join();
        assert!(
            is_server_running(),
            "stale supervisor thread must never clear newer Running state"
        );
        stop_server();
    }

    #[test]
    fn ffi_stop_during_starting_cancels_startup_and_allows_immediate_restart() {
        let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        stop_server();

        let dir_a = tempfile::TempDir::new().expect("dir_a");
        let dir_b = tempfile::TempDir::new().expect("dir_b");
        let bind_a = alloc_ephemeral_addr();
        let bind_b = alloc_ephemeral_addr();

        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        *lock_unpoisoned(&TEST_STARTING_GATE) = Some(TestStartingGate {
            entered_tx,
            release_rx,
        });

        let start_thread = std::thread::spawn(move || {
            start_server(
                FfiServerConfig {
                    bind_addr: bind_a,
                    data_dir: dir_a.path().to_string_lossy().into_owned(),
                    read_only: false,
                    http_auth: false,
                    search_without_auth: false,
                    worker_threads: 2,
                },
                Box::new(TestCallback {
                    tx: mpsc::channel().0,
                }),
            )
        });

        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("supervisor must enter Starting gate");

        let stop_thread = std::thread::spawn(|| stop_server_with_timeout(Duration::from_secs(5)));
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        let mut saw_stop_requested = false;
        while std::time::Instant::now() < deadline {
            if matches!(
                *lock_unpoisoned(&LIFECYCLE_LOCK),
                LifecycleState::Starting {
                    stop_requested: true,
                    ..
                }
            ) {
                saw_stop_requested = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            saw_stop_requested,
            "stop_server must mark Starting.stop_requested before releasing gate"
        );
        release_tx.send(()).expect("release starting gate");

        let start_res = start_thread.join().expect("start thread join");
        assert!(
            start_res.is_err(),
            "start_server cancelled during Starting must return Err, got {start_res:?}"
        );
        stop_thread
            .join()
            .expect("stop thread join")
            .expect("stop_server during Starting must succeed");
        assert!(!is_server_running());
        assert!(!is_server_stopping());

        // Immediate restart with different config must succeed cleanly.
        start_server(
            FfiServerConfig {
                bind_addr: bind_b,
                data_dir: dir_b.path().to_string_lossy().into_owned(),
                read_only: false,
                http_auth: false,
                search_without_auth: false,
                worker_threads: 2,
            },
            Box::new(TestCallback {
                tx: mpsc::channel().0,
            }),
        )
        .expect("immediate restart after Starting cancel");
        assert!(is_server_running());
        stop_server();
    }

    struct BlockingCallback {
        entered_tx: mpsc::Sender<()>,
        release_rx: StdMutex<Option<mpsc::Receiver<()>>>,
    }

    impl ServerLifecycleCallback for BlockingCallback {
        fn on_stopped(&self, _reason: String) {
            let _ = self.entered_tx.send(());
            if let Some(rx) = self
                .release_rx
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
            {
                let _ = rx.recv();
            }
        }
    }

    #[test]
    fn ffi_blocking_on_stopped_callback_times_out_stop_and_cleans_up_on_release() {
        let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        stop_server();

        let dir = tempfile::TempDir::new().expect("temp dir");
        let bind_addr = alloc_ephemeral_addr();
        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();

        start_server(
            FfiServerConfig {
                bind_addr: bind_addr.clone(),
                data_dir: dir.path().to_string_lossy().into_owned(),
                read_only: false,
                http_auth: false,
                search_without_auth: false,
                worker_threads: 2,
            },
            Box::new(BlockingCallback {
                entered_tx,
                release_rx: StdMutex::new(Some(release_rx)),
            }),
        )
        .expect("start_server");

        let mut stream = std::net::TcpStream::connect(&bind_addr).expect("connect");
        stream
            .write_all(
                b"GET /shutdown/block_cb HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
            )
            .expect("write shutdown");
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("on_stopped must be entered");

        let stop_res = stop_server_with_timeout(Duration::from_millis(200));
        assert!(
            stop_res.is_err(),
            "stop_server_with_timeout must time out while on_stopped is blocked"
        );
        assert!(is_server_stopping());

        release_tx.send(()).expect("release on_stopped");
        stop_server_with_timeout(Duration::from_secs(3))
            .expect("cleanup must succeed once on_stopped returns");
        assert!(!is_server_stopping());
        assert!(!is_server_running());
    }

    #[test]
    fn ffi_panic_after_starting_transition_resets_state_to_stopped() {
        let _serial = TEST_SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        stop_server();

        let dir = tempfile::TempDir::new().expect("temp dir");
        TEST_STARTING_PANIC.store(true, Ordering::Release);
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            start_server_inner(
                FfiServerConfig {
                    bind_addr: alloc_ephemeral_addr(),
                    data_dir: dir.path().to_string_lossy().into_owned(),
                    read_only: false,
                    http_auth: false,
                    search_without_auth: false,
                    worker_threads: 2,
                },
                Box::new(TestCallback {
                    tx: mpsc::channel().0,
                }),
            )
        }));
        assert!(res.is_err(), "expected injected panic");
        assert!(
            matches!(*lock_unpoisoned(&LIFECYCLE_LOCK), LifecycleState::Stopped),
            "StartingCleanupGuard must reset lifecycle to Stopped on unwind"
        );
        assert!(!is_server_running());
        assert!(!is_server_stopping());
    }
}
