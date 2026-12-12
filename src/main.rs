#![forbid(unsafe_code)]

use std::{ffi::OsString, path::Path};

use anyhow::Context;
use clap::Parser;
use tracing::info;
use tracing_subscriber::{Layer, prelude::*, reload};

use torrserver_rs::{
    cli::Args,
    db::TorrDb,
    server::{UpnpMonitorLayer, default_env_filter, run_cli_server},
    state::{ShutdownAction, register_log_reload_handle},
};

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

    let (filter_layer, reload_handle) = reload::Layer::new(default_env_filter());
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

    let action = runtime.block_on(run_cli_server(args, threads, exe_path.clone(), restarted))?;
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

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use torrserver_rs::{
        server::wait_for_shutdown,
        state::ShutdownAction,
        tls::resolve_bind_addrs,
    };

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
