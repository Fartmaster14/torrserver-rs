#![forbid(unsafe_code)]

pub mod api;
pub mod auth;
pub mod cli;
pub mod db;
pub mod engine;
pub mod error;
pub mod models;
pub mod net_guard;
pub mod posters;
pub mod server;
pub mod state;
pub mod storage;
pub mod tls;
pub mod updater;
pub mod web_ui;

/// Installs the pure-Rust RustCrypto TLS provider once per process.
pub fn init_crypto_provider() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        let _ = rustls_rustcrypto::provider().install_default();
    });
}
