use std::path::PathBuf;

use clap::Parser;

/// Pure-Rust drop-in replacement for TorrServer powered by librqbit.
#[derive(Debug, Clone, Parser)]
#[command(name = "torrserver-rs", version, about)]
pub struct Args {
    /// Web server HTTP port.
    #[arg(short = 'p', long = "port", default_value_t = 8090)]
    pub port: u16,

    /// Web server bind IP address (repeatable; default binds all interfaces).
    #[arg(short = 'i', long = "ip")]
    pub ips: Vec<String>,

    /// Database and configuration directory path.
    #[arg(short = 'd', long = "path")]
    pub path: Option<PathBuf>,

    /// Enable HTTP Basic Auth using <path>/accs.db.
    #[arg(short = 'a', long = "httpauth")]
    pub http_auth: bool,

    /// Start in read-only database mode.
    #[arg(short = 'r', long = "rdb")]
    pub read_only: bool,

    /// Allow search endpoints without authentication.
    #[arg(short = 's', long = "searchwa")]
    pub search_without_auth: bool,

    /// Auto-load .torrent files from directory.
    #[arg(short = 't', long = "torrentsdir")]
    pub torrents_dir: Option<PathBuf>,

    /// Explicit BitTorrent client listen address (e.g. 127.0.0.1:1337).
    #[arg(long = "torrentaddr")]
    pub torrent_addr: Option<String>,

    /// Override public IPv4 address (ignored: librqbit detects/announces peers automatically).
    #[arg(short = '4', long = "pubipv4")]
    pub pub_ipv4: Option<String>,

    /// Override public IPv6 address (ignored: librqbit detects/announces peers automatically).
    #[arg(short = '6', long = "pubipv6")]
    pub pub_ipv6: Option<String>,

    /// Maximum allowed stream file size in bytes (0 = unlimited).
    #[arg(short = 'm', long = "maxsize", default_value_t = 0)]
    pub max_size: u64,

    /// Proxy URL for peer BitTorrent connections (socks5://, socks5h://, http://).
    #[arg(long = "proxyurl")]
    pub proxy_url: Option<String>,

    /// Proxy mode (`peers` supported via `--proxyurl`; `tracker`/`full` warn and route peer traffic only).
    #[arg(long = "proxymode", default_value = "tracker")]
    pub proxy_mode: String,

    /// Number of Tokio worker threads (defaults to available logical CPU cores).
    #[arg(long = "threads")]
    pub threads: Option<usize>,

    /// Serve Web UI static assets from filesystem path instead of embedded dist.
    #[arg(long = "web-dir")]
    pub web_dir: Option<PathBuf>,

    /// Import torrents, settings, and viewed state from an original Go TorrServer `config.db` (bbolt).
    #[arg(long = "import-db")]
    pub import_db: Option<PathBuf>,

    /// Exit immediately after running `--import-db` without starting the HTTP server.
    #[arg(long = "import-only")]
    pub import_only: bool,

    /// Enable built-in HTTPS/TLS server.
    #[arg(long = "ssl")]
    pub ssl: bool,

    /// Override HTTPS/TLS listen port (`BTSets.SslPort`).
    #[arg(long = "sslport")]
    pub ssl_port: Option<u16>,

    /// Override TLS certificate PEM file path (`BTSets.SslCert`).
    #[arg(long = "sslcert")]
    pub ssl_cert: Option<PathBuf>,

    /// Override TLS private key PEM file path (`BTSets.SslKey`).
    #[arg(long = "sslkey")]
    pub ssl_key: Option<PathBuf>,

    /// Explicit bind IP address(es) for the HTTPS/TLS listener (defaults to `--ip` when omitted).
    #[arg(long = "ssl-ip")]
    pub ssl_ips: Vec<String>,

    /// Serve exclusively over HTTPS/TLS and fail closed at startup if TLS cannot bind.
    #[arg(long = "ssl-only")]
    pub ssl_only: bool,
}

impl Args {
    /// Returns the configured worker thread count, falling back to logical CPU count.
    pub fn effective_threads(&self) -> usize {
        self.threads.filter(|&n| n > 0).unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        })
    }

    /// Resolves the data/config directory, defaulting to the current working directory.
    pub fn effective_path(&self) -> PathBuf {
        self.path
            .clone()
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")))
    }

    /// Emits startup warnings for CLI flags that have partial or ignored semantics in `librqbit`.
    pub fn warn_unsupported_flags(&self) {
        if let Some(ref ip4) = self.pub_ipv4 {
            tracing::warn!(
                pub_ipv4 = %ip4,
                "--pubipv4 is currently ignored; librqbit determines announced addresses automatically"
            );
        }
        if let Some(ref ip6) = self.pub_ipv6 {
            tracing::warn!(
                pub_ipv6 = %ip6,
                "--pubipv6 is currently ignored; librqbit determines announced addresses automatically"
            );
        }
        if !self.proxy_mode.eq_ignore_ascii_case("peers")
            && (self
                .proxy_url
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
                || !self.proxy_mode.eq_ignore_ascii_case("tracker"))
        {
            tracing::warn!(
                proxy_mode = %self.proxy_mode,
                "--proxymode != peers: librqbit currently applies --proxyurl to peer connections only (HTTP/UDP trackers bypass --proxyurl)"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_defaults() {
        let args = Args::try_parse_from(["torrserver-rs"]).expect("default CLI args should parse");
        assert_eq!(args.port, 8090);
        assert!(args.ips.is_empty());
        assert!(!args.http_auth);
        assert!(!args.read_only);
        assert_eq!(args.max_size, 0);
        assert_eq!(args.proxy_mode, "tracker");
        assert!(args.effective_threads() >= 1);
    }

    #[test]
    fn parses_custom_flags() {
        let args = Args::try_parse_from([
            "torrserver-rs",
            "-p",
            "9090",
            "-i",
            "127.0.0.1",
            "-i",
            "::1",
            "-d",
            "/tmp/ts",
            "-a",
            "-r",
            "--threads",
            "4",
            "--web-dir",
            "./web-ui/dist",
        ])
        .expect("custom CLI args should parse");

        assert_eq!(args.port, 9090);
        assert_eq!(args.ips, vec!["127.0.0.1", "::1"]);
        assert_eq!(args.path, Some(PathBuf::from("/tmp/ts")));
        assert!(args.http_auth);
        assert!(args.read_only);
        assert_eq!(args.effective_threads(), 4);
        assert_eq!(args.web_dir, Some(PathBuf::from("./web-ui/dist")));
    }
}
