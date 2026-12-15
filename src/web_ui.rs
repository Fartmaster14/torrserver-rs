use std::path::{Component, Path, PathBuf};

use axum::{
    body::Body,
    extract::{Extension, State},
    http::{HeaderMap, HeaderValue, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};
use rust_embed::Embed;

use crate::{
    auth::{AuthContext, unauthorized_response},
    state::AppState,
};

#[derive(Embed)]
#[folder = "web-ui/dist"]
struct EmbeddedAssets;

/// Serves the modern Web UI either from `--web-dir` on disk or embedded `web-ui/dist` assets.
pub async fn serve_web_ui(
    State(state): State<AppState>,
    uri: Uri,
    auth_ctx: Option<Extension<AuthContext>>,
) -> Response {
    let raw_path = uri.path().trim_start_matches('/');
    let rel_path = if raw_path.is_empty() {
        "index.html"
    } else {
        raw_path
    };

    if let Some(Extension(ctx)) = auth_ctx
        && ctx.required
        && ctx.user.is_none()
        && rel_path != "site.webmanifest"
    {
        return unauthorized_response();
    }

    if let Some(web_dir) = state.config.web_dir.as_deref()
        && let Some(resp) = try_serve_from_dir(web_dir, rel_path).await
    {
        return resp;
    }

    serve_embedded(rel_path)
}

fn is_backend_path(rel_path: &str) -> bool {
    let trimmed = rel_path.trim_matches('/');
    let head = trimmed.split('/').next().unwrap_or("");
    matches!(
        head,
        "stream"
            | "play"
            | "playlist"
            | "playlistall"
            | "subs"
            | "ffp"
            | "torrents"
            | "torrent"
            | "cache"
            | "download"
            | "viewed"
            | "settings"
            | "shutdown"
            | "search"
            | "torznab"
            | "storage"
            | "tmdb"
            | "gst"
            | "db"
            | "network"
            | "poster"
            | "waf"
            | "auth"
            | "tls"
            | "mediabase"
            | "stat"
            | "magnets"
            | "echo"
            | "restart"
            | "update"
    )
}

fn allow_spa_fallback(rel_path: &str) -> bool {
    !rel_path.contains('.') && !is_backend_path(rel_path)
}

fn serve_embedded(rel_path: &str) -> Response {
    let (resolved_path, asset) = match EmbeddedAssets::get(rel_path) {
        Some(file) => (rel_path, file),
        None => {
            // SPA fallback only for extension-less UI routes; never return 200 HTML for backend prefixes
            // (e.g. Kodi CHTTPDirectory probing `/stream/` or `/play/<hash>/` for external subtitles).
            if !allow_spa_fallback(rel_path) {
                return StatusCode::NOT_FOUND.into_response();
            }
            match EmbeddedAssets::get("index.html") {
                Some(index) => ("index.html", index),
                None => return StatusCode::NOT_FOUND.into_response(),
            }
        }
    };

    build_asset_response(resolved_path, asset.data.into_owned())
}

async fn try_serve_from_dir(web_dir: &Path, rel_path: &str) -> Option<Response> {
    let safe_rel = sanitize_relative_path(rel_path)?;
    let candidate = web_dir.join(&safe_rel);
    if let Ok(bytes) = tokio::fs::read(&candidate).await {
        return Some(build_asset_response(rel_path, bytes));
    }

    if allow_spa_fallback(rel_path) {
        let index_path = web_dir.join("index.html");
        if let Ok(bytes) = tokio::fs::read(&index_path).await {
            return Some(build_asset_response("index.html", bytes));
        }
    }
    None
}

fn sanitize_relative_path(raw: &str) -> Option<PathBuf> {
    let mut clean = PathBuf::new();
    for comp in Path::new(raw).components() {
        match comp {
            Component::Normal(seg) => clean.push(seg),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    Some(clean)
}

fn build_asset_response(path: &str, bytes: Vec<u8>) -> Response {
    let mime = mime_guess::from_path(path)
        .first_raw()
        .unwrap_or("application/octet-stream");

    let mut headers = HeaderMap::new();
    if let Ok(ct) = HeaderValue::from_str(mime) {
        headers.insert(header::CONTENT_TYPE, ct);
    }

    let cache_ctrl = if path.starts_with("assets/") {
        HeaderValue::from_static("public, max-age=31536000, immutable")
    } else {
        HeaderValue::from_static("no-cache")
    };
    headers.insert(header::CACHE_CONTROL, cache_ctrl);
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::X_FRAME_OPTIONS,
        HeaderValue::from_static("SAMEORIGIN"),
    );

    (StatusCode::OK, headers, Body::from(bytes)).into_response()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tempfile::TempDir;
    use tokio::net::TcpListener;

    use super::*;
    use crate::{api::build_router, state::AppConfig};

    #[tokio::test]
    async fn embedded_web_ui_and_web_dir_override_work() {
        crate::init_crypto_provider();
        let dir = TempDir::new().expect("data dir");
        let (state, _) = AppState::initialize(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        })
        .expect("init");

        let app = build_router(state);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let base = format!("http://{addr}");
        let html = reqwest::get(format!("{base}/"))
            .await
            .expect("GET /")
            .text()
            .await
            .expect("html");
        assert!(html.contains("<title>TorrServer</title>"));

        let missing_asset = reqwest::get(format!("{base}/nonexistent.png"))
            .await
            .expect("GET missing asset");
        assert_eq!(missing_asset.status(), StatusCode::NOT_FOUND);

        for backend_probe in ["/stream/", "/stream/subs/", "/play/abc/", "/playlist/"] {
            let resp = reqwest::get(format!("{base}{backend_probe}"))
                .await
                .expect("GET backend probe");
            assert!(
                resp.status().is_client_error(),
                "{backend_probe} status={}",
                resp.status()
            );
            let ct = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            assert!(!ct.contains("text/html"), "{backend_probe} ct={ct}");
        }

        // Now verify --web-dir override and auth protection
        let custom_web = TempDir::new().expect("web dir");
        std::fs::write(
            custom_web.path().join("index.html"),
            "<h1>Custom Dev UI</h1>",
        )
        .expect("write custom index");

        let data2 = TempDir::new().expect("data2");
        let mut accs = HashMap::new();
        accs.insert("u".to_owned(), "p".to_owned());
        std::fs::write(
            data2.path().join("accs.db"),
            serde_json::to_vec(&accs).expect("serialize accs"),
        )
        .expect("write accs.db");
        let (state2, _) = AppState::initialize(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: data2.path().to_path_buf(),
            http_auth: true,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: Some(custom_web.path().to_path_buf()),
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        })
        .expect("init2");

        let app2 = build_router(state2);
        let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind2");
        let a2 = l2.local_addr().expect("addr2");
        tokio::spawn(async move {
            let _ = axum::serve(l2, app2).await;
        });

        let unauth = reqwest::get(format!("http://{a2}/")).await.expect("unauth");
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        assert!(sanitize_relative_path("../secret.txt").is_none());
        assert_eq!(
            sanitize_relative_path("assets/app.js"),
            Some(PathBuf::from("assets/app.js"))
        );

        // L8: unknown /auth/* and /tls/* paths return 404 rather than SPA index.html.
        let data3 = TempDir::new().expect("temp dir3");
        let (state3, _) = AppState::initialize(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: data3.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: false,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        })
        .expect("init3");
        let app3 = build_router(state3);
        let l3 = TcpListener::bind("127.0.0.1:0").await.expect("bind3");
        let a3 = l3.local_addr().expect("addr3");
        tokio::spawn(async move {
            let _ = axum::serve(l3, app3).await;
        });
        for p in [
            "/auth/nonexistent",
            "/tls/nonexistent",
            "/restart/nonexistent",
            "/update/nonexistent",
        ] {
            let resp = reqwest::get(format!("http://{a3}{p}"))
                .await
                .expect("probe 404");
            assert_eq!(
                resp.status(),
                StatusCode::NOT_FOUND,
                "path {p} must return 404"
            );
        }
    }
}
