use std::time::Duration;

pub mod playlist;
pub mod stream;
pub mod torrents;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Multipart, Path, Query, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header},
    middleware,
    response::IntoResponse,
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tower_http::cors::{Any, CorsLayer};

use crate::{
    auth::{attach_auth_context, require_auth},
    error::AppError,
    models::{BTSets, TMDBConfig, Viewed, WafLists, deserialize_null_default},
    state::{AppState, NATIVE_SERVER_VERSION, SERVER_VERSION, ShutdownAction},
};

/// Deserializes Go-style case-insensitive top-level JSON request payloads where `null` means default.
pub(crate) fn parse_go_json<T: serde::de::DeserializeOwned>(
    body: &[u8],
) -> Result<T, serde_json::Error> {
    let mut val: Value = serde_json::from_slice(body)?;
    if let Some(obj) = val.as_object_mut() {
        let entries = std::mem::take(obj);
        for (k, v) in entries {
            let norm = match k.to_ascii_lowercase().as_str() {
                "savetodb" => "save_to_db".to_owned(),
                "fileindex" => "file_index".to_owned(),
                other => other.to_owned(),
            };
            obj.insert(norm, v);
        }
    }
    serde_json::from_value(val)
}

/// Builds the Axum router with TorrServer-compatible routes, Basic Auth, and CORS.
pub fn build_router(state: AppState) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::HEAD,
            Method::OPTIONS,
            Method::DELETE,
        ])
        .allow_headers([
            header::ORIGIN,
            header::CONTENT_LENGTH,
            header::CONTENT_TYPE,
            HeaderName::from_static("x-requested-with"),
            header::ACCEPT,
            header::AUTHORIZATION,
            header::RANGE,
            header::IF_RANGE,
            header::IF_NONE_MATCH,
            header::IF_MODIFIED_SINCE,
        ])
        .expose_headers([
            header::CONTENT_RANGE,
            header::ACCEPT_RANGES,
            header::CONTENT_LENGTH,
            header::ETAG,
        ]);

    let protected = Router::new()
        .route("/shutdown", get(shutdown_no_reason))
        .route("/shutdown/", get(shutdown_no_reason))
        .route("/shutdown/{*reason}", get(shutdown_with_reason))
        .route("/restart", post(handle_restart))
        .route("/update/check", get(handle_update_check))
        .route("/update/apply", post(handle_update_apply))
        .route("/settings", post(handle_settings))
        .route("/viewed", post(handle_viewed))
        .route("/tmdb/settings", get(handle_tmdb_settings))
        .route("/network/status", get(handle_network_status))
        .route("/tls/status", get(handle_tls_status))
        .route("/tls/reload", post(handle_tls_reload))
        .route(
            "/db/import",
            post(handle_db_import).layer(DefaultBodyLimit::max(256 * 1024 * 1024)),
        )
        .route(
            "/storage/settings",
            get(handle_get_storage_settings).post(handle_update_storage_settings),
        )
        .route(
            "/auth/accounts",
            get(handle_get_auth_accounts).post(handle_post_auth_accounts),
        )
        .route("/waf", get(handle_get_waf).post(handle_update_waf))
        .route("/mediabase", get(handle_mediabase))
        .route("/torrents", post(torrents::handle_torrents))
        .route(
            "/torrent/upload",
            post(torrents::handle_upload).layer(DefaultBodyLimit::max(32 * 1024 * 1024)),
        )
        .route("/cache", post(handle_cache))
        .route("/playlistall/all.m3u", get(playlist::handle_playlist_all))
        .route(
            "/download/{size}",
            get(playlist::handle_download_speedtest).head(playlist::handle_download_speedtest),
        )
        .route("/stat", get(playlist::handle_stat))
        .route("/magnets", get(playlist::handle_magnets))
        .route("/ffp/status", get(ffprobe_status))
        .route("/ffp/{hash}/{id}", get(playlist::handle_ffp))
        .route("/gst/settings", get(gst_settings))
        .route_layer(middleware::from_fn(require_auth));

    let public_or_conditional = Router::new()
        .route("/echo", get(echo))
        .route("/poster/search", get(handle_poster_search))
        .route(
            "/stream",
            get(stream::handle_stream).head(stream::handle_stream),
        )
        .route(
            "/stream/",
            get(stream::handle_stream).head(stream::handle_stream),
        )
        .route(
            "/stream/{*fname}",
            get(stream::handle_stream).head(stream::handle_stream),
        )
        .route(
            "/play/{hash}/{id}",
            get(stream::handle_play).head(stream::handle_play),
        )
        .route("/playlist", get(playlist::handle_playlist))
        .route("/playlist/", get(playlist::handle_playlist))
        .route("/playlist/{*fname}", get(playlist::handle_playlist))
        .route("/subs/{hash}/{id}", get(playlist::handle_subs));

    Router::new()
        .merge(protected)
        .merge(public_or_conditional)
        .fallback(crate::web_ui::serve_web_ui)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            attach_auth_context,
        ))
        .layer(cors)
        .with_state(state)
}

async fn echo(State(state): State<AppState>) -> &'static str {
    if state.settings.read().torrserve_compat {
        SERVER_VERSION
    } else {
        NATIVE_SERVER_VERSION
    }
}

async fn shutdown_no_reason(State(state): State<AppState>) -> Result<StatusCode, AppError> {
    handle_shutdown(state, "")
}

async fn shutdown_with_reason(
    State(state): State<AppState>,
    Path(reason): Path<String>,
) -> Result<StatusCode, AppError> {
    handle_shutdown(state, reason.trim_matches('/'))
}

fn handle_shutdown(state: AppState, reason: &str) -> Result<StatusCode, AppError> {
    if state.config.read_only {
        return Err(AppError::forbidden("read-only DB mode"));
    }
    if !reason.is_empty() {
        *state.shutdown_reason.lock() = Some(reason.to_owned());
    }
    let delay = if state.config.embedded_android {
        Duration::from_millis(150)
    } else {
        Duration::from_secs(1)
    };
    let tx = state.shutdown_tx;
    tokio::spawn(async move {
        tokio::time::sleep(delay).await;
        let _ = tx.send(ShutdownAction::Stop);
    });
    Ok(StatusCode::OK)
}

async fn handle_restart(
    State(state): State<AppState>,
    peer_ip: Option<axum::Extension<crate::auth::PeerIp>>,
    headers: HeaderMap,
) -> Result<Json<Value>, AppError> {
    if state.config.read_only {
        return Err(AppError::forbidden("read-only DB mode"));
    }
    ensure_loopback_when_unauthed(&state, &headers, peer_ip.and_then(|p| p.0.0))?;
    if state.config.embedded_android {
        return tokio::spawn(async move {
            let _op_guard = state.settings_op_lock.lock().await;
            let sets = state.settings.read().clone();
            state.engine.force_hot_restart().await.map_err(|err| {
                AppError::internal(format!("embedded hot restart failed: {err:#}"))
            })?;
            state.tls.apply_settings(&sets).await.map_err(|err| {
                AppError::internal(format!("embedded TLS restart failed: {err:#}"))
            })?;
            Ok::<_, AppError>(Json(json!({
                "status": "restarted",
                "mode": "embedded_hot_restart"
            })))
        })
        .await
        .map_err(|err| AppError::internal(format!("embedded restart task failed: {err}")))?;
    }
    let tx = state.shutdown_tx.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let _ = tx.send(ShutdownAction::Restart);
    });
    Ok(Json(json!({ "status": "restarting" })))
}

#[derive(Deserialize)]
struct UpdateCheckQuery {
    force: Option<String>,
}

async fn handle_update_check(
    State(state): State<AppState>,
    peer_ip: Option<axum::Extension<crate::auth::PeerIp>>,
    headers: HeaderMap,
    Query(query): Query<UpdateCheckQuery>,
) -> Result<Json<crate::updater::UpdateCheckResult>, AppError> {
    ensure_loopback_when_unauthed(&state, &headers, peer_ip.and_then(|p| p.0.0))?;
    let force = matches!(
        query.force.as_deref().map(str::trim),
        Some("1") | Some("true") | Some("yes")
    );
    let res = state.updater.check_update(force).await.map_err(|err| {
        AppError::new(
            StatusCode::BAD_GATEWAY,
            format!("update check failed: {err:#}"),
        )
    })?;
    Ok(Json(res))
}

async fn handle_update_apply(
    State(state): State<AppState>,
    peer_ip: Option<axum::Extension<crate::auth::PeerIp>>,
    headers: HeaderMap,
) -> Result<Json<crate::updater::UpdateApplyResult>, AppError> {
    if state.config.read_only {
        return Err(AppError::forbidden("read-only DB mode"));
    }
    ensure_loopback_when_unauthed(&state, &headers, peer_ip.and_then(|p| p.0.0))?;
    state
        .updater
        .apply_update(state.shutdown_tx.clone())
        .await
        .map(Json)
        .map_err(|err| match err {
            crate::updater::UpdateApplyError::Conflict(m) => AppError::conflict(m),
            crate::updater::UpdateApplyError::BadRequest(m) => AppError::bad_request(m),
            crate::updater::UpdateApplyError::Internal(e) => {
                AppError::internal(format!("update failed: {e:#}"))
            }
        })
}

#[derive(Deserialize)]
struct SettingsReq {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    action: String,
    sets: Option<serde_json::Value>,
}

async fn apply_settings_atomic(state: AppState, normalized: BTSets) -> Result<(), AppError> {
    let _op_guard = state.settings_op_lock.lock().await;
    if state.tls.is_ssl_only() && normalized.ssl_port <= 0 {
        return Err(AppError::bad_request(
            "cannot disable TLS (SslPort = 0) while --ssl-only is enabled",
        ));
    }
    let prev = state.settings.read().clone();
    let tls_changed = prev.ssl_port != normalized.ssl_port
        || prev.ssl_cert != normalized.ssl_cert
        || prev.ssl_key != normalized.ssl_key;
    if tls_changed {
        state
            .tls
            .validate_settings_async(&normalized)
            .await
            .map_err(|err| AppError::bad_request(err.to_string()))?;
    }
    state.engine.reconfigure(&normalized).await.map_err(|err| {
        tracing::error!(error = %err, "failed to hot-reconfigure engine on /settings");
        AppError::internal(err.to_string())
    })?;
    if tls_changed && let Err(err) = state.tls.apply_settings(&normalized).await {
        if let Err(rb_err) = state.engine.reconfigure(&prev).await {
            tracing::error!(error = %rb_err, "failed to roll back engine after TLS settings failure");
        }
        *state.settings.write() = prev;
        return Err(AppError::bad_request(err.to_string()));
    }
    let db = state.db.clone();
    let to_save = normalized.clone();
    let save_res = tokio::task::spawn_blocking(move || db.save_btsets(&to_save))
        .await
        .map_err(|err| anyhow::anyhow!("settings save task failed: {err}"))
        .and_then(|res| res);
    let saved = match save_res {
        Ok(saved) => saved,
        Err(err) => {
            tracing::error!(error = %err, "failed to save BTSets");
            if tls_changed && let Err(rb_err) = state.tls.apply_settings(&prev).await {
                tracing::error!(error = %rb_err, "failed to roll back TLS after DB save failure");
            }
            if let Err(rb_err) = state.engine.reconfigure(&prev).await {
                tracing::error!(error = %rb_err, "failed to roll back engine after DB save failure");
            }
            *state.settings.write() = prev;
            return Err(AppError::internal(err.to_string()));
        }
    };
    *state.settings.write() = saved;
    Ok(())
}

async fn handle_settings(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<impl IntoResponse, AppError> {
    let req: SettingsReq = parse_go_json(&body).map_err(|err| {
        tracing::warn!(error = %err, "invalid /settings JSON request");
        AppError::bad_request(format!("invalid settings JSON: {err}"))
    })?;

    match req.action.as_str() {
        "get" => {
            let current = state.settings.read().clone();
            Ok(Json(current).into_response())
        }
        "set" => {
            if state.config.read_only {
                return Err(AppError::forbidden("read-only DB mode"));
            }
            // Intentional Go contract (reference_torrserver/server/web/api/settings.go:48-55 & btsets.go:141):
            // "set" replaces the stored BTSets struct with incoming JSON defaults-applied fields, not a field-level patch.
            let mut sets_val = req.sets.ok_or_else(|| {
                tracing::warn!("/settings set missing sets payload");
                AppError::bad_request("sets is empty")
            })?;
            crate::models::canonicalize_btsets_json(&mut sets_val);
            let mut normalized: BTSets = serde_json::from_value(sets_val).map_err(|err| {
                tracing::warn!(error = %err, "invalid BTSets payload in /settings set");
                AppError::bad_request(format!("invalid settings JSON: {err}"))
            })?;
            normalized.normalize();
            tokio::spawn(async move { apply_settings_atomic(state, normalized).await })
                .await
                .map_err(|err| {
                    AppError::internal(format!("settings apply task failed: {err}"))
                })??;
            Ok(StatusCode::OK.into_response())
        }
        "def" => {
            if state.config.read_only {
                return Err(AppError::forbidden("read-only DB mode"));
            }
            let mut defaults = BTSets::default();
            defaults.normalize();
            tokio::spawn(async move { apply_settings_atomic(state, defaults).await })
                .await
                .map_err(|err| {
                    AppError::internal(format!("settings reset task failed: {err}"))
                })??;
            Ok(StatusCode::OK.into_response())
        }
        "" => Err(AppError::bad_request("action is empty")),
        other => Err(AppError::bad_request(format!("unknown action: {other:?}"))),
    }
}

#[derive(Deserialize)]
struct ViewedReq {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    action: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    hash: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    file_index: i32,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    timecode: f64,
}

async fn handle_viewed(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<impl IntoResponse, AppError> {
    let req: ViewedReq = parse_go_json(&body)
        .map_err(|err| AppError::bad_request(format!("invalid viewed JSON: {err}")))?;

    match req.action.as_str() {
        "set" => {
            if req.hash.is_empty() {
                return Err(AppError::bad_request("hash is required"));
            }
            if state.config.read_only {
                return Err(AppError::forbidden("read-only DB mode"));
            }
            let track_timecode = state.settings.read().track_timecode;
            state
                .persist_viewed_set(req.hash, req.file_index, req.timecode, track_timecode)
                .await
                .map_err(|err| AppError::internal(format!("viewed set failed: {err}")))?;
            Ok(StatusCode::OK.into_response())
        }
        "rem" => {
            if req.hash.is_empty() {
                return Err(AppError::bad_request("hash is required"));
            }
            if state.config.read_only {
                return Err(AppError::forbidden("read-only DB mode"));
            }
            state
                .persist_viewed_remove(req.hash, req.file_index)
                .await
                .map_err(|err| AppError::internal(format!("viewed rem failed: {err}")))?;
            Ok(StatusCode::OK.into_response())
        }
        "list" => {
            let items: Vec<Viewed> = state.list_viewed_cached(&req.hash);
            Ok(Json(items).into_response())
        }
        "" => Err(AppError::bad_request("action is empty")),
        other => Err(AppError::bad_request(format!("unknown action: {other:?}"))),
    }
}

async fn handle_tmdb_settings(State(state): State<AppState>) -> Json<TMDBConfig> {
    Json(state.settings.read().tmdb_settings.clone())
}

async fn handle_network_status(State(state): State<AppState>) -> impl IntoResponse {
    let mut status = state.engine.network_status();
    status.tls = state.tls.status();
    Json(status)
}

async fn handle_tls_status(State(state): State<AppState>) -> Json<crate::tls::TlsRuntimeStatus> {
    Json(state.tls.status())
}

fn ensure_loopback_when_unauthed(
    state: &AppState,
    headers: &HeaderMap,
    peer_ip: Option<std::net::IpAddr>,
) -> Result<(), AppError> {
    if !state.config.http_auth
        && !crate::auth::extract_client_ip(headers, peer_ip).is_some_and(|ip| ip.is_loopback())
    {
        return Err(AppError::forbidden(
            "endpoint restricted to loopback clients when --httpauth is disabled",
        ));
    }
    Ok(())
}

async fn handle_tls_reload(
    State(state): State<AppState>,
    peer_ip: Option<axum::Extension<crate::auth::PeerIp>>,
    headers: HeaderMap,
) -> Result<Json<crate::tls::TlsRuntimeStatus>, AppError> {
    ensure_loopback_when_unauthed(&state, &headers, peer_ip.and_then(|p| p.0.0))?;
    let sets = state.settings.read().clone();
    let status = state
        .tls
        .reload_certificates(&sets)
        .await
        .map_err(|err| AppError::bad_request(err.to_string()))?;
    Ok(Json(status))
}

#[derive(Deserialize)]
struct PosterSearchQuery {
    #[serde(default)]
    q: String,
}

async fn handle_poster_search(
    State(state): State<AppState>,
    peer_ip: Option<axum::Extension<crate::auth::PeerIp>>,
    auth_ctx: Option<axum::Extension<crate::auth::AuthContext>>,
    headers: HeaderMap,
    Query(params): Query<PosterSearchQuery>,
) -> Result<impl IntoResponse, AppError> {
    if !state.config.search_without_auth
        && auth_ctx
            .as_ref()
            .is_some_and(|ctx| ctx.0.required && ctx.0.user.is_none())
    {
        return Ok(crate::auth::unauthorized_response());
    }
    if params.q.len() > 256 {
        return Err(AppError::bad_request("search query exceeds 256 bytes"));
    }
    let is_authenticated = auth_ctx.as_ref().is_some_and(|ctx| ctx.0.user.is_some());
    let client_ip = crate::auth::extract_client_ip(&headers, peer_ip.and_then(|p| p.0.0));
    if !is_authenticated && !state.allow_poster_search(client_ip) {
        return Err(AppError::too_many_requests(
            "poster search rate limit exceeded (20 requests/min)",
        ));
    }
    let tmdb = state.settings.read().tmdb_settings.clone();
    let results = tokio::time::timeout(
        Duration::from_secs(8),
        crate::posters::search_posters(&params.q, &tmdb),
    )
    .await
    .map_err(|_| {
        tracing::warn!(query = %params.q, "poster search timed out");
        AppError::gateway_timeout("poster search timed out")
    })?;
    Ok(Json(json!({ "results": results })).into_response())
}

#[cfg(test)]
static TEST_DB_IMPORT_STARTED_TX: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<()>>> =
    parking_lot::Mutex::new(None);

async fn handle_db_import(
    State(state): State<AppState>,
    mut multipart: Multipart,
) -> Result<impl IntoResponse, AppError> {
    if state.config.read_only {
        return Err(AppError::forbidden("read-only DB mode"));
    }

    let mut uploaded: Option<Vec<u8>> = None;
    while let Some(field) = multipart.next_field().await.map_err(|err| {
        tracing::warn!(error = %err, "invalid multipart upload in /db/import");
        AppError::bad_request(format!("invalid multipart body: {err}"))
    })? {
        if let Ok(bytes) = field.bytes().await
            && !bytes.is_empty()
        {
            uploaded = Some(bytes.to_vec());
            break;
        }
    }

    let raw_bytes = uploaded.ok_or_else(|| {
        tracing::warn!("/db/import rejected: missing config.db file");
        AppError::bad_request("missing config.db file")
    })?;
    let state_task = state.clone();
    let stats = tokio::spawn(async move {
        #[cfg(test)]
        if let Some(tx) = TEST_DB_IMPORT_STARTED_TX.lock().take() {
            let _ = tx.send(());
        }
        let _op_guard = state_task.settings_op_lock.lock().await;
        let prev_tls = {
            let cur = state_task.settings.read();
            (cur.ssl_port, cur.ssl_cert.clone(), cur.ssl_key.clone())
        };
        let db = state_task.db.clone();
        let stats = tokio::task::spawn_blocking(move || db.import_bbolt_bytes(&raw_bytes))
            .await
            .map_err(|err| AppError::internal(format!("import task failed: {err}")))?
            .map_err(|err| {
                tracing::warn!(error = %err, "failed to import config.db");
                AppError::bad_request(format!("failed to import config.db: {err}"))
            })?;

        if stats.imported_settings {
            let db = state_task.db.clone();
            let mut reloaded = tokio::task::spawn_blocking(move || db.load_btsets())
                .await
                .map_err(|err| AppError::internal(format!("load_btsets task failed: {err}")))?
                .map_err(|err| {
                    AppError::internal(format!("failed to reload imported settings: {err}"))
                })?;
            if state_task.tls.is_ssl_only() && reloaded.ssl_port <= 0 {
                tracing::warn!(
                    imported_ssl_port = reloaded.ssl_port,
                    restored_ssl_port = prev_tls.0,
                    "imported config.db has SslPort <= 0 under --ssl-only; preserving active TLS config"
                );
                reloaded.ssl_port = prev_tls.0;
                reloaded.ssl_cert = prev_tls.1;
                reloaded.ssl_key = prev_tls.2;
                let db = state_task.db.clone();
                let to_save = reloaded.clone();
                reloaded = tokio::task::spawn_blocking(move || db.save_btsets(&to_save))
                    .await
                    .map_err(|err| AppError::internal(format!("save_btsets task failed: {err}")))?
                    .map_err(|err| {
                        AppError::internal(format!("failed to persist preserved TLS settings: {err}"))
                    })?;
            }
            *state_task.settings.write() = reloaded.clone();
            state_task
                .engine
                .reconfigure(&reloaded)
                .await
                .map_err(|err| {
                    AppError::internal(format!("failed to reconfigure engine after import: {err}"))
                })?;
            state_task
                .tls
                .apply_settings(&reloaded)
                .await
                .map_err(|err| {
                    AppError::internal(format!("failed to apply TLS settings after import: {err}"))
                })?;
        }
        if stats.imported_torrents > 0 {
            let engine = state_task.engine.clone();
            tokio::task::spawn_blocking(move || engine.sync_imported_torrents_from_db())
                .await
                .map_err(|err| AppError::internal(format!("sync torrents task failed: {err}")))?
                .map_err(|err| {
                    AppError::internal(format!("failed to sync imported torrents: {err}"))
                })?;
        }
        if stats.imported_viewed > 0 {
            state_task
                .reload_viewed_cache_async()
                .await
                .map_err(|err| {
                    AppError::internal(format!("failed to reload viewed cache: {err}"))
                })?;
        }
        tracing::info!(
            imported_settings = stats.imported_settings,
            imported_torrents = stats.imported_torrents,
            imported_viewed = stats.imported_viewed,
            "completed config.db import"
        );
        Ok::<_, AppError>(stats)
    })
    .await
    .map_err(|err| AppError::internal(format!("db import task failed: {err}")))??;

    Ok(Json(stats))
}

#[derive(Serialize)]
struct StoragePrefsResponse {
    settings: &'static str,
    viewed: &'static str,
    viewed_backend: &'static str,
}

async fn handle_get_storage_settings(State(state): State<AppState>) -> Json<StoragePrefsResponse> {
    let sets = state.settings.read();
    Json(StoragePrefsResponse {
        settings: if sets.store_settings_in_json {
            "json"
        } else {
            "bbolt"
        },
        // Viewed progress is always persisted in embedded redb; there is no viewed.json file.
        viewed: "bbolt",
        viewed_backend: "redb",
    })
}

async fn handle_update_storage_settings(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, AppError> {
    if state.config.read_only {
        return Err(AppError::forbidden("Read-only mode"));
    }

    let is_form = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with("application/x-www-form-urlencoded"));

    let (settings_pref, viewed_pref): (Option<String>, Option<String>) = if is_form {
        let mut s = None;
        let mut v = None;
        for (k, val) in url_form_pairs(&body) {
            if k == "settings" && !val.is_empty() {
                s = Some(val);
            } else if k == "viewed" && !val.is_empty() {
                v = Some(val);
            }
        }
        (s, v)
    } else {
        #[derive(Deserialize)]
        struct Prefs {
            settings: Option<String>,
            viewed: Option<String>,
        }
        let parsed: Prefs = serde_json::from_slice(&body)
            .map_err(|err| AppError::bad_request(format!("invalid storage prefs: {err}")))?;
        (parsed.settings, parsed.viewed)
    };

    if settings_pref.is_none() && viewed_pref.is_none() {
        return Err(AppError::bad_request("No preferences provided"));
    }

    for (field, val) in [("settings", &settings_pref), ("viewed", &viewed_pref)] {
        if let Some(v) = val
            && v != "json"
            && v != "bbolt"
        {
            return Err(AppError::bad_request(format!(
                "Invalid {field} storage value"
            )));
        }
    }

    let _op_guard = state.settings_op_lock.lock().await;
    let mut updated = state.settings.read().clone();
    if let Some(s) = settings_pref {
        updated.store_settings_in_json = s == "json";
    }
    let mut warning: Option<&'static str> = None;
    if let Some(ref v) = viewed_pref {
        if v == "json" {
            tracing::warn!(
                "viewed=json requested via /storage/settings, but viewed progress is always stored in redb"
            );
            warning = Some("viewed.json is not used; viewed state is stored in redb");
        }
        updated.store_viewed_in_json = false;
    }
    let saved = state.db.save_btsets(&updated)?;
    *state.settings.write() = saved.clone();
    if let Err(err) = state.engine.reconfigure(&saved).await {
        tracing::warn!(error = %err, "failed to apply storage prefs to engine");
    }

    Ok(Json(json!({
        "status": "ok",
        "viewed_backend": "redb",
        "warning": warning
    })))
}

fn url_form_pairs(body: &[u8]) -> Vec<(String, String)> {
    url::form_urlencoded::parse(body).into_owned().collect()
}

#[derive(Serialize)]
struct WafResponse {
    whitelist: String,
    blacklist: String,
    referers: String,
    ip_enabled: bool,
    referer_enabled: bool,
    read_only: bool,
    warnings: Vec<Value>,
}

impl WafResponse {
    fn from_lists(lists: WafLists, read_only: bool) -> Self {
        let ip_enabled = !lists.whitelist.trim().is_empty() || !lists.blacklist.trim().is_empty();
        let referer_enabled = !lists.referers.trim().is_empty();
        Self {
            whitelist: lists.whitelist,
            blacklist: lists.blacklist,
            referers: lists.referers,
            ip_enabled,
            referer_enabled,
            read_only,
            warnings: Vec::new(),
        }
    }
}

#[derive(Serialize)]
struct AuthAccountsResponse {
    enabled: bool,
    read_only: bool,
    current_user: Option<String>,
    users: Vec<String>,
}

fn auth_accounts_snapshot_response(
    state: &AppState,
    current_user: Option<String>,
) -> AuthAccountsResponse {
    let auth = state.auth.read();
    AuthAccountsResponse {
        enabled: auth.is_enabled(),
        read_only: state.config.read_only,
        current_user,
        users: auth.usernames(),
    }
}

async fn handle_get_auth_accounts(
    State(state): State<AppState>,
    auth_ctx: Option<axum::Extension<crate::auth::AuthContext>>,
) -> Json<AuthAccountsResponse> {
    let current_user = auth_ctx.and_then(|c| c.0.user);
    Json(auth_accounts_snapshot_response(&state, current_user))
}

#[derive(Deserialize)]
struct AuthAccountsReq {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    action: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    username: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    password: String,
}

async fn handle_post_auth_accounts(
    State(state): State<AppState>,
    peer_ip: Option<axum::Extension<crate::auth::PeerIp>>,
    auth_ctx: Option<axum::Extension<crate::auth::AuthContext>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<AuthAccountsResponse>, AppError> {
    ensure_loopback_when_unauthed(&state, &headers, peer_ip.and_then(|p| p.0.0))?;
    if state.config.read_only {
        return Err(AppError::forbidden("read-only DB mode"));
    }
    let req: AuthAccountsReq = parse_go_json(&body)
        .map_err(|err| AppError::bad_request(format!("invalid auth accounts JSON: {err}")))?;
    let current_user = auth_ctx.and_then(|c| c.0.user);

    let map_mut_err = |err: crate::auth::AuthMutationError| match err {
        crate::auth::AuthMutationError::BadRequest(m) => AppError::bad_request(m),
        crate::auth::AuthMutationError::NotFound(m) => AppError::not_found(m),
        crate::auth::AuthMutationError::Internal(m) => AppError::internal(m),
    };

    match req.action.as_str() {
        "set" => {
            crate::auth::AuthStore::upsert_account(
                &state.auth,
                &state.config.data_dir,
                state.config.http_auth,
                &req.username,
                &req.password,
            )
            .map_err(map_mut_err)?;
            Ok(Json(auth_accounts_snapshot_response(&state, current_user)))
        }
        "rem" => {
            crate::auth::AuthStore::remove_account(
                &state.auth,
                &state.config.data_dir,
                state.config.http_auth,
                &req.username,
            )
            .map_err(map_mut_err)?;
            Ok(Json(auth_accounts_snapshot_response(&state, current_user)))
        }
        "reload" => {
            crate::auth::AuthStore::reload_accounts(
                &state.auth,
                &state.config.data_dir,
                state.config.http_auth,
            )
            .map_err(|err| AppError::bad_request(err.to_string()))?;
            Ok(Json(auth_accounts_snapshot_response(&state, current_user)))
        }
        "" => Err(AppError::bad_request("action is empty")),
        other => Err(AppError::bad_request(format!("unknown action: {other:?}"))),
    }
}

async fn handle_get_waf(State(state): State<AppState>) -> Result<Json<WafResponse>, AppError> {
    let lists = state.waf.read().lists().clone();
    Ok(Json(WafResponse::from_lists(lists, state.config.read_only)))
}

#[derive(Deserialize)]
struct WafUpdateReq {
    whitelist: String,
    blacklist: String,
    referers: String,
}

async fn handle_update_waf(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<Json<WafResponse>, AppError> {
    if state.config.read_only {
        return Err(AppError::forbidden("Read-only mode"));
    }
    let req: WafUpdateReq = serde_json::from_slice(&body)
        .map_err(|err| AppError::bad_request(format!("invalid WAF JSON: {err}")))?;
    let lists = WafLists {
        whitelist: req.whitelist,
        blacklist: req.blacklist,
        referers: req.referers,
    };
    state.db.save_waf(&lists)?;
    *state.waf.write() = crate::auth::CompiledWaf::from_lists(lists.clone());
    Ok(Json(WafResponse::from_lists(lists, state.config.read_only)))
}

pub(crate) fn extract_forwarded_proto(
    headers: &HeaderMap,
    connect_ip: Option<std::net::IpAddr>,
    is_tls: bool,
) -> &'static str {
    if connect_ip.is_some_and(|ip| ip.is_loopback())
        && let Some(proto) = headers
            .get("x-forwarded-proto")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(',').next())
            .map(str::trim)
    {
        if proto.eq_ignore_ascii_case("https") {
            return "https";
        }
        if proto.eq_ignore_ascii_case("http") {
            return "http";
        }
    }
    if is_tls { "https" } else { "http" }
}

pub(crate) fn extract_forwarded_host(
    headers: &HeaderMap,
    connect_ip: Option<std::net::IpAddr>,
    fallback_port: u16,
) -> String {
    if connect_ip.is_some_and(|ip| ip.is_loopback())
        && let Some(xfh) = headers
            .get("x-forwarded-host")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(',').next())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        return xfh.to_owned();
    }
    headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("127.0.0.1:{fallback_port}"))
}

async fn handle_mediabase(
    State(state): State<AppState>,
    peer_ip: Option<axum::Extension<crate::auth::PeerIp>>,
    is_tls: Option<axum::Extension<crate::tls::TlsConnection>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let base = playlist::media_base_url(
        &headers,
        peer_ip.and_then(|p| p.0.0),
        is_tls.is_some(),
        state.config.port,
    );

    let mut out_headers = HeaderMap::new();
    out_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    (StatusCode::OK, out_headers, Json(json!({ "base": base })))
}

#[derive(Deserialize)]
struct CacheReq {
    #[serde(default)]
    action: String,
    #[serde(default)]
    hash: String,
}

async fn handle_cache(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<impl IntoResponse, AppError> {
    let req: CacheReq = serde_json::from_slice(&body)
        .map_err(|err| AppError::bad_request(format!("invalid cache JSON: {err}")))?;

    match req.action.as_str() {
        "get" => {
            if req.hash.trim().is_empty() {
                return Err(AppError::bad_request("hash is empty"));
            }
            match state.engine.cache_state(&req.hash) {
                None => Ok(StatusCode::NOT_FOUND.into_response()),
                Some(None) => Ok(Json(json!({})).into_response()),
                Some(Some(cache_state)) => Ok(Json(cache_state).into_response()),
            }
        }
        "" => Err(AppError::bad_request("action is empty")),
        other => Err(AppError::bad_request(format!("unknown action: {other:?}"))),
    }
}

async fn ffprobe_status() -> Json<Value> {
    Json(json!({ "available": false }))
}

async fn gst_settings() -> Json<Value> {
    Json(json!({ "built_in": false }))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use tempfile::TempDir;
    use tokio::net::TcpListener;

    use super::*;
    use crate::state::AppConfig;

    async fn spawn_test_server(
        read_only: bool,
        accs: Option<HashMap<String, String>>,
    ) -> (
        String,
        TempDir,
        tokio::sync::watch::Receiver<crate::state::ShutdownAction>,
    ) {
        crate::init_crypto_provider();
        let dir = TempDir::new().expect("temp dir");
        let http_auth = if let Some(accounts) = accs {
            let accs_path = dir.path().join("accs.db");
            std::fs::write(
                &accs_path,
                serde_json::to_vec(&accounts).expect("serialize accs.db"),
            )
            .expect("write accs.db");
            true
        } else {
            false
        };

        let (state, rx) = AppState::initialize(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth,
            read_only,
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
        .expect("init state");

        let app = build_router(state);
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });
        (format!("http://{addr}"), dir, rx)
    }

    #[tokio::test]
    async fn echo_returns_server_version() {
        let (base, _dir, _rx) = spawn_test_server(false, None).await;
        let client = reqwest::Client::new();
        let resp = client
            .get(format!("{base}/echo"))
            .send()
            .await
            .expect("GET /echo");
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.text().await.expect("body");
        assert_eq!(body, SERVER_VERSION);
        assert!(body.starts_with("MatriX."));

        // Disabling TorrServeCompat switches /echo to NATIVE_SERVER_VERSION immediately.
        let set_off = client
            .post(format!("{base}/settings"))
            .json(&json!({ "action": "set", "sets": { "TorrServeCompat": false } }))
            .send()
            .await
            .expect("disable TorrServeCompat");
        assert_eq!(set_off.status(), StatusCode::OK);
        let native = client
            .get(format!("{base}/echo"))
            .send()
            .await
            .expect("GET /echo native")
            .text()
            .await
            .expect("native body");
        assert_eq!(native, NATIVE_SERVER_VERSION);
    }

    #[tokio::test]
    async fn kodi_torrserve_plugin_api_compatibility() {
        let (base, _dir, _rx) = spawn_test_server(false, None).await;
        let client = reqwest::Client::new();

        // /viewed with empty hash returns [] cleanly (makeFileListM calls this before /torrents)
        let viewed = client
            .post(format!("{base}/viewed"))
            .json(&json!({ "action": "list", "hash": "" }))
            .send()
            .await
            .expect("viewed empty hash");
        assert_eq!(viewed.status(), StatusCode::OK);
        assert_eq!(viewed.json::<Value>().await.expect("json"), json!([]));

        // /torrents list works cleanly
        let list = client
            .post(format!("{base}/torrents"))
            .json(&json!({ "action": "list" }))
            .send()
            .await
            .expect("torrents list");
        assert_eq!(list.status(), StatusCode::OK);
        assert_eq!(list.json::<Value>().await.expect("json"), json!([]));

        // Mixed-case Go field aliases ("Link", "Hash") & null string values ("poster": null)
        // must not fail serde validation (sent verbatim by plugin.video.torrserve).
        let bad_add = client
            .post(format!("{base}/torrents"))
            .json(&json!({
                "action": "add",
                "Link": "",
                "poster": null,
                "title": null,
                "save_to_db": true
            }))
            .send()
            .await
            .expect("torrents mixed case add");
        assert_eq!(bad_add.status(), StatusCode::BAD_REQUEST);
        assert!(bad_add.text().await.expect("err").contains("link is empty"));

        let drop_res = client
            .post(format!("{base}/torrents"))
            .json(&json!({ "action": "drop", "Hash": "08ada5a7a6183aae1e09d831df6748d566095a10" }))
            .send()
            .await
            .expect("torrents drop Hash");
        assert_eq!(drop_res.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn shutdown_respects_read_only_mode() {
        let (base_ro, _dir_ro, rx_ro) = spawn_test_server(true, None).await;
        for path in ["/shutdown", "/shutdown/user"] {
            let resp = reqwest::get(format!("{base_ro}{path}"))
                .await
                .expect("GET /shutdown in rdb");
            assert_eq!(resp.status(), StatusCode::FORBIDDEN, "path={path}");
            assert_eq!(*rx_ro.borrow(), crate::state::ShutdownAction::None);
        }

        let (base_rw, _dir_rw, mut rx_rw) = spawn_test_server(false, None).await;
        let resp_ok = reqwest::get(format!("{base_rw}/shutdown/user"))
            .await
            .expect("GET /shutdown/user");
        assert_eq!(resp_ok.status(), StatusCode::OK);
        tokio::time::timeout(Duration::from_secs(3), rx_rw.changed())
            .await
            .expect("shutdown signal timeout")
            .expect("watch channel open");
        assert_eq!(*rx_rw.borrow(), crate::state::ShutdownAction::Stop);
    }

    #[tokio::test]
    async fn settings_get_set_def_and_validation() {
        let (base, _dir, _rx) = spawn_test_server(false, None).await;
        let client = reqwest::Client::new();

        // Missing sets on "set" -> 400 JSON error
        let bad = client
            .post(format!("{base}/settings"))
            .json(&json!({ "action": "set" }))
            .send()
            .await
            .expect("bad set");
        assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
        let bad_json: Value = bad.json().await.expect("json");
        assert!(bad_json.get("error").is_some());

        // Set partial BTSets
        let set_resp = client
            .post(format!("{base}/settings"))
            .json(&json!({
                "action": "set",
                "sets": { "CacheSize": 67108864, "TrackTimecode": true }
            }))
            .send()
            .await
            .expect("set");
        assert_eq!(set_resp.status(), StatusCode::OK);

        let get_resp: BTSets = client
            .post(format!("{base}/settings"))
            .json(&json!({ "action": "get" }))
            .send()
            .await
            .expect("get")
            .json()
            .await
            .expect("parse BTSets");
        assert_eq!(get_resp.cache_size, 67_108_864);
        assert!(get_resp.track_timecode);

        // Reset to defaults
        let def_resp = client
            .post(format!("{base}/settings"))
            .json(&json!({ "action": "def" }))
            .send()
            .await
            .expect("def");
        assert_eq!(def_resp.status(), StatusCode::OK);

        let after_def: BTSets = client
            .post(format!("{base}/settings"))
            .json(&json!({ "action": "get" }))
            .send()
            .await
            .expect("get after def")
            .json()
            .await
            .expect("parse BTSets");
        assert!(!after_def.track_timecode);
    }

    #[tokio::test]
    async fn viewed_set_list_and_rem() {
        let (base, _dir, _rx) = spawn_test_server(false, None).await;
        let client = reqwest::Client::new();
        let hash = "08ada5a7a6183aae1e09d831df6748d566095a10";

        let set_resp = client
            .post(format!("{base}/viewed"))
            .json(&json!({ "action": "set", "hash": hash, "file_index": 1, "timecode": 15.5 }))
            .send()
            .await
            .expect("viewed set");
        assert_eq!(set_resp.status(), StatusCode::OK);

        let list: Vec<Viewed> = client
            .post(format!("{base}/viewed"))
            .json(&json!({ "action": "list", "hash": hash }))
            .send()
            .await
            .expect("viewed list")
            .json()
            .await
            .expect("parse viewed");
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].file_index, 1);

        let rem = client
            .post(format!("{base}/viewed"))
            .json(&json!({ "action": "rem", "hash": hash, "file_index": -1 }))
            .send()
            .await
            .expect("viewed rem");
        assert_eq!(rem.status(), StatusCode::OK);

        let empty_list: Vec<Viewed> = client
            .post(format!("{base}/viewed"))
            .json(&json!({ "action": "list", "hash": hash }))
            .send()
            .await
            .expect("viewed list empty")
            .json()
            .await
            .expect("parse viewed");
        assert!(empty_list.is_empty());
    }

    #[tokio::test]
    async fn basic_auth_protects_api_while_allowing_echo() {
        let mut accs = HashMap::new();
        accs.insert("tsuser".to_owned(), "tspass".to_owned());
        let (base, _dir, _rx) = spawn_test_server(false, Some(accs)).await;
        let client = reqwest::Client::new();

        // /echo stays public
        let echo_resp = client
            .get(format!("{base}/echo"))
            .send()
            .await
            .expect("echo");
        assert_eq!(echo_resp.status(), StatusCode::OK);

        // /settings without creds -> 401 + WWW-Authenticate
        let unauth = client
            .post(format!("{base}/settings"))
            .json(&json!({ "action": "get" }))
            .send()
            .await
            .expect("unauth settings");
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            unauth
                .headers()
                .get(header::WWW_AUTHENTICATE)
                .and_then(|v| v.to_str().ok()),
            Some("Basic realm=Authorization Required")
        );

        // /settings with valid creds -> 200
        let auth_hdr = format!("Basic {}", STANDARD.encode(b"tsuser:tspass"));
        let authed = client
            .post(format!("{base}/settings"))
            .header(header::AUTHORIZATION, auth_hdr)
            .json(&json!({ "action": "get" }))
            .send()
            .await
            .expect("authed settings");
        assert_eq!(authed.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn cache_endpoint_handles_validation_and_unknown_hash() {
        let (base, _dir, _rx) = spawn_test_server(false, None).await;
        let client = reqwest::Client::new();

        let bad = client
            .post(format!("{base}/cache"))
            .json(&json!({ "action": "get", "hash": "" }))
            .send()
            .await
            .expect("empty hash");
        assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

        let missing = client
            .post(format!("{base}/cache"))
            .json(&json!({
                "action": "get",
                "hash": "08ada5a7a6183aae1e09d831df6748d566095a10"
            }))
            .send()
            .await
            .expect("missing hash");
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);

        let unknown_act = client
            .post(format!("{base}/cache"))
            .json(&json!({ "action": "bogus", "hash": "abc" }))
            .send()
            .await
            .expect("unknown cache action");
        assert_eq!(unknown_act.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn misc_settings_waf_mediabase_speedtest_and_playlist_routes() {
        let (base, _dir, _rx) = spawn_test_server(false, None).await;
        let client = reqwest::Client::new();

        // /tmdb/settings, /ffp/status, /gst/settings, /mediabase
        let tmdb: Value = client
            .get(format!("{base}/tmdb/settings"))
            .send()
            .await
            .expect("tmdb")
            .json()
            .await
            .expect("json");
        assert!(tmdb.get("APIKey").is_some());

        let ffp_status: Value = client
            .get(format!("{base}/ffp/status"))
            .send()
            .await
            .expect("ffp")
            .json()
            .await
            .expect("json");
        assert_eq!(ffp_status["available"], false);

        let gst: Value = client
            .get(format!("{base}/gst/settings"))
            .send()
            .await
            .expect("gst")
            .json()
            .await
            .expect("json");
        assert_eq!(gst["built_in"], false);

        let mediabase: Value = client
            .get(format!("{base}/mediabase"))
            .header("x-forwarded-proto", "https")
            .header(header::HOST, "media.local:8443")
            .send()
            .await
            .expect("mediabase")
            .json()
            .await
            .expect("json");
        assert_eq!(mediabase["base"], "https://media.local:8443");

        // /storage/settings JSON + urlencoded + validation
        let sp_get: Value = client
            .get(format!("{base}/storage/settings"))
            .send()
            .await
            .expect("get storage")
            .json()
            .await
            .expect("json");
        assert_eq!(sp_get["settings"], "json");

        let sp_json = client
            .post(format!("{base}/storage/settings"))
            .json(&json!({ "settings": "json", "viewed": "json" }))
            .send()
            .await
            .expect("post storage json");
        assert_eq!(sp_json.status(), StatusCode::OK);

        let sp_form = client
            .post(format!("{base}/storage/settings"))
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body("settings=bbolt&viewed=bbolt")
            .send()
            .await
            .expect("post storage form");
        assert_eq!(sp_form.status(), StatusCode::OK);

        let sp_bad = client
            .post(format!("{base}/storage/settings"))
            .json(&json!({ "settings": "sqlite" }))
            .send()
            .await
            .expect("post storage invalid");
        assert_eq!(sp_bad.status(), StatusCode::BAD_REQUEST);

        // /waf GET & POST
        let waf_resp = client
            .post(format!("{base}/waf"))
            .json(&json!({
                "whitelist": "127.0.0.1",
                "blacklist": "",
                "referers": "example.com"
            }))
            .send()
            .await
            .expect("post waf");
        assert_eq!(waf_resp.status(), StatusCode::OK);
        let waf_body: Value = client
            .get(format!("{base}/waf"))
            .send()
            .await
            .expect("get waf")
            .json()
            .await
            .expect("json");
        assert_eq!(waf_body["ip_enabled"], true);
        assert_eq!(waf_body["referer_enabled"], true);

        // /stat, /magnets, /playlistall/all.m3u, /ffp/{hash}/{id}, /subs/{hash}/{id}
        let stat_resp = client
            .get(format!("{base}/stat"))
            .send()
            .await
            .expect("stat");
        assert_eq!(stat_resp.status(), StatusCode::OK);
        assert!(
            stat_resp
                .text()
                .await
                .expect("text")
                .contains("torrserver-rs")
        );

        let mag_resp = client
            .get(format!("{base}/magnets"))
            .send()
            .await
            .expect("magnets");
        assert_eq!(mag_resp.status(), StatusCode::OK);
        assert!(mag_resp.text().await.expect("html").contains("<div>"));

        let pl_all = client
            .get(format!("{base}/playlistall/all.m3u"))
            .send()
            .await
            .expect("playlistall");
        assert_eq!(pl_all.status(), StatusCode::OK);
        assert!(pl_all.text().await.expect("m3u").starts_with("#EXTM3U"));

        let pl_missing = client
            .get(format!(
                "{base}/playlist?hash=08ada5a7a6183aae1e09d831df6748d566095a10"
            ))
            .send()
            .await
            .expect("missing playlist");
        assert_eq!(pl_missing.status(), StatusCode::NOT_FOUND);

        let ffp_missing = client
            .get(format!(
                "{base}/ffp/08ada5a7a6183aae1e09d831df6748d566095a10/1"
            ))
            .send()
            .await
            .expect("ffp missing");
        assert_eq!(ffp_missing.status(), StatusCode::NOT_FOUND);

        let subs_missing = client
            .get(format!(
                "{base}/subs/08ada5a7a6183aae1e09d831df6748d566095a10/1"
            ))
            .send()
            .await
            .expect("subs missing");
        assert_eq!(subs_missing.status(), StatusCode::NOT_FOUND);

        // /download/{size} HEAD + Range + 416 + invalid
        let dl_head = client
            .head(format!("{base}/download/1"))
            .send()
            .await
            .expect("head dl");
        assert_eq!(dl_head.status(), StatusCode::OK);
        assert_eq!(
            dl_head
                .headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok()),
            Some("1048576")
        );

        let dl_range = client
            .get(format!("{base}/download/1"))
            .header(header::RANGE, "bytes=0-15")
            .send()
            .await
            .expect("get dl range");
        assert_eq!(dl_range.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(dl_range.bytes().await.expect("bytes").len(), 16);

        let dl_416 = client
            .get(format!("{base}/download/1"))
            .header(header::RANGE, "bytes=9999999-")
            .send()
            .await
            .expect("get dl 416");
        assert_eq!(dl_416.status(), StatusCode::RANGE_NOT_SATISFIABLE);

        let dl_bad = client
            .get(format!("{base}/download/abc"))
            .send()
            .await
            .expect("get dl bad");
        assert_eq!(dl_bad.status(), StatusCode::BAD_REQUEST);

        // AppError constructors
        let e1 = AppError::not_found("missing");
        assert_eq!(e1.status, StatusCode::NOT_FOUND);
        let e2 = AppError::not_implemented("/x");
        assert_eq!(e2.status, StatusCode::NOT_IMPLEMENTED);
        let e3: AppError = anyhow::anyhow!("boom").into();
        assert_eq!(e3.status, StatusCode::INTERNAL_SERVER_ERROR);
        let _ = AppError::internal("err").into_response();
    }

    #[tokio::test]
    async fn read_only_blocks_mutations_and_settings_validation() {
        let (base, _dir, _rx) = spawn_test_server(true, None).await;
        let client = reqwest::Client::new();

        for (path, body) in [
            ("/settings", json!({ "action": "def" })),
            (
                "/viewed",
                json!({ "action": "set", "hash": "abc", "file_index": 1 }),
            ),
            (
                "/viewed",
                json!({ "action": "rem", "hash": "abc", "file_index": 1 }),
            ),
            ("/storage/settings", json!({ "settings": "json" })),
            (
                "/waf",
                json!({ "whitelist": "", "blacklist": "", "referers": "" }),
            ),
        ] {
            let r = client
                .post(format!("{base}{path}"))
                .json(&body)
                .send()
                .await
                .expect("ro mutation");
            assert_eq!(r.status(), StatusCode::FORBIDDEN, "path={path}");
        }

        for (path, body) in [
            ("/settings", json!({ "action": "" })),
            ("/settings", json!({ "action": "nope" })),
            ("/viewed", json!({ "action": "" })),
            ("/viewed", json!({ "action": "nope" })),
            ("/viewed", json!({ "action": "set", "hash": "" })),
            ("/viewed", json!({ "action": "rem", "hash": "" })),
        ] {
            let r = client
                .post(format!("{base}{path}"))
                .json(&body)
                .send()
                .await
                .expect("bad req");
            assert_eq!(r.status(), StatusCode::BAD_REQUEST, "path={path}");
        }

        // Read-only blocks /db/import.
        let ro_import = client
            .post(format!("{base}/db/import"))
            .header(
                header::CONTENT_TYPE,
                "multipart/form-data; boundary=----B",
            )
            .body("------B\r\nContent-Disposition: form-data; name=\"file\"; filename=\"config.db\"\r\n\r\nhi\r\n------B--\r\n")
            .send()
            .await
            .expect("ro import");
        assert_eq!(ro_import.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn network_status_and_poster_search_endpoints_respond() {
        let (base, _dir, _rx) = spawn_test_server(false, None).await;
        let client = reqwest::Client::new();

        let net: Value = client
            .get(format!("{base}/network/status"))
            .send()
            .await
            .expect("network status")
            .json()
            .await
            .expect("network status json");
        assert_eq!(net["upnp_enabled"], true);
        assert_eq!(net["incoming_connections"], 0);

        let empty_posters: Value = client
            .get(format!("{base}/poster/search?q="))
            .send()
            .await
            .expect("poster search")
            .json()
            .await
            .expect("poster search json");
        assert_eq!(empty_posters["results"], json!([]));

        let long_q = "a".repeat(257);
        let long_resp = client
            .get(format!("{base}/poster/search?q={long_q}"))
            .send()
            .await
            .expect("poster search > 256");
        assert_eq!(long_resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn cors_preflight_form_decoding_mediabase_and_db_import_validation() {
        let (base, _dir, _rx) = spawn_test_server(false, None).await;
        let client = reqwest::Client::new();

        // CORS preflight allowing Range + exposing Content-Range / Accept-Ranges
        let preflight = client
            .request(Method::OPTIONS, format!("{base}/stream"))
            .header(header::ORIGIN, "http://example.com")
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
            .header(header::ACCESS_CONTROL_REQUEST_HEADERS, "range,if-range")
            .send()
            .await
            .expect("cors preflight");
        assert!(preflight.status().is_success());
        let allow_hdrs = preflight
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        assert!(allow_hdrs.contains("range"));
        assert!(allow_hdrs.contains("if-range"));

        let get_echo = client
            .get(format!("{base}/echo"))
            .header(header::ORIGIN, "http://example.com")
            .send()
            .await
            .expect("cors echo");
        let expose_hdrs = get_echo
            .headers()
            .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        assert!(expose_hdrs.contains("content-range"));
        assert!(expose_hdrs.contains("accept-ranges"));

        // url_form_pairs percent-decoding + '+' space handling
        let decoded = url_form_pairs(b"settings=%62bolt&viewed=hello+world");
        assert_eq!(
            decoded,
            vec![
                ("settings".to_owned(), "bbolt".to_owned()),
                ("viewed".to_owned(), "hello world".to_owned()),
            ]
        );
        let form_resp = client
            .post(format!("{base}/storage/settings"))
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body("settings=%62bolt&viewed=json")
            .send()
            .await
            .expect("storage form");
        assert_eq!(form_resp.status(), StatusCode::OK);

        // X-Forwarded-Host / X-Forwarded-Proto trust: only allowed from loopback peers.
        let mut xf_headers = HeaderMap::new();
        xf_headers.insert("x-forwarded-proto", HeaderValue::from_static("https"));
        xf_headers.insert(
            "x-forwarded-host",
            HeaderValue::from_static("evil.proxy.test:8443"),
        );
        xf_headers.insert(header::HOST, HeaderValue::from_static("real.host:8090"));
        assert_eq!(
            extract_forwarded_proto(&xf_headers, Some("203.0.113.5".parse().unwrap()), false),
            "http"
        );
        assert_eq!(
            extract_forwarded_host(&xf_headers, Some("203.0.113.5".parse().unwrap()), 8090),
            "real.host:8090"
        );
        assert_eq!(
            extract_forwarded_proto(&xf_headers, Some("127.0.0.1".parse().unwrap()), false),
            "https"
        );
        assert_eq!(
            extract_forwarded_proto(
                &HeaderMap::new(),
                Some("203.0.113.5".parse().unwrap()),
                true
            ),
            "https"
        );
        assert_eq!(
            extract_forwarded_host(&xf_headers, Some("127.0.0.1".parse().unwrap()), 8090),
            "evil.proxy.test:8443"
        );

        let mb: Value = client
            .get(format!("{base}/mediabase"))
            .header("x-forwarded-proto", "https, http")
            .header("x-forwarded-host", "proxy.example.com:8443, internal:8090")
            .header(header::HOST, "ignored:8090")
            .send()
            .await
            .expect("mediabase")
            .json()
            .await
            .expect("mediabase json");
        assert_eq!(mb["base"], "https://proxy.example.com:8443");

        // Invalid bbolt payload rejected cleanly
        let bad_import = client
            .post(format!("{base}/db/import"))
            .header(
                header::CONTENT_TYPE,
                "multipart/form-data; boundary=----BAD",
            )
            .body("------BAD\r\nContent-Disposition: form-data; name=\"file\"; filename=\"bad.db\"\r\n\r\nnot-a-bbolt-file\r\n------BAD--\r\n")
            .send()
            .await
            .expect("bad import");
        assert_eq!(bad_import.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn subs_missing_torrent_auth_and_searchwa_parity() {
        let client = reqwest::Client::new();
        let (noauth_base, _dir1, _rx1) = spawn_test_server(false, None).await;
        let sub_404 = client
            .get(format!(
                "{noauth_base}/subs/08ada5a7a6183aae1e09d831df6748d566095a10/1"
            ))
            .send()
            .await
            .expect("subs noauth");
        assert_eq!(sub_404.status(), StatusCode::NOT_FOUND);

        let mut accs = HashMap::new();
        accs.insert("u".to_owned(), "p".to_owned());
        let (auth_base, _dir2, _rx2) = spawn_test_server(false, Some(accs.clone())).await;
        let sub_401 = client
            .get(format!(
                "{auth_base}/subs/08ada5a7a6183aae1e09d831df6748d566095a10/1"
            ))
            .send()
            .await
            .expect("subs auth");
        assert_eq!(sub_401.status(), StatusCode::UNAUTHORIZED);

        let search_locked = client
            .get(format!("{auth_base}/poster/search?q=test"))
            .send()
            .await
            .expect("poster search locked");
        assert_eq!(search_locked.status(), StatusCode::UNAUTHORIZED);

        // --searchwa bypasses auth on /poster/search (validation triggers 400 before external lookup).
        let dir3 = TempDir::new().expect("temp dir");
        std::fs::write(
            dir3.path().join("accs.db"),
            serde_json::to_vec(&accs).expect("accs"),
        )
        .expect("write accs");
        let (state_wa, _rx3) = AppState::initialize(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir3.path().to_path_buf(),
            http_auth: true,
            read_only: false,
            search_without_auth: true,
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
        .expect("state");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                build_router(state_wa)
                    .into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });
        // L7: oversized query fails 400 BEFORE consuming --searchwa rate-limit quota.
        let huge_q = "x".repeat(300);
        let search_wa = client
            .get(format!("http://{addr}/poster/search?q={huge_q}"))
            .send()
            .await
            .expect("poster search --searchwa");
        assert_eq!(search_wa.status(), StatusCode::BAD_REQUEST);

        // /playlist must fail-closed with 401 when --httpauth is enabled, even for unknown hash.
        let playlist_401 = client
            .get(format!(
                "http://{addr}/playlist?hash=08ada5a7a6183aae1e09d831df6748d566095a10"
            ))
            .send()
            .await
            .expect("playlist unauth");
        assert_eq!(playlist_401.status(), StatusCode::UNAUTHORIZED);

        // --searchwa enforces 20 req/min rate limit on valid queries (q="" returns 200 [] without network).
        for _ in 0..20 {
            let r = client
                .get(format!("http://{addr}/poster/search?q="))
                .send()
                .await
                .expect("poster search within limit");
            assert_eq!(r.status(), StatusCode::OK);
        }
        let limited = client
            .get(format!("http://{addr}/poster/search?q="))
            .send()
            .await
            .expect("poster search rate limited");
        assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);

        // L7: authenticated user bypasses --searchwa IP rate limiter even after IP hits 429.
        let authed = client
            .get(format!("http://{addr}/poster/search?q="))
            .basic_auth("u", Some("p"))
            .send()
            .await
            .expect("authenticated poster search");
        assert_eq!(authed.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn settings_network_change_hot_restarts_engine_while_http_stays_online() {
        crate::init_crypto_provider();
        let dir = TempDir::new().expect("temp dir");
        let (state, _rx) = AppState::initialize(AppConfig {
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
        .expect("init state");
        let _ = state.engine.ensure_session().await.expect("start session");
        let gen_before = state.engine.session_generation();

        let app = build_router(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });

        let client = reqwest::Client::new();
        let mut sets: BTSets = client
            .post(format!("http://{addr}/settings"))
            .json(&json!({ "action": "get" }))
            .send()
            .await
            .expect("get sets")
            .json()
            .await
            .expect("parse sets");
        sets.connections_limit += 3;

        let set_resp = client
            .post(format!("http://{addr}/settings"))
            .json(&json!({ "action": "set", "sets": sets }))
            .send()
            .await
            .expect("set network");
        assert_eq!(set_resp.status(), StatusCode::OK);
        assert_eq!(state.engine.session_generation(), gen_before + 1);

        let echo = client
            .get(format!("http://{addr}/echo"))
            .send()
            .await
            .expect("echo still alive");
        assert_eq!(echo.status(), StatusCode::OK);

        state.engine.stop().await;
    }

    #[tokio::test]
    async fn searchwa_rate_limiter_isolates_proxied_clients_via_xff() {
        crate::init_crypto_provider();
        let dir = TempDir::new().expect("temp dir");
        std::fs::write(dir.path().join("accs.db"), br#"{"u":"p"}"#).expect("write accs");
        let (state, _rx) = AppState::initialize(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: true,
            read_only: false,
            search_without_auth: true,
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
        .expect("state");

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                build_router(state).into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });

        let client = reqwest::Client::new();
        for _ in 0..20 {
            let r = client
                .get(format!("http://{addr}/poster/search?q="))
                .header("x-forwarded-for", "198.51.100.10")
                .send()
                .await
                .expect("client A within limit");
            assert_eq!(r.status(), StatusCode::OK);
        }
        let limited_a = client
            .get(format!("http://{addr}/poster/search?q="))
            .header("x-forwarded-for", "198.51.100.10")
            .send()
            .await
            .expect("client A rate limited");
        assert_eq!(limited_a.status(), StatusCode::TOO_MANY_REQUESTS);

        // M2: client spoofing leftmost XFF cannot bypass rate limit for rightmost 198.51.100.10.
        let spoofed_left = client
            .get(format!("http://{addr}/poster/search?q="))
            .header("x-forwarded-for", "203.0.113.99, 198.51.100.10")
            .send()
            .await
            .expect("client A spoofed left xff");
        assert_eq!(spoofed_left.status(), StatusCode::TOO_MANY_REQUESTS);

        // Second client behind the same loopback proxy gets an independent bucket (rightmost IP).
        let allowed_b = client
            .get(format!("http://{addr}/poster/search?q="))
            .header("x-forwarded-for", "198.51.100.10, 198.51.100.20")
            .send()
            .await
            .expect("client B allowed");
        assert_eq!(allowed_b.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn settings_set_invalid_torrents_save_path_does_not_persist_to_db_or_state() {
        crate::init_crypto_provider();
        let dir = TempDir::new().expect("temp dir");
        let file_not_dir = dir.path().join("regular_file_not_dir");
        std::fs::write(&file_not_dir, b"blocking-file").expect("write regular file");

        let (state, _rx) = AppState::initialize(AppConfig {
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
        .expect("init state");
        let _ = state.engine.ensure_session().await.expect("start session");

        let app = build_router(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });

        let client = reqwest::Client::new();
        let initial: BTSets = state.settings.read().clone();
        assert!(!initial.use_disk);

        let mut invalid = initial.clone();
        invalid.use_disk = true;
        invalid.torrents_save_path = file_not_dir.to_string_lossy().into_owned();
        invalid.connections_limit += 5;

        let resp = client
            .post(format!("http://{addr}/settings"))
            .json(&json!({ "action": "set", "sets": invalid }))
            .send()
            .await
            .expect("post invalid settings");
        assert_ne!(resp.status(), StatusCode::OK);

        // Neither redb nor in-memory AppState / TorrEngine settings may reflect the rejected config.
        let persisted = state.db.load_btsets().expect("load_btsets");
        assert!(!persisted.use_disk);
        assert_eq!(persisted.connections_limit, initial.connections_limit);
        let runtime_sets = state.settings.read().clone();
        assert!(!runtime_sets.use_disk);
        assert_eq!(runtime_sets.connections_limit, initial.connections_limit);

        state.engine.stop().await;
    }

    #[tokio::test]
    async fn auth_rate_limiter_blocks_after_10_failures_without_counting_missing_auth_probes() {
        crate::init_crypto_provider();
        let mut accs = HashMap::new();
        accs.insert("admin".to_owned(), "secret123".to_owned());
        let (base, _dir, _rx) = spawn_test_server(false, Some(accs)).await;
        let client = reqwest::Client::new();

        // Missing Authorization probes (browser/Kodi/VLC) must return 401 and never trigger lockout.
        for _ in 0..15 {
            let probe = client
                .post(format!("{base}/settings"))
                .json(&json!({ "action": "get" }))
                .send()
                .await
                .expect("probe");
            assert_eq!(probe.status(), StatusCode::UNAUTHORIZED);
            assert!(probe.headers().contains_key(header::WWW_AUTHENTICATE));
        }

        // 10 invalid credential attempts return 401, then #11 locks out with 429 + Retry-After (no WWW-Authenticate).
        for _ in 0..10 {
            let bad = client
                .post(format!("{base}/settings"))
                .basic_auth("admin", Some("wrongpass"))
                .json(&json!({ "action": "get" }))
                .send()
                .await
                .expect("bad login");
            assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);
        }

        let locked = client
            .post(format!("{base}/settings"))
            .basic_auth("admin", Some("secret123"))
            .json(&json!({ "action": "get" }))
            .send()
            .await
            .expect("locked out");
        assert_eq!(locked.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(locked.headers().contains_key(header::RETRY_AFTER));
        assert!(!locked.headers().contains_key(header::WWW_AUTHENTICATE));

        // /echo remains reachable even when IP is locked out.
        let echo_ok = client
            .get(format!("{base}/echo"))
            .send()
            .await
            .expect("echo");
        assert_eq!(echo_ok.status(), StatusCode::OK);

        // Different client IP via X-Forwarded-For authenticates normally.
        let other_ip_ok = client
            .post(format!("{base}/settings"))
            .header("x-forwarded-for", "198.51.100.42")
            .basic_auth("admin", Some("secret123"))
            .json(&json!({ "action": "get" }))
            .send()
            .await
            .expect("other IP login");
        assert_eq!(other_ip_ok.status(), StatusCode::OK);

        // Valid login resets failure counter on a third IP.
        for _ in 0..9 {
            let r = client
                .post(format!("{base}/settings"))
                .header("x-forwarded-for", "198.51.100.77")
                .basic_auth("admin", Some("bad"))
                .json(&json!({ "action": "get" }))
                .send()
                .await
                .expect("pre-reset bad");
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
        }
        let reset_ok = client
            .post(format!("{base}/settings"))
            .header("x-forwarded-for", "198.51.100.77")
            .basic_auth("admin", Some("secret123"))
            .json(&json!({ "action": "get" }))
            .send()
            .await
            .expect("reset login");
        assert_eq!(reset_ok.status(), StatusCode::OK);
        for _ in 0..9 {
            let r = client
                .post(format!("{base}/settings"))
                .header("x-forwarded-for", "198.51.100.77")
                .basic_auth("admin", Some("bad"))
                .json(&json!({ "action": "get" }))
                .send()
                .await
                .expect("post-reset bad");
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
        }
    }

    #[tokio::test]
    async fn auth_accounts_api_crud_hot_reload_and_last_account_guard() {
        crate::init_crypto_provider();
        let mut accs = HashMap::new();
        accs.insert("admin".to_owned(), "secret123".to_owned());
        let (base, dir, _rx) = spawn_test_server(false, Some(accs)).await;
        let client = reqwest::Client::new();

        // GET /auth/accounts never leaks passwords and returns current_user + sorted users.
        let list_resp = client
            .get(format!("{base}/auth/accounts"))
            .basic_auth("admin", Some("secret123"))
            .send()
            .await
            .expect("get accounts");
        assert_eq!(list_resp.status(), StatusCode::OK);
        let raw_body = list_resp.text().await.expect("body text");
        assert!(!raw_body.contains("secret123"));
        let parsed: Value = serde_json::from_str(&raw_body).expect("json");
        assert_eq!(parsed["enabled"], true);
        assert_eq!(parsed["current_user"], "admin");
        assert_eq!(parsed["users"], json!(["admin"]));

        // Add user `bob` -> authenticates immediately without server restart.
        let add_bob = client
            .post(format!("{base}/auth/accounts"))
            .basic_auth("admin", Some("secret123"))
            .json(&json!({ "action": "set", "username": "bob", "password": "pass1234" }))
            .send()
            .await
            .expect("add bob");
        assert_eq!(add_bob.status(), StatusCode::OK);
        let bob_ok = client
            .get(format!("{base}/auth/accounts"))
            .basic_auth("bob", Some("pass1234"))
            .send()
            .await
            .expect("bob auth");
        assert_eq!(bob_ok.status(), StatusCode::OK);

        // Update password for `bob` -> old fails, new succeeds.
        let upd_bob = client
            .post(format!("{base}/auth/accounts"))
            .basic_auth("admin", Some("secret123"))
            .json(&json!({ "action": "set", "username": "bob", "password": "newpass5678" }))
            .send()
            .await
            .expect("update bob");
        assert_eq!(upd_bob.status(), StatusCode::OK);
        let old_fail = client
            .get(format!("{base}/auth/accounts"))
            .basic_auth("bob", Some("pass1234"))
            .send()
            .await
            .expect("bob old fail");
        assert_eq!(old_fail.status(), StatusCode::UNAUTHORIZED);
        let new_ok = client
            .get(format!("{base}/auth/accounts"))
            .basic_auth("bob", Some("newpass5678"))
            .send()
            .await
            .expect("bob new ok");
        assert_eq!(new_ok.status(), StatusCode::OK);

        // Remove `admin`, then verify removing last account `bob` is rejected with 400.
        let rem_admin = client
            .post(format!("{base}/auth/accounts"))
            .basic_auth("bob", Some("newpass5678"))
            .json(&json!({ "action": "rem", "username": "admin" }))
            .send()
            .await
            .expect("rem admin");
        assert_eq!(rem_admin.status(), StatusCode::OK);
        let rem_last = client
            .post(format!("{base}/auth/accounts"))
            .basic_auth("bob", Some("newpass5678"))
            .json(&json!({ "action": "rem", "username": "bob" }))
            .send()
            .await
            .expect("rem last");
        assert_eq!(rem_last.status(), StatusCode::BAD_REQUEST);

        // Corrupt accs.db on disk -> reload returns 400 and preserves live in-memory auth.
        std::fs::write(dir.path().join("accs.db"), b"{corrupt json").expect("corrupt accs.db");
        let bad_reload = client
            .post(format!("{base}/auth/accounts"))
            .basic_auth("bob", Some("newpass5678"))
            .json(&json!({ "action": "reload" }))
            .send()
            .await
            .expect("bad reload");
        assert_eq!(bad_reload.status(), StatusCode::BAD_REQUEST);
        let still_authed = client
            .get(format!("{base}/auth/accounts"))
            .basic_auth("bob", Some("newpass5678"))
            .send()
            .await
            .expect("still authed");
        assert_eq!(still_authed.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn built_in_https_tls_serves_endpoints_enforces_waf_and_rejects_invalid_cert() {
        crate::init_crypto_provider();
        const TEST_CERT_PEM: &str = "\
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
        const TEST_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgTXQ0Fi8oI8qimXwx
YsNdbItdWXu8gB6ofob8zV2mlOyhRANCAAQQo4v9kIrxMc2qXV3ZcaaEvFwL1JQa
C7tnNTrvOQyV9GfcCw+L0+3vUNuTScrHcPLxXctwtXHnPOKk8w3+x5su
-----END PRIVATE KEY-----
";

        let dir = TempDir::new().expect("temp dir");
        let cert_path = dir.path().join("cert.pem");
        let key_path = dir.path().join("key.pem");
        std::fs::write(&cert_path, TEST_CERT_PEM).expect("write cert");
        std::fs::write(&key_path, TEST_KEY_PEM).expect("write key");

        let (state, rx) = AppState::initialize(AppConfig {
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
        .expect("init state");
        let app = build_router(state.clone());
        let tls_port = state
            .tls
            .start_for_tests(app, rx, 0, &cert_path, &key_path)
            .await
            .expect("start tls");
        assert!(tls_port > 0);
        let tls_status = state.tls.status();
        assert!(tls_status.enabled);
        assert!(tls_status.active);
        assert_eq!(tls_status.port, tls_port);
        assert!(tls_status.last_error.is_none());

        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .expect("https client");

        let echo_resp = client
            .get(format!("https://127.0.0.1:{tls_port}/echo"))
            .send()
            .await
            .expect("https /echo");
        assert_eq!(echo_resp.status(), StatusCode::OK);

        let settings_resp = client
            .post(format!("https://127.0.0.1:{tls_port}/settings"))
            .json(&json!({ "action": "get" }))
            .send()
            .await
            .expect("https /settings get");
        assert_eq!(settings_resp.status(), StatusCode::OK);
        let initial_sets: BTSets = settings_resp.json().await.expect("parse BTSets");

        let mediabase_resp = client
            .get(format!("https://127.0.0.1:{tls_port}/mediabase"))
            .send()
            .await
            .expect("https /mediabase");
        assert_eq!(mediabase_resp.status(), StatusCode::OK);
        let mb_json: Value = mediabase_resp.json().await.expect("mediabase json");
        assert!(
            mb_json["base"]
                .as_str()
                .is_some_and(|s| s.starts_with("https://")),
            "expected https base over TLS, got {mb_json:?}"
        );

        // Enforce WAF over HTTPS (proves ConnectInfo<SocketAddr> is injected on TLS requests).
        *state.waf.write() = crate::auth::CompiledWaf::from_lists(WafLists {
            whitelist: "10.0.0.1".to_owned(),
            blacklist: String::new(),
            referers: String::new(),
        });
        let waf_blocked = client
            .post(format!("https://127.0.0.1:{tls_port}/settings"))
            .json(&json!({ "action": "get" }))
            .send()
            .await
            .expect("waf over tls");
        assert_eq!(waf_blocked.status(), StatusCode::FORBIDDEN);
        *state.waf.write() = crate::auth::CompiledWaf::default();

        // Invalid cert path via POST /settings returns 400 and preserves redb & live TLS listener.
        let mut bad_sets = initial_sets.clone();
        bad_sets.ssl_port = 8443;
        bad_sets.ssl_cert = dir
            .path()
            .join("missing.pem")
            .to_string_lossy()
            .into_owned();
        bad_sets.ssl_key = key_path.to_string_lossy().into_owned();
        let bad_resp = client
            .post(format!("https://127.0.0.1:{tls_port}/settings"))
            .json(&json!({ "action": "set", "sets": bad_sets }))
            .send()
            .await
            .expect("post bad tls settings");
        assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);

        let persisted = state.db.load_btsets().expect("load btsets");
        assert_eq!(persisted.ssl_port, initial_sets.ssl_port);
        let still_up = client
            .get(format!("https://127.0.0.1:{tls_port}/echo"))
            .send()
            .await
            .expect("tls listener still alive");
        assert_eq!(still_up.status(), StatusCode::OK);

        // POST /tls/reload succeeds with valid cert/key from current settings.
        let mut valid_sets = initial_sets.clone();
        valid_sets.ssl_port = i32::from(tls_port);
        valid_sets.ssl_cert = cert_path.to_string_lossy().into_owned();
        valid_sets.ssl_key = key_path.to_string_lossy().into_owned();
        *state.settings.write() = valid_sets;
        let reload_ok = client
            .post(format!("https://127.0.0.1:{tls_port}/tls/reload"))
            .send()
            .await
            .expect("tls reload");
        assert_eq!(reload_ok.status(), StatusCode::OK);

        // M3: direct built-in HTTPS playlists emit https:// stream links.
        let mut info = Vec::new();
        info.extend_from_slice(
            b"d6:lengthi65536e4:name8:demo.mkv12:piece lengthi16384e6:pieces20:",
        );
        info.extend_from_slice(&[0x11u8; 20]);
        info.push(b'e');
        let mut torrent = Vec::new();
        torrent.extend_from_slice(b"d4:info");
        torrent.extend_from_slice(&info);
        torrent.push(b'e');
        let added = state
            .engine
            .add_torrent_bytes(Bytes::from(torrent), "HTTPS M3U Test", "", "", "", true)
            .await
            .expect("add torrent");

        let single_m3u = client
            .get(format!(
                "https://127.0.0.1:{tls_port}/playlist?hash={}",
                added.hash
            ))
            .send()
            .await
            .expect("https playlist")
            .text()
            .await
            .expect("playlist text");
        assert!(
            single_m3u.contains(&format!("https://127.0.0.1:{tls_port}/stream/")),
            "single playlist over TLS must emit https:// URL, got:\n{single_m3u}"
        );
        assert!(!single_m3u.contains("http://"));

        let all_m3u = client
            .get(format!("https://127.0.0.1:{tls_port}/playlistall/all.m3u"))
            .send()
            .await
            .expect("https playlistall")
            .text()
            .await
            .expect("all.m3u text");
        assert!(
            all_m3u.contains(&format!("https://127.0.0.1:{tls_port}/stream/")),
            "all.m3u over TLS must emit https:// URL, got:\n{all_m3u}"
        );
        assert!(!all_m3u.contains("http://"));

        let stream_m3u = client
            .get(format!(
                "https://127.0.0.1:{tls_port}/stream?link={}&m3u",
                added.hash
            ))
            .send()
            .await
            .expect("https stream m3u")
            .text()
            .await
            .expect("stream m3u text");
        assert!(
            stream_m3u.contains(&format!("https://127.0.0.1:{tls_port}/stream/")),
            "/stream?m3u over TLS must emit https:// URL, got:\n{stream_m3u}"
        );
        assert!(!stream_m3u.contains("http://"));

        state.tls.shutdown().await;
        state.engine.stop().await;
    }

    #[tokio::test]
    async fn ssl_only_and_explicit_sslport_zero_behave_correctly() {
        crate::init_crypto_provider();
        let dir = TempDir::new().expect("temp dir");

        // L3: --ssl --sslport 0 keeps SslPort = 0 (disabled).
        let (state_zero, _rx0) = AppState::initialize(AppConfig {
            port: 8090,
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
            ssl: true,
            ssl_port: Some(0),
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        })
        .expect("init L3 zero");
        assert_eq!(state_zero.settings.read().ssl_port, 0);
        state_zero.engine.stop().await;

        // L3: --ssl with ssl_port: None defaults SslPort to 8091 when DB is 0.
        let dir2 = TempDir::new().expect("temp dir2");
        let (state_def, _rx1) = AppState::initialize(AppConfig {
            port: 8090,
            ips: vec![],
            data_dir: dir2.path().to_path_buf(),
            http_auth: false,
            read_only: false,
            search_without_auth: false,
            max_size: 0,
            web_dir: None,
            torrent_addr: None,
            proxy_url: None,
            torrents_dir: None,
            ssl: true,
            ssl_port: None,
            ssl_cert: None,
            ssl_key: None,
            ssl_ips: vec![],
            ssl_only: false,
            exe_path: None,
            embedded_android: false,
        })
        .expect("init L3 default 8091");
        assert_eq!(state_def.settings.read().ssl_port, 8091);
        state_def.engine.stop().await;

        // M4: --ssl-only validates against SslPort = 0 and rejects disabling TLS in POST /settings.
        let dir3 = TempDir::new().expect("temp dir3");
        let (state_only, _rx2) = AppState::initialize(AppConfig {
            port: 8090,
            ips: vec![],
            data_dir: dir3.path().to_path_buf(),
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
            ssl_ips: vec!["0.0.0.0".to_owned()],
            ssl_only: true,
            exe_path: None,
            embedded_android: false,
        })
        .expect("init M4");
        assert!(
            state_only
                .tls
                .validate_settings(&state_only.settings.read())
                .is_err()
        );
        let app = build_router(state_only.clone());
        let l = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = l.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(
                l,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });
        let client = reqwest::Client::new();
        let mut disable_sets = state_only.settings.read().clone();
        disable_sets.ssl_port = 0;
        let disable_resp = client
            .post(format!("http://{addr}/settings"))
            .json(&json!({ "action": "set", "sets": disable_sets }))
            .send()
            .await
            .expect("disable ssl under ssl-only");
        assert_eq!(disable_resp.status(), StatusCode::BAD_REQUEST);
        state_only.engine.stop().await;
    }

    #[tokio::test]
    async fn unauthenticated_auth_accounts_and_tls_reload_require_loopback() {
        crate::init_crypto_provider();
        let (base, _dir, _rx) = spawn_test_server(false, None).await;
        let client = reqwest::Client::new();

        // Non-loopback caller (simulated via proxy X-Forwarded-For) receives 403 when --httpauth is off.
        let remote_auth = client
            .post(format!("{base}/auth/accounts"))
            .header("x-forwarded-for", "198.51.100.25")
            .json(&json!({ "action": "set", "username": "attacker", "password": "pw1234" }))
            .send()
            .await
            .expect("remote auth");
        assert_eq!(remote_auth.status(), StatusCode::FORBIDDEN);

        let remote_tls = client
            .post(format!("{base}/tls/reload"))
            .header("x-forwarded-for", "198.51.100.25")
            .json(&json!({}))
            .send()
            .await
            .expect("remote tls");
        assert_eq!(remote_tls.status(), StatusCode::FORBIDDEN);

        // Direct loopback caller may configure initial account when --httpauth is off.
        let local_auth = client
            .post(format!("{base}/auth/accounts"))
            .json(&json!({ "action": "set", "username": "localadmin", "password": "pw1234" }))
            .send()
            .await
            .expect("local auth");
        assert_eq!(local_auth.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn restart_endpoint_respects_read_only_auth_loopback_and_triggers_restart() {
        let client = reqwest::Client::new();

        // 1. Read-only mode -> 403
        let (base_ro, _dir_ro, rx_ro) = spawn_test_server(true, None).await;
        let ro_resp = client
            .post(format!("{base_ro}/restart"))
            .send()
            .await
            .expect("POST /restart in rdb");
        assert_eq!(ro_resp.status(), StatusCode::FORBIDDEN);
        assert_eq!(*rx_ro.borrow(), crate::state::ShutdownAction::None);

        // 2. --httpauth disabled + non-loopback X-Forwarded-For -> 403
        let (base_rw, _dir_rw, mut rx_rw) = spawn_test_server(false, None).await;
        let remote_resp = client
            .post(format!("{base_rw}/restart"))
            .header("x-forwarded-for", "198.51.100.25")
            .send()
            .await
            .expect("remote POST /restart");
        assert_eq!(remote_resp.status(), StatusCode::FORBIDDEN);
        assert_eq!(*rx_rw.borrow(), crate::state::ShutdownAction::None);

        // 3. --httpauth enabled without credentials -> 401
        let mut accounts = HashMap::new();
        accounts.insert("admin".to_owned(), "secret".to_owned());
        let (base_auth, _dir_auth, _rx_auth) = spawn_test_server(false, Some(accounts)).await;
        let unauth_resp = client
            .post(format!("{base_auth}/restart"))
            .send()
            .await
            .expect("unauth POST /restart");
        assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);

        // 4. Loopback authorized -> 200 and ShutdownAction::Restart arrives on watch
        let ok_resp = client
            .post(format!("{base_rw}/restart"))
            .send()
            .await
            .expect("POST /restart");
        assert_eq!(ok_resp.status(), StatusCode::OK);
        let body: Value = ok_resp.json().await.expect("json");
        assert_eq!(
            body.get("status").and_then(Value::as_str),
            Some("restarting")
        );

        tokio::time::timeout(Duration::from_secs(3), rx_rw.changed())
            .await
            .expect("restart watch timeout")
            .expect("watch open");
        assert_eq!(*rx_rw.borrow(), crate::state::ShutdownAction::Restart);
    }

    #[tokio::test]
    async fn update_apply_endpoint_respects_read_only_auth_and_loopback() {
        let client = reqwest::Client::new();

        // 1. Read-only mode -> 403
        let (base_ro, _dir_ro, _rx_ro) = spawn_test_server(true, None).await;
        let ro_resp = client
            .post(format!("{base_ro}/update/apply"))
            .send()
            .await
            .expect("POST /update/apply in rdb");
        assert_eq!(ro_resp.status(), StatusCode::FORBIDDEN);

        // 2. --httpauth disabled + non-loopback X-Forwarded-For -> 403
        let (base_rw, _dir_rw, _rx_rw) = spawn_test_server(false, None).await;
        let remote_resp = client
            .post(format!("{base_rw}/update/apply"))
            .header("x-forwarded-for", "198.51.100.25")
            .send()
            .await
            .expect("remote POST /update/apply");
        assert_eq!(remote_resp.status(), StatusCode::FORBIDDEN);

        // 3. --httpauth enabled without credentials -> 401
        let mut accounts = HashMap::new();
        accounts.insert("admin".to_owned(), "secret".to_owned());
        let (base_auth, _dir_auth, _rx_auth) = spawn_test_server(false, Some(accounts)).await;
        let unauth_resp = client
            .post(format!("{base_auth}/update/apply"))
            .send()
            .await
            .expect("unauth POST /update/apply");
        assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn update_check_endpoint_requires_loopback_when_unauthed_and_auth_when_enabled() {
        let client = reqwest::Client::new();

        let (base_rw, _dir_rw, _rx_rw) = spawn_test_server(false, None).await;
        let remote_resp = client
            .get(format!("{base_rw}/update/check?force=1"))
            .header("x-forwarded-for", "198.51.100.25")
            .send()
            .await
            .expect("remote GET /update/check");
        assert_eq!(remote_resp.status(), StatusCode::FORBIDDEN);

        let mut accounts = HashMap::new();
        accounts.insert("admin".to_owned(), "secret".to_owned());
        let (base_auth, _dir_auth, _rx_auth) = spawn_test_server(false, Some(accounts)).await;
        let unauth_resp = client
            .get(format!("{base_auth}/update/check"))
            .send()
            .await
            .expect("unauth GET /update/check");
        assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn embedded_android_restart_shutdown_and_update_behave_safely() {
        crate::init_crypto_provider();
        let dir = TempDir::new().expect("temp dir");
        let (state, mut rx) = AppState::initialize(AppConfig {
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
            embedded_android: true,
        })
        .expect("init embedded state");
        let shutdown_reason = std::sync::Arc::clone(&state.shutdown_reason);

        let app = build_router(state);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });

        let client = reqwest::Client::new();
        let check_resp = client
            .get(format!("http://{addr}/update/check?force=1"))
            .send()
            .await
            .expect("GET /update/check");
        assert_eq!(check_resp.status(), StatusCode::OK);
        let check_body: Value = check_resp.json().await.expect("check json");
        assert_eq!(check_body["can_self_update"], false);
        assert_eq!(check_body["update_available"], false);
        assert_eq!(
            check_body["self_update_reason"],
            crate::updater::EMBEDDED_ANDROID_UPDATE_REASON
        );

        let apply_resp = client
            .post(format!("http://{addr}/update/apply"))
            .send()
            .await
            .expect("POST /update/apply");
        assert_eq!(apply_resp.status(), StatusCode::BAD_REQUEST);

        let restart_resp = client
            .post(format!("http://{addr}/restart"))
            .send()
            .await
            .expect("POST /restart");
        assert_eq!(restart_resp.status(), StatusCode::OK);
        let rbody: Value = restart_resp.json().await.expect("restart json");
        assert_eq!(
            rbody.get("status").and_then(Value::as_str),
            Some("restarted")
        );
        assert_eq!(*rx.borrow(), crate::state::ShutdownAction::None);

        // Embedded /restart must fail cleanly (never return 200) if TLS settings cannot be applied.
        {
            let bad_dir = TempDir::new().expect("bad tls dir");
            let (bad_state, _bad_rx) = AppState::initialize(AppConfig {
                port: 0,
                ips: vec![],
                data_dir: bad_dir.path().to_path_buf(),
                http_auth: false,
                read_only: false,
                search_without_auth: false,
                max_size: 0,
                web_dir: None,
                torrent_addr: None,
                proxy_url: None,
                torrents_dir: None,
                ssl: false,
                ssl_port: Some(8443),
                ssl_cert: Some(bad_dir.path().join("missing-cert.pem")),
                ssl_key: Some(bad_dir.path().join("missing-key.pem")),
                ssl_ips: vec![],
                ssl_only: false,
                exe_path: None,
                embedded_android: true,
            })
            .expect("init bad tls embedded state");
            let bad_app = build_router(bad_state.clone());
            let bad_l = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let bad_addr = bad_l.local_addr().expect("addr");
            tokio::spawn(async move {
                let _ = axum::serve(
                    bad_l,
                    bad_app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
                )
                .await;
            });
            let bad_restart = client
                .post(format!("http://{bad_addr}/restart"))
                .send()
                .await
                .expect("bad restart");
            assert!(
                bad_restart.status().is_server_error(),
                "embedded /restart with bad TLS must fail, got {}",
                bad_restart.status()
            );
            bad_state.engine.stop().await;
        }

        let shutdown_resp = client
            .get(format!("http://{addr}/shutdown/ui_stop"))
            .send()
            .await
            .expect("GET /shutdown/ui_stop");
        assert_eq!(shutdown_resp.status(), StatusCode::OK);
        tokio::time::timeout(Duration::from_secs(3), rx.changed())
            .await
            .expect("shutdown watch timeout")
            .expect("watch open");
        assert_eq!(*rx.borrow(), crate::state::ShutdownAction::Stop);
        assert_eq!(shutdown_reason.lock().as_deref(), Some("ui_stop"));
    }

    #[tokio::test]
    async fn settings_set_and_def_roll_back_engine_and_state_when_db_save_fails() {
        crate::init_crypto_provider();
        let dir = TempDir::new().expect("tempdir");
        let (state, _rx) = AppState::initialize(AppConfig {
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
        .expect("init state");

        let initial = BTSets {
            store_settings_in_json: true,
            cache_size: 48 * 1024 * 1024,
            download_rate_limit: 512,
            ..BTSets::default()
        };
        let saved_init = state.db.save_btsets(&initial).expect("save init");
        *state.settings.write() = saved_init.clone();
        state
            .engine
            .reconfigure(&saved_init)
            .await
            .expect("init engine reconfigure");

        // Register a torrent so RAM cache reflects live engine limits.
        let mut info = Vec::new();
        info.extend_from_slice(
            b"d6:lengthi65536e4:name12:rollback.mkv12:piece lengthi16384e6:pieces20:",
        );
        info.extend_from_slice(&[0x22u8; 20]);
        info.push(b'e');
        let mut torrent = Vec::new();
        torrent.extend_from_slice(b"d4:info");
        torrent.extend_from_slice(&info);
        torrent.push(b'e');
        let torrent_bytes = Bytes::from(torrent);
        let status = state
            .engine
            .add_torrent_bytes(torrent_bytes, "Rollback", "", "", "", true)
            .await
            .expect("add torrent");
        let cap_before = state
            .engine
            .cache_state(&status.hash)
            .flatten()
            .expect("cache state")
            .capacity;
        assert_eq!(cap_before, 48 * 1024 * 1024);

        // Block both `settings.json.removing` (for StoreSettingsInJson=false) and
        // `settings.json` (for StoreSettingsInJson=true on `def`) with non-empty directories.
        let blocker_removing = dir.path().join("settings.json.removing");
        std::fs::create_dir_all(&blocker_removing).expect("mkdir blocker_removing");
        std::fs::write(blocker_removing.join("keep"), b"x").expect("write blocker_removing");
        let _ = std::fs::remove_file(dir.path().join("settings.json"));
        let blocker_json = dir.path().join("settings.json");
        std::fs::create_dir_all(&blocker_json).expect("mkdir blocker_json");
        std::fs::write(blocker_json.join("keep"), b"x").expect("write blocker_json");

        let app = build_router(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });

        let client = reqwest::Client::new();
        let mut bad_set = saved_init.clone();
        bad_set.store_settings_in_json = false;
        bad_set.cache_size = 96 * 1024 * 1024;
        bad_set.download_rate_limit = 0;

        let resp_set = client
            .post(format!("http://{addr}/settings"))
            .json(&json!({ "action": "set", "sets": bad_set }))
            .send()
            .await
            .expect("POST /settings set");
        assert!(
            resp_set.status().is_server_error(),
            "failed DB save must return 500, got {}",
            resp_set.status()
        );
        assert_eq!(state.settings.read().cache_size, 48 * 1024 * 1024);
        assert_eq!(state.settings.read().download_rate_limit, 512);
        assert_eq!(
            state
                .engine
                .cache_state(&status.hash)
                .flatten()
                .expect("cache state")
                .capacity,
            48 * 1024 * 1024,
            "engine RAM cache must roll back when DB save fails on /settings set"
        );

        let resp_def = client
            .post(format!("http://{addr}/settings"))
            .json(&json!({ "action": "def" }))
            .send()
            .await
            .expect("POST /settings def");
        assert!(
            resp_def.status().is_server_error(),
            "failed DB save on def must return 500, got {}",
            resp_def.status()
        );
        assert_eq!(state.settings.read().cache_size, 48 * 1024 * 1024);
        assert!(state.settings.read().store_settings_in_json);
        assert_eq!(
            state
                .engine
                .cache_state(&status.hash)
                .flatten()
                .expect("cache state")
                .capacity,
            48 * 1024 * 1024,
            "engine RAM cache must roll back when DB save fails on /settings def"
        );

        state.engine.stop().await;
    }

    #[tokio::test]
    async fn disconnecting_http_future_mid_embedded_restart_still_completes_hot_restart() {
        crate::init_crypto_provider();
        let dir = TempDir::new().expect("tempdir");
        let (state, _rx) = AppState::initialize(AppConfig {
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
            embedded_android: true,
        })
        .expect("init state");

        state
            .engine
            .ensure_session()
            .await
            .expect("initial session");
        let gen_before = state.engine.session_generation();

        // Invoke handle_restart from loopback and drop its HTTP handler future immediately mid-await.
        {
            let loopback = Some(axum::Extension(crate::auth::PeerIp(Some(
                std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            ))));
            let fut = handle_restart(State(state.clone()), loopback, HeaderMap::new());
            tokio::pin!(fut);
            let _ = tokio::time::timeout(Duration::from_millis(2), &mut fut).await;
        }

        // The spawned hot-restart task inside handle_restart must still finish and bump generation.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while tokio::time::Instant::now() < deadline {
            if state.engine.session_generation() > gen_before
                && state.settings_op_lock.try_lock().is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            state.engine.session_generation() > gen_before,
            "hot-restart must finish even if HTTP handler future is dropped"
        );
        assert!(
            state.settings_op_lock.try_lock().is_ok(),
            "settings_op_lock must be released after detached restart"
        );

        state.engine.stop().await;
    }

    fn build_synthetic_bbolt_settings_db(settings_json: &[u8]) -> Vec<u8> {
        const PS: usize = 4096;
        const PAGE_HEADER_SIZE: usize = 16;
        const LEAF_ELEM_SIZE: usize = 16;
        const BUCKET_HEADER_SIZE: usize = 16;
        const FLAG_LEAF: u16 = 0x02;
        const FLAG_META: u16 = 0x04;
        const LEAF_BUCKET_FLAG: u32 = 0x01;
        const META_OFFSET: usize = 16;
        const META_MAGIC: u32 = 0xED0C_DAED;
        const META_VERSION: u32 = 2;
        const META_HASHABLE_LEN: usize = 56;

        fn fnv1a_64(data: &[u8]) -> u64 {
            let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
            for &b in data {
                hash ^= u64::from(b);
                hash = hash.wrapping_mul(0x0100_0000_01b3);
            }
            hash
        }

        fn build_leaf_page(pgid: u64, entries: &[(u32, &[u8], &[u8])]) -> Vec<u8> {
            let header_and_elems = PAGE_HEADER_SIZE + entries.len() * LEAF_ELEM_SIZE;
            let mut page = vec![0u8; header_and_elems];
            page[0..8].copy_from_slice(&pgid.to_le_bytes());
            page[8..10].copy_from_slice(&FLAG_LEAF.to_le_bytes());
            page[10..12].copy_from_slice(&(entries.len() as u16).to_le_bytes());
            for (i, (flags, k, v)) in entries.iter().enumerate() {
                let elem_off = PAGE_HEADER_SIZE + i * LEAF_ELEM_SIZE;
                let pos = (page.len() - elem_off) as u32;
                page[elem_off..elem_off + 4].copy_from_slice(&flags.to_le_bytes());
                page[elem_off + 4..elem_off + 8].copy_from_slice(&pos.to_le_bytes());
                page[elem_off + 8..elem_off + 12].copy_from_slice(&(k.len() as u32).to_le_bytes());
                page[elem_off + 12..elem_off + 16].copy_from_slice(&(v.len() as u32).to_le_bytes());
                page.extend_from_slice(k);
                page.extend_from_slice(v);
            }
            page
        }

        fn write_meta(page: &mut [u8], id: u64, root: u64, total_pgid: u64, txid: u64) {
            page.fill(0);
            page[0..8].copy_from_slice(&id.to_le_bytes());
            page[8..10].copy_from_slice(&FLAG_META.to_le_bytes());
            page[META_OFFSET..META_OFFSET + 4].copy_from_slice(&META_MAGIC.to_le_bytes());
            page[META_OFFSET + 4..META_OFFSET + 8].copy_from_slice(&META_VERSION.to_le_bytes());
            page[META_OFFSET + 8..META_OFFSET + 12].copy_from_slice(&(PS as u32).to_le_bytes());
            page[META_OFFSET + 16..META_OFFSET + 24].copy_from_slice(&root.to_le_bytes());
            page[META_OFFSET + 40..META_OFFSET + 48].copy_from_slice(&total_pgid.to_le_bytes());
            page[META_OFFSET + 48..META_OFFSET + 56].copy_from_slice(&txid.to_le_bytes());
            let sum = fnv1a_64(&page[META_OFFSET..META_OFFSET + META_HASHABLE_LEN]);
            page[META_OFFSET + 56..META_OFFSET + 64].copy_from_slice(&sum.to_le_bytes());
        }

        let mut settings_inline = vec![0u8; BUCKET_HEADER_SIZE];
        settings_inline.extend_from_slice(&build_leaf_page(0, &[(0, b"BitTorr", settings_json)]));
        let root_leaf = build_leaf_page(2, &[(LEAF_BUCKET_FLAG, b"Settings", &settings_inline)]);

        let total_pgid = 3u64;
        let mut db = vec![0u8; total_pgid as usize * PS];
        write_meta(&mut db[0..PS], 0, 2, total_pgid, 10);
        write_meta(&mut db[PS..2 * PS], 1, 2, total_pgid, 11);
        db[2 * PS..2 * PS + root_leaf.len()].copy_from_slice(&root_leaf);
        db
    }

    #[tokio::test]
    async fn db_import_ssl_only_preserves_active_tls_config() {
        const TEST_CERT_PEM: &str = "\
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
        const TEST_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgTXQ0Fi8oI8qimXwx
YsNdbItdWXu8gB6ofob8zV2mlOyhRANCAAQQo4v9kIrxMc2qXV3ZcaaEvFwL1JQa
C7tnNTrvOQyV9GfcCw+L0+3vUNuTScrHcPLxXctwtXHnPOKk8w3+x5su
-----END PRIVATE KEY-----
";

        let dir = TempDir::new().expect("temp dir");
        let cert_path = dir.path().join("cert.pem");
        let key_path = dir.path().join("key.pem");
        std::fs::write(&cert_path, TEST_CERT_PEM).expect("write cert");
        std::fs::write(&key_path, TEST_KEY_PEM).expect("write key");

        let (state, rx) = AppState::initialize(AppConfig {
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
            ssl: true,
            ssl_port: Some(0),
            ssl_cert: Some(cert_path.clone()),
            ssl_key: Some(key_path.clone()),
            ssl_ips: vec![],
            ssl_only: true,
            exe_path: None,
            embedded_android: true,
        })
        .expect("init state");
        let app = build_router(state.clone());
        let tls_port = state
            .tls
            .start_for_tests(app.clone(), rx, 0, &cert_path, &key_path)
            .await
            .expect("start tls");
        {
            let mut s = state.settings.write();
            s.ssl_port = i32::from(tls_port);
            s.ssl_cert = cert_path.to_string_lossy().into_owned();
            s.ssl_key = key_path.to_string_lossy().into_owned();
            state.db.save_btsets(&s).expect("save initial btsets");
        }

        let bbolt_bytes = build_synthetic_bbolt_settings_db(
            br#"{"CacheSize":67108864,"SslPort":0,"SslCert":"","SslKey":""}"#,
        );
        let boundary = "----SSLONLYIMPORT";
        let mut body = Vec::new();
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"config.db\"\r\nContent-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(&bbolt_bytes);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

        use tower::ServiceExt;
        let resp = app
            .oneshot(
                axum::http::Request::builder()
                    .method(axum::http::Method::POST)
                    .uri("/db/import")
                    .header(
                        header::CONTENT_TYPE,
                        format!("multipart/form-data; boundary={boundary}"),
                    )
                    .body(axum::body::Body::from(body))
                    .expect("build request"),
            )
            .await
            .expect("oneshot import");
        assert_eq!(resp.status(), StatusCode::OK);

        let cur = state.settings.read().clone();
        assert_eq!(cur.cache_size, 67_108_864);
        assert_eq!(cur.ssl_port, i32::from(tls_port));
        assert_eq!(cur.ssl_cert, cert_path.to_string_lossy().as_ref());
        assert_eq!(cur.ssl_key, key_path.to_string_lossy().as_ref());

        let persisted = state.db.load_btsets().expect("load persisted btsets");
        assert_eq!(persisted.cache_size, 67_108_864);
        assert_eq!(persisted.ssl_port, i32::from(tls_port));
        assert_eq!(persisted.ssl_cert, cert_path.to_string_lossy().as_ref());
        assert_eq!(persisted.ssl_key, key_path.to_string_lossy().as_ref());
        assert!(state.tls.status().active);

        state.tls.shutdown().await;
        state.engine.stop().await;
    }

    fn wave_b2_test_config(data_dir: &std::path::Path) -> AppConfig {
        AppConfig {
            port: 0,
            ips: vec![],
            data_dir: data_dir.to_path_buf(),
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
        }
    }

    #[tokio::test]
    async fn settings_set_canonicalizes_case_insensitive_nested_keys_with_exact_precedence() {
        let dir = TempDir::new().expect("temp dir");
        let (state, _rx) = AppState::initialize(wave_b2_test_config(dir.path())).expect("state");
        let app = build_router(state.clone());

        use tower::ServiceExt;
        // Case-insensitive nested keys: `cachesize` and `tmdbsettings.apikey`
        let body = serde_json::json!({
            "action": "set",
            "sets": {
                "cachesize": 134_217_728i64,
                "tmdbsettings": {
                    "apikey": "lower-key"
                }
            }
        });
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method(axum::http::Method::POST)
                    .uri("/settings")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(axum::body::Body::from(body.to_string()))
                    .expect("req"),
            )
            .await
            .expect("oneshot");
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(state.settings.read().cache_size, 134_217_728);
        assert_eq!(state.settings.read().tmdb_settings.api_key, "lower-key");

        // Exact-case `CacheSize` wins over `cachesize`.
        let body2 = serde_json::json!({
            "action": "set",
            "sets": {
                "cachesize": 67_108_864i64,
                "CacheSize": 201_326_592i64
            }
        });
        let resp2 = app
            .oneshot(
                axum::http::Request::builder()
                    .method(axum::http::Method::POST)
                    .uri("/settings")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(axum::body::Body::from(body2.to_string()))
                    .expect("req2"),
            )
            .await
            .expect("oneshot2");
        assert_eq!(resp2.status(), StatusCode::OK);
        assert_eq!(state.settings.read().cache_size, 201_326_592);
        state.engine.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_viewed_set_keeps_cache_matching_redb() {
        let dir = TempDir::new().expect("temp dir");
        let (state, _rx) = AppState::initialize(wave_b2_test_config(dir.path())).expect("state");
        {
            let mut s = state.settings.write();
            s.track_timecode = true;
        }
        let hash = "0123456789abcdef0123456789abcdef01234567".to_owned();
        let s1 = state.clone();
        let s2 = state.clone();
        let h1 = hash.clone();
        let h2 = hash.clone();
        let t1 = tokio::spawn(async move {
            s1.persist_viewed_set(h1, 1, 30.0, true).await.expect("v1");
        });
        let t2 = tokio::spawn(async move {
            s2.persist_viewed_set(h2, 1, 90.0, true).await.expect("v2");
        });
        let _ = tokio::join!(t1, t2);

        let db_items = state.db.list_viewed(&hash).expect("list_viewed db");
        let cache_items = state.list_viewed_cached(&hash);
        assert_eq!(db_items.len(), 1);
        assert_eq!(cache_items.len(), 1);
        assert!(
            (db_items[0].timecode - cache_items[0].timecode).abs() < f64::EPSILON,
            "cache timecode {} must match redb timecode {}",
            cache_items[0].timecode,
            db_items[0].timecode
        );
        state.engine.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_db_import_mid_flight_still_syncs_state() {
        let dir = TempDir::new().expect("temp dir");
        let (state, _rx) = AppState::initialize(wave_b2_test_config(dir.path())).expect("state");
        let app = build_router(state.clone());

        let imported_sets = BTSets {
            cache_size: 128 * 1024 * 1024,
            ..BTSets::default()
        };
        let settings_json = serde_json::to_vec(&imported_sets).expect("settings json");
        let bbolt_bytes = build_synthetic_bbolt_settings_db(&settings_json);

        let boundary = "----TorrServerCancelImport";
        let mut body = Vec::new();
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"config.db\"\r\nContent-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(&bbolt_bytes);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

        // Hold settings_op_lock so the import task blocks deterministically after starting.
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        *TEST_DB_IMPORT_STARTED_TX.lock() = Some(started_tx);
        let lock_guard = state.settings_op_lock.lock().await;
        use tower::ServiceExt;
        let req = axum::http::Request::builder()
            .method(axum::http::Method::POST)
            .uri("/db/import")
            .header(
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(axum::body::Body::from(body))
            .expect("build request");
        let import_fut = app.oneshot(req);
        tokio::select! {
            _ = import_fut => panic!("caller should remain pending while settings_op_lock is held"),
            res = tokio::time::timeout(Duration::from_secs(2), started_rx) => {
                res.expect("timed out waiting for import task start")
                    .expect("import task dropped start signal");
            }
        }
        drop(lock_guard);

        // The owned background task must still complete and sync live state with redb.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < deadline {
            if state.settings.read().cache_size == 128 * 1024 * 1024 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(state.settings.read().cache_size, 128 * 1024 * 1024);
        assert_eq!(
            state.db.load_btsets().expect("reloaded").cache_size,
            128 * 1024 * 1024
        );
        state.engine.stop().await;
    }
}
