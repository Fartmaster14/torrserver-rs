use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use axum::{
    Json,
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
use tokio_util::io::ReaderStream;

use crate::{
    api::playlist::{escape_path_segment, format_torrent_m3u_entries, media_base_url, send_m3u},
    auth::{AuthContext, unauthorized_response},
    engine::{ActiveStreamGuard, parse_link},
    error::AppError,
    state::AppState,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64,
    pub open_ended: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeParseError {
    NotSatisfiable,
}

/// Parses an RFC 9110 `Range: bytes=...` header against a known `total_len`.
///
/// Multi-range requests with more than one satisfiable range fall back to `Ok(None)` (`200 OK`)
/// since `multipart/byteranges` is not served; if no member range is satisfiable, returns `416`.
pub fn parse_byte_range(
    header_value: Option<&str>,
    total_len: u64,
) -> Result<Option<ByteRange>, RangeParseError> {
    let Some(raw) = header_value else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let Some(spec) = trimmed.strip_prefix("bytes=") else {
        return Ok(None);
    };
    if total_len == 0 {
        return Err(RangeParseError::NotSatisfiable);
    }

    let mut satisfiable: Vec<ByteRange> = Vec::new();
    let mut member_count = 0usize;
    for raw_part in spec.split(',') {
        let part = raw_part.trim();
        let Some((start_str, end_str)) = part.split_once('-') else {
            return Err(RangeParseError::NotSatisfiable);
        };
        let start_t = start_str.trim();
        let end_t = end_str.trim();
        if start_t.is_empty() && end_t.is_empty() {
            return Err(RangeParseError::NotSatisfiable);
        }
        member_count += 1;

        if start_t.is_empty() {
            let Ok(suffix) = end_t.parse::<u64>() else {
                return Err(RangeParseError::NotSatisfiable);
            };
            if suffix == 0 {
                continue;
            }
            let start = total_len.saturating_sub(suffix);
            satisfiable.push(ByteRange {
                start,
                end: total_len - 1,
                open_ended: false,
            });
            continue;
        }

        let Ok(start) = start_t.parse::<u64>() else {
            return Err(RangeParseError::NotSatisfiable);
        };
        let (end, open_ended) = if end_t.is_empty() {
            (total_len - 1, true)
        } else {
            let Ok(parsed_end) = end_t.parse::<u64>() else {
                return Err(RangeParseError::NotSatisfiable);
            };
            if parsed_end < start {
                continue;
            }
            (parsed_end.min(total_len - 1), false)
        };
        if start >= total_len {
            continue;
        }
        satisfiable.push(ByteRange {
            start,
            end,
            open_ended,
        });
    }

    if member_count == 0 || satisfiable.is_empty() {
        return Err(RangeParseError::NotSatisfiable);
    }
    if satisfiable.len() > 1 {
        return Ok(None);
    }
    Ok(Some(satisfiable[0]))
}

fn if_range_matches(
    if_range: Option<&HeaderValue>,
    strong_etag: &str,
    last_modified: Option<&str>,
) -> bool {
    let Some(val) = if_range else {
        return true;
    };
    let Ok(raw) = val.to_str() else {
        return false;
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.starts_with("W/") || trimmed.starts_with("w/") {
        return false;
    }
    if trimmed.starts_with('"') {
        return trimmed == strong_etag;
    }
    last_modified.is_some_and(|lm| trimmed == lm)
}

struct GuardedTakeReader<R> {
    inner: tokio::io::Take<R>,
    _guard: ActiveStreamGuard,
}

impl<R: AsyncRead + Unpin> AsyncRead for GuardedTakeReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

#[derive(Deserialize)]
pub struct StreamQuery {
    #[serde(default)]
    link: String,
    #[serde(default)]
    index: String,
    #[serde(default)]
    preload: Option<String>,
    #[serde(default)]
    stat: Option<String>,
    #[serde(default)]
    save: Option<String>,
    #[serde(default)]
    m3u: Option<String>,
    #[serde(default)]
    fromlast: Option<String>,
    #[serde(default)]
    play: Option<String>,
    #[serde(default)]
    title: String,
    #[serde(default)]
    poster: String,
    #[serde(default)]
    category: String,
}

fn map_stream_engine_error(op: &str, hash: &str, err: anyhow::Error) -> AppError {
    let msg = format!("{err:#}");
    let lower = msg.to_ascii_lowercase();
    if lower.contains("not found") || lower.contains("missing") {
        tracing::warn!(op, hash, error = %msg, "stream resource not found");
        AppError::not_found(msg)
    } else if lower.contains("timeout") || lower.contains("timed out") {
        tracing::warn!(op, hash, error = %msg, "stream operation timed out");
        AppError::gateway_timeout(msg)
    } else {
        tracing::error!(op, hash, error = %msg, "unexpected engine error during stream");
        AppError::internal(msg)
    }
}

/// `GET` / `HEAD /play/{hash}/{id}` with RFC byte-range seeking and DLNA headers.
///
/// Intentional Go compatibility (`reference_torrserver/server/web/api/route.go` & `play.go`):
/// `/play` sits outside forced auth middleware so TV/DLNA/VLC players without Basic Auth can play
/// existing torrents (`not_auth && !has_torrent` still returns 401), and `file_id` is 1-based.
pub async fn handle_play(
    State(state): State<AppState>,
    method: Method,
    req_headers: HeaderMap,
    Path((hash, id)): Path<(String, i32)>,
    auth_ctx: Option<axum::extract::Extension<AuthContext>>,
) -> Result<Response, AppError> {
    let not_auth = auth_ctx.is_some_and(|e| e.required && e.user.is_none());
    let parsed = parse_link(&hash).map_err(|err| AppError::bad_request(err.to_string()))?;
    let clean_hash = parsed
        .hash
        .ok_or_else(|| AppError::bad_request("invalid infohash in /play"))?;

    if !state.engine.has_torrent(&clean_hash) {
        if not_auth {
            return Ok(unauthorized_response());
        }
        return Err(AppError::not_found("torrent not found"));
    }

    stream_torrent_file(&state, method, &req_headers, &clean_hash, id).await
}

/// `GET` / `HEAD /stream` and `/stream/{*fname}`.
#[allow(clippy::too_many_arguments)]
pub async fn handle_stream(
    State(state): State<AppState>,
    peer_ip: Option<axum::Extension<crate::auth::PeerIp>>,
    tls_conn: Option<axum::Extension<crate::tls::TlsConnection>>,
    method: Method,
    req_headers: HeaderMap,
    fname: Option<Path<String>>,
    Query(query): Query<StreamQuery>,
    auth_ctx: Option<axum::extract::Extension<AuthContext>>,
) -> Result<Response, AppError> {
    let not_auth = auth_ctx.is_some_and(|e| e.required && e.user.is_none());
    let has_play = query.play.is_some();
    let has_m3u = query.m3u.is_some();
    let has_stat = query.stat.is_some();
    let has_save = query.save.is_some();
    let has_preload = query.preload.is_some();

    let raw_link = query.link.trim();
    if not_auth && !test_link_allowed_unauthenticated(raw_link) {
        return Err(AppError::bad_request("wrong link"));
    }
    if not_auth && !(has_play || has_m3u) {
        return Ok(unauthorized_response());
    }
    if raw_link.is_empty() {
        tracing::warn!("stream request rejected: empty link");
        return Err(AppError::bad_request("link should not be empty"));
    }

    let parsed = parse_link(raw_link).map_err(|err| {
        tracing::warn!(link = raw_link, error = %err, "invalid link in /stream");
        AppError::bad_request(err.to_string())
    })?;
    let eff_title = if query.title.is_empty() {
        parsed.display_name.as_deref().unwrap_or("")
    } else {
        query.title.as_str()
    };
    let eff_poster = if query.poster.is_empty() {
        parsed.poster.as_deref().unwrap_or("")
    } else {
        query.poster.as_str()
    };
    let eff_category = if query.category.is_empty() {
        parsed.category.as_deref().unwrap_or("")
    } else {
        query.category.as_str()
    };

    let hash = if let Some(h) = parsed.hash {
        h
    } else if not_auth {
        return Ok(unauthorized_response());
    } else {
        let added = state
            .engine
            .add_torrent(
                &parsed.normalized_url,
                eff_title,
                eff_poster,
                eff_category,
                "",
                has_save,
            )
            .await
            .map_err(|err| {
                tracing::error!(link = raw_link, error = %err, "failed to add torrent in /stream");
                AppError::internal(err.to_string())
            })?;
        added.hash
    };

    if not_auth {
        if !state.engine.has_torrent(&hash) {
            return Ok(unauthorized_response());
        }
    } else if !state.engine.has_torrent(&hash) {
        let _ = state
            .engine
            .add_torrent(
                &parsed.normalized_url,
                eff_title,
                eff_poster,
                eff_category,
                "",
                has_save,
            )
            .await
            .map_err(|err| {
                tracing::error!(hash = %hash, error = %err, "failed to add torrent by hash in /stream");
                AppError::internal(err.to_string())
            })?;
    } else if !query.title.is_empty() || !query.poster.is_empty() || !query.category.is_empty() {
        let _ = state
            .engine
            .set_torrent(&hash, &query.title, &query.poster, &query.category, "");
    }

    let timeout_secs = state.settings.read().torrent_disconnect_timeout.max(5) as u64;
    if has_play && !has_stat && !has_m3u {
        if has_save && !not_auth && !state.config.read_only {
            let _ = state.engine.save_torrent_to_db(&hash);
        }
        let file_id = state
            .engine
            .resolve_stream_file_id(&hash, &query.index, Duration::from_secs(timeout_secs))
            .await
            .map_err(|err| map_stream_engine_error("resolve_stream_file_id", &hash, err))?;
        if file_id == -1 {
            tracing::warn!(hash = %hash, index = %query.index, "invalid file index in /stream");
            return Err(AppError::bad_request("\"index\" is empty or wrong"));
        }
        return stream_torrent_file(&state, method, &req_headers, &hash, file_id).await;
    }

    let status = state
        .engine
        .wait_for_info(&hash, Duration::from_secs(timeout_secs))
        .await
        .map_err(|err| map_stream_engine_error("wait_for_info", &hash, err))?;

    if has_save && !not_auth && !state.config.read_only {
        let _ = state.engine.save_torrent_to_db(&hash);
    }

    let file_id = if status.file_stats.len() == 1 {
        status.file_stats[0].id
    } else {
        query.index.parse::<i32>().unwrap_or(-1)
    };

    if file_id == -1 && has_play {
        tracing::warn!(hash = %hash, index = %query.index, "invalid file index in /stream");
        return Err(AppError::bad_request("\"index\" is empty or wrong"));
    }

    if has_preload && !has_play && file_id > 0 {
        state.engine.preload(&hash, file_id);
    }

    if has_stat && !not_auth {
        let latest = state.engine.get_status(&hash).unwrap_or(status);
        return Ok(Json(latest).into_response());
    }

    if has_m3u {
        let viewed = state.list_viewed_cached(&hash);
        let base_url = media_base_url(
            &req_headers,
            peer_ip.and_then(|p| p.0.0),
            tls_conn.is_some(),
            state.config.port,
        );
        let body = format!(
            "#EXTM3U\n{}",
            format_torrent_m3u_entries(
                &status,
                &base_url,
                &viewed,
                query.fromlast.is_some(),
                query.index.parse::<i32>().ok(),
            )
        );
        let name = fname
            .map(|Path(p)| p.replace('/', ""))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| {
                if status.name.is_empty() {
                    format!("{}.m3u", status.hash)
                } else {
                    format!("{}.m3u", status.name)
                }
            });
        return Ok(send_m3u(&req_headers, &name, &status.hash, body));
    }

    if has_play {
        return stream_torrent_file(&state, method, &req_headers, &hash, file_id).await;
    }

    Ok(StatusCode::OK.into_response())
}

async fn stream_torrent_file(
    state: &AppState,
    method: Method,
    req_headers: &HeaderMap,
    hash: &str,
    file_id: i32,
) -> Result<Response, AppError> {
    let resolved = state
        .engine
        .resolve_file_for_stream(hash, file_id)
        .await
        .map_err(|err| map_stream_engine_error("resolve_file_for_stream", hash, err))?;
    let mapped = &resolved.file;
    let timestamp = resolved.timestamp;

    let total_len = mapped.length.max(0) as u64;
    if state.config.max_size > 0 && total_len > state.config.max_size {
        return Err(AppError::forbidden(format!(
            "file size {total_len} exceeded max allowed {}",
            state.config.max_size
        )));
    }

    let etag_hex = hex::encode(format!("{hash}/{}", mapped.path).as_bytes());
    let etag_str = format!("\"{etag_hex}\"");
    let last_modified_str = (timestamp > 0).then(|| format_http_date(timestamp));

    if let Some(inm) = req_headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        && crate::api::playlist::etag_matches(inm, &etag_str)
    {
        let mut h = HeaderMap::new();
        h.insert(header::CONNECTION, HeaderValue::from_static("close"));
        h.insert(
            header::SERVER,
            HeaderValue::from_static("TorrServer (Portable SDK for UPnP devices)"),
        );
        h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        h.insert(
            HeaderName::from_static("transfermode.dlna.org"),
            HeaderValue::from_static("Streaming"),
        );
        if let Ok(etag_val) = HeaderValue::from_str(&etag_str) {
            h.insert(header::ETAG, etag_val);
        }
        if let Some(ref lm_str) = last_modified_str
            && let Ok(lm_val) = HeaderValue::from_str(lm_str)
        {
            h.insert(header::LAST_MODIFIED, lm_val);
        }
        return Ok((StatusCode::NOT_MODIFIED, h).into_response());
    }

    let range_hdr = req_headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let range_allowed = if_range_matches(
        req_headers.get(header::IF_RANGE),
        &etag_str,
        last_modified_str.as_deref(),
    );
    let parsed_range = if range_allowed {
        match parse_byte_range(range_hdr, total_len) {
            Ok(r) => r,
            Err(RangeParseError::NotSatisfiable) => {
                let mut h = HeaderMap::new();
                if let Ok(v) = HeaderValue::from_str(&format!("bytes */{total_len}")) {
                    h.insert(header::CONTENT_RANGE, v);
                }
                h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
                return Ok((StatusCode::RANGE_NOT_SATISFIABLE, h).into_response());
            }
        }
    } else {
        None
    };

    let (status_code, start, end, explicit_end) = match parsed_range {
        Some(r) => (
            StatusCode::PARTIAL_CONTENT,
            r.start,
            r.end,
            (!r.open_ended).then_some(r.end),
        ),
        None => (StatusCode::OK, 0, total_len.saturating_sub(1), None),
    };
    let content_len = if total_len == 0 { 0 } else { end - start + 1 };

    let mut out_headers = HeaderMap::new();
    // Intentional Go parity (reference_torrserver/server/torr/stream.go:137):
    // Connection: close prevents Kodi/VLC/DLNA players from reusing stale keep-alive sockets across rapid range seeks.
    out_headers.insert(header::CONNECTION, HeaderValue::from_static("close"));
    out_headers.insert(
        header::SERVER,
        HeaderValue::from_static("TorrServer (Portable SDK for UPnP devices)"),
    );
    out_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    out_headers.insert(
        HeaderName::from_static("transfermode.dlna.org"),
        HeaderValue::from_static("Streaming"),
    );

    if req_headers.contains_key("getcontentfeatures.dlna.org") {
        out_headers.insert(
            HeaderName::from_static("contentfeatures.dlna.org"),
            HeaderValue::from_static("DLNA.ORG_OP=01;DLNA.ORG_CI=0"),
        );
    }

    let timeout_secs = state.settings.read().torrent_disconnect_timeout;
    if timeout_secs > 0
        && let Ok(val) = HeaderValue::from_str(&timeout_secs.to_string())
    {
        out_headers.insert(HeaderName::from_static("x-stream-timeout"), val);
    }

    if let Ok(etag_val) = HeaderValue::from_str(&etag_str) {
        out_headers.insert(header::ETAG, etag_val);
    }
    if let Some(ref lm_str) = last_modified_str
        && let Ok(lm_val) = HeaderValue::from_str(lm_str)
    {
        out_headers.insert(header::LAST_MODIFIED, lm_val);
    }

    let mime = media_mime_type(&mapped.path);
    if let Ok(ct) = HeaderValue::from_str(mime) {
        out_headers.insert(header::CONTENT_TYPE, ct);
    }

    let fname = mapped.path.rsplit('/').next().unwrap_or("stream.bin");
    if let Ok(cd) = HeaderValue::from_str(&format!(
        "inline; filename*=UTF-8''{}",
        escape_path_segment(fname)
    )) {
        out_headers.insert(header::CONTENT_DISPOSITION, cd);
    }

    if let Ok(len_val) = HeaderValue::from_str(&content_len.to_string()) {
        out_headers.insert(header::CONTENT_LENGTH, len_val);
    }

    if status_code == StatusCode::PARTIAL_CONTENT
        && let Ok(cr_val) = HeaderValue::from_str(&format!("bytes {start}-{end}/{total_len}"))
    {
        out_headers.insert(header::CONTENT_RANGE, cr_val);
    }

    if method == Method::HEAD {
        return Ok((status_code, out_headers).into_response());
    }

    // Mark file viewed once via serialized insert-only task (never blocks async executor or overwrites timecode).
    if !state.config.read_only
        && !state.is_file_viewed(hash, mapped.ts_id)
        && let Err(err) = state
            .persist_viewed_if_absent(hash.to_owned(), mapped.ts_id)
            .await
    {
        tracing::warn!(hash, file_id = mapped.ts_id, error = %err, "failed to persist viewed flag");
    }

    let stream = state
        .engine
        .open_stream_resolved(hash, &resolved, start, explicit_end)
        .await
        .map_err(|err| map_stream_engine_error("open_stream_resolved", hash, err))?;

    let guarded = GuardedTakeReader {
        inner: stream.take(content_len),
        _guard: state.engine.track_stream_for(hash),
    };
    let chunk_stream = ReaderStream::with_capacity(guarded, 1024 * 1024);
    Ok((status_code, out_headers, Body::from_stream(chunk_stream)).into_response())
}

fn format_http_date(unix_secs: i64) -> String {
    const DAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let days = unix_secs.div_euclid(86_400);
    let secs_of_day = unix_secs.rem_euclid(86_400);
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;
    let wd = (days + 4).rem_euclid(7) as usize;

    // Howard Hinnant civil-from-days algorithm (days since 1970-01-01).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);

    format!(
        "{}, {:02} {} {:04} {:02}:{:02}:{:02} GMT",
        DAYS[wd],
        d,
        MONTHS[(m - 1) as usize],
        year,
        hour,
        minute,
        second
    )
}

fn test_link_allowed_unauthenticated(raw_link: &str) -> bool {
    let lower = raw_link.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    lower.starts_with("magnet:")
        || lower.starts_with("torrs://")
        || (lower.len() == 40 && lower.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn media_mime_type(path: &str) -> &'static str {
    let lower = path.to_ascii_lowercase();
    if lower.ends_with(".mkv") {
        "video/x-matroska"
    } else if lower.ends_with(".mp4") || lower.ends_with(".m4v") {
        "video/mp4"
    } else if lower.ends_with(".webm") {
        "video/webm"
    } else if lower.ends_with(".avi") {
        "video/x-msvideo"
    } else if lower.ends_with(".mov") {
        "video/quicktime"
    } else if lower.ends_with(".ts") || lower.ends_with(".m2ts") || lower.ends_with(".mts") {
        "video/mp2t"
    } else if lower.ends_with(".mp3") {
        "audio/mpeg"
    } else if lower.ends_with(".flac") {
        "audio/flac"
    } else if lower.ends_with(".aac") {
        "audio/aac"
    } else if lower.ends_with(".m4a") {
        "audio/mp4"
    } else if lower.ends_with(".ogg") || lower.ends_with(".opus") {
        "audio/ogg"
    } else {
        mime_guess::from_path(path)
            .first_raw()
            .unwrap_or("application/octet-stream")
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, net::SocketAddr, sync::Arc};

    use librqbit::{
        AddTorrent, AddTorrentOptions, ConnectionOptions, ListenerMode, ListenerOptions, Session,
        SessionOptions,
        storage::{StorageFactoryExt, filesystem::FilesystemStorageFactory},
    };
    use parking_lot::RwLock;
    use tempfile::TempDir;
    use tokio::net::TcpListener;

    use super::*;
    use crate::{
        api::build_router, auth::AuthStore, db::TorrDb, engine::TorrEngine, models::Viewed,
        state::AppConfig,
    };

    fn deterministic_pattern(len: usize) -> Vec<u8> {
        let mut buf = vec![0u8; len];
        let (chunks, _) = buf.as_chunks_mut::<4>();
        for (idx, chunk) in chunks.iter_mut().enumerate() {
            *chunk = (idx as u32).to_le_bytes();
        }
        buf
    }

    fn build_multi_file_torrent(
        dir_name: &str,
        files: &[(&str, &[u8])],
        piece_len: usize,
    ) -> (bytes::Bytes, String) {
        use sha1::{Digest, Sha1};

        let mut concatenated = Vec::new();
        for (_, data) in files {
            concatenated.extend_from_slice(data);
        }

        let mut pieces_sha1 = Vec::new();
        for chunk in concatenated.chunks(piece_len) {
            pieces_sha1.extend_from_slice(&Sha1::digest(chunk));
        }

        // Bencode multi-file info dict (keys must be sorted lexicographically: files, name, piece length, pieces)
        let mut info = Vec::new();
        info.extend_from_slice(b"d5:filesl");
        for (path, data) in files {
            info.extend_from_slice(b"d6:lengthi");
            info.extend_from_slice(data.len().to_string().as_bytes());
            info.extend_from_slice(b"e4:pathl");
            for seg in path.split('/') {
                info.extend_from_slice(format!("{}:{}", seg.len(), seg).as_bytes());
            }
            info.extend_from_slice(b"ee");
        }
        info.extend_from_slice(b"e");
        info.extend_from_slice(format!("4:name{}:{}", dir_name.len(), dir_name).as_bytes());
        info.extend_from_slice(format!("12:piece lengthi{piece_len}e").as_bytes());
        info.extend_from_slice(format!("6:pieces{}:", pieces_sha1.len()).as_bytes());
        info.extend_from_slice(&pieces_sha1);
        info.extend_from_slice(b"e");

        let info_hash = hex::encode(Sha1::digest(&info));
        let mut torrent = Vec::new();
        torrent.extend_from_slice(b"d4:info");
        torrent.extend_from_slice(&info);
        torrent.extend_from_slice(b"e");
        (bytes::Bytes::from(torrent), info_hash)
    }

    async fn spawn_isolated_server_with_auth(
        accs: Option<HashMap<String, String>>,
        max_size: u64,
    ) -> (String, AppState, TempDir) {
        crate::init_crypto_provider();
        let dir = TempDir::new().expect("temp dir");
        let auth = match accs {
            Some(map) => AuthStore::from_accounts(&map),
            None => AuthStore::default(),
        };
        let config = Arc::new(AppConfig {
            port: 0,
            ips: vec![],
            data_dir: dir.path().to_path_buf(),
            http_auth: auth.is_enabled(),
            read_only: false,
            search_without_auth: false,
            max_size,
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
        });
        let db = TorrDb::open(dir.path(), false).expect("open db");
        let settings = Arc::new(RwLock::new(db.load_btsets().expect("sets")));
        let waf = Arc::new(RwLock::new(crate::auth::CompiledWaf::from_lists(
            db.load_waf().expect("waf"),
        )));
        let engine = TorrEngine::new_isolated_for_tests(
            Arc::clone(&config),
            db.clone(),
            Arc::clone(&settings),
        )
        .expect("engine");
        let viewed_cache = Arc::new(RwLock::new(
            AppState::build_viewed_cache_from_db(&db).expect("viewed cache"),
        ));
        let (shutdown_tx, _) = tokio::sync::watch::channel(crate::state::ShutdownAction::None);
        let state = AppState {
            config: Arc::clone(&config),
            db,
            settings,
            waf,
            viewed_cache,
            viewed_write_lock: Arc::new(parking_lot::Mutex::new(())),
            poster_rate_limit: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            auth: Arc::new(RwLock::new(auth)),
            auth_rate_limit: crate::auth::AuthRateLimiter::default(),
            engine,
            tls: crate::tls::TlsServerManager::default(),
            updater: crate::updater::UpdateManager::new(
                config.exe_path.clone(),
                config.read_only,
                config.embedded_android,
            ),
            settings_op_lock: Arc::new(tokio::sync::Mutex::new(())),
            shutdown_tx,
            shutdown_reason: Arc::new(parking_lot::Mutex::new(None)),
        };

        let app = build_router(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), state, dir)
    }

    #[test]
    fn parses_rfc_byte_ranges() {
        assert_eq!(parse_byte_range(None, 1000).unwrap(), None);
        assert_eq!(
            parse_byte_range(Some("bytes=0-99"), 1000).unwrap(),
            Some(ByteRange {
                start: 0,
                end: 99,
                open_ended: false
            })
        );
        assert_eq!(
            parse_byte_range(Some("bytes=500-"), 1000).unwrap(),
            Some(ByteRange {
                start: 500,
                end: 999,
                open_ended: true
            })
        );
        assert_eq!(
            parse_byte_range(Some("bytes=-250"), 1000).unwrap(),
            Some(ByteRange {
                start: 750,
                end: 999,
                open_ended: false
            })
        );
        assert_eq!(
            parse_byte_range(Some("bytes=900-5000"), 1000).unwrap(),
            Some(ByteRange {
                start: 900,
                end: 999,
                open_ended: false
            })
        );
        assert_eq!(
            parse_byte_range(Some("bytes=1000-"), 1000),
            Err(RangeParseError::NotSatisfiable)
        );
        assert_eq!(
            parse_byte_range(Some("bytes=200-100"), 1000),
            Err(RangeParseError::NotSatisfiable)
        );
        assert_eq!(
            parse_byte_range(Some("bytes=-0"), 1000),
            Err(RangeParseError::NotSatisfiable)
        );
        // Multi-range: first member unsatisfiable, second valid -> serves single valid range 0-9.
        assert_eq!(
            parse_byte_range(Some("bytes=1000-,0-9"), 1000).unwrap(),
            Some(ByteRange {
                start: 0,
                end: 9,
                open_ended: false
            })
        );
        // Multi-range with multiple valid ranges -> fallback to full 200 OK (Ok(None)).
        assert_eq!(
            parse_byte_range(Some("bytes=0-9,990-999"), 1000).unwrap(),
            None
        );
        // All members unsatisfiable -> 416.
        assert_eq!(
            parse_byte_range(Some("bytes=1000-,2000-"), 1000),
            Err(RangeParseError::NotSatisfiable)
        );
    }

    #[tokio::test]
    async fn streams_concurrent_range_seeks_head_416_and_m3u_from_local_seeder() {
        let seeder_dir = TempDir::new().expect("seeder dir");
        let video_len = 2 * 1024 * 1024usize;
        let video_bytes = deterministic_pattern(video_len);
        let srt_bytes = b"1\n00:00:01,000 --> 00:00:02,000\nHello\n".to_vec();

        let folder = seeder_dir.path().join("ShowBundle");
        std::fs::create_dir_all(&folder).expect("mkdir");
        std::fs::write(folder.join("episode1.mkv"), &video_bytes).expect("write mkv");
        std::fs::write(folder.join("episode1.rus.srt"), &srt_bytes).expect("write srt");

        let (torrent_bytes, info_hash) = build_multi_file_torrent(
            "ShowBundle",
            &[
                ("episode1.mkv", &video_bytes),
                ("episode1.rus.srt", &srt_bytes),
            ],
            64 * 1024,
        );

        let seeder = Session::new_with_opts(
            seeder_dir.path().to_path_buf(),
            SessionOptions {
                dht: None,
                disable_trackers: true,
                fastresume: false,
                persistence: None,
                listen: Some(ListenerOptions {
                    mode: ListenerMode::TcpOnly,
                    listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
                    enable_upnp_port_forwarding: false,
                    ipv4_only: true,
                    ..Default::default()
                }),
                connect: Some(ConnectionOptions {
                    enable_tcp: true,
                    proxy_url: None,
                    peer_opts: None,
                }),
                default_storage_factory: Some(FilesystemStorageFactory::default().boxed()),
                disable_local_service_discovery: true,
                ipv4_only: true,
                ..Default::default()
            },
        )
        .await
        .expect("seeder session");

        let seeder_handle = seeder
            .add_torrent(
                AddTorrent::TorrentFileBytes(torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await
            .expect("add to seeder")
            .into_handle()
            .expect("seeder handle");
        seeder_handle
            .wait_until_completed()
            .await
            .expect("seeder verified");
        let seeder_addr = seeder.listen_addr().expect("seeder listen addr");

        let (base, state, _srv_dir) = spawn_isolated_server_with_auth(None, 0).await;
        let status = state
            .engine
            .add_torrent_bytes_with_peers(torrent_bytes, "ShowBundle", true, vec![seeder_addr])
            .await
            .expect("add client torrent");
        assert_eq!(status.hash, info_hash);

        let mkv_id = status
            .file_stats
            .iter()
            .find(|f| f.path.ends_with("episode1.mkv"))
            .expect("mkv file")
            .id;

        let client = reqwest::Client::new();

        // 1. HEAD /play/{hash}/{id}
        let head_resp = client
            .head(format!("{base}/play/{info_hash}/{mkv_id}"))
            .send()
            .await
            .expect("HEAD");
        assert_eq!(head_resp.status(), StatusCode::OK);
        assert_eq!(
            head_resp.headers().get(header::ACCEPT_RANGES).unwrap(),
            "bytes"
        );
        assert_eq!(
            head_resp.headers().get(header::CONTENT_LENGTH).unwrap(),
            &video_len.to_string()
        );
        assert_eq!(
            head_resp.headers().get(header::CONTENT_TYPE).unwrap(),
            "video/x-matroska"
        );
        assert_eq!(
            head_resp.headers().get("transfermode.dlna.org").unwrap(),
            "Streaming"
        );

        // 2. Concurrent Range seeks across head, middle, and tail
        let ranges = vec![
            (0usize, 65_535usize),
            (524_288, 589_823),
            (1_572_864, 1_638_399),
            (video_len - 16_384, video_len - 1),
            (131_072, 196_607),
            (1_048_576, 1_114_111),
            (65_536, 98_303),
            (1_900_000, 1_965_535),
        ];

        let mut tasks = Vec::new();
        for (start, end) in ranges {
            let url = format!("{base}/play/{info_hash}/{mkv_id}");
            let expected = video_bytes[start..=end].to_vec();
            let c = client.clone();
            tasks.push(tokio::spawn(async move {
                let resp = c
                    .get(&url)
                    .header(header::RANGE, format!("bytes={start}-{end}"))
                    .header("getcontentfeatures.dlna.org", "1")
                    .send()
                    .await
                    .expect("GET range");
                assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
                assert!(resp.headers().get("contentfeatures.dlna.org").is_some());
                assert_eq!(
                    resp.headers().get(header::CONTENT_RANGE).unwrap(),
                    &format!("bytes {start}-{end}/{video_len}")
                );
                let body = resp.bytes().await.expect("bytes");
                assert_eq!(body.as_ref(), expected.as_slice());
            }));
        }
        for t in tasks {
            t.await.expect("concurrent seek task");
        }

        // 3. Suffix range and /stream?play
        let suffix_resp = client
            .get(format!(
                "{base}/stream/episode1.mkv?link={info_hash}&index={mkv_id}&play"
            ))
            .header(header::RANGE, "bytes=-4096")
            .send()
            .await
            .expect("suffix range");
        assert_eq!(suffix_resp.status(), StatusCode::PARTIAL_CONTENT);
        let suffix_body = suffix_resp.bytes().await.expect("suffix bytes");
        assert_eq!(suffix_body.as_ref(), &video_bytes[video_len - 4096..]);

        // 4. Out-of-bounds Range -> 416
        let bad_range = client
            .get(format!("{base}/play/{info_hash}/{mkv_id}"))
            .header(header::RANGE, format!("bytes={video_len}-"))
            .send()
            .await
            .expect("416");
        assert_eq!(bad_range.status(), StatusCode::RANGE_NOT_SATISFIABLE);

        // 4b. If-Range matching, stale, weak validators, and multi-range HTTP responses
        let meta_head = client
            .head(format!("{base}/play/{info_hash}/{mkv_id}"))
            .send()
            .await
            .expect("meta head");
        let play_etag = meta_head
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();

        let match_if_range = client
            .get(format!("{base}/play/{info_hash}/{mkv_id}"))
            .header(header::RANGE, "bytes=0-99")
            .header(header::IF_RANGE, &play_etag)
            .send()
            .await
            .expect("matching If-Range");
        assert_eq!(match_if_range.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(match_if_range.bytes().await.unwrap().len(), 100);

        // Stale ETag + unsatisfiable range must still serve full 200 OK (ignore Range completely).
        let stale_if_range = client
            .get(format!("{base}/play/{info_hash}/{mkv_id}"))
            .header(header::RANGE, format!("bytes={video_len}-"))
            .header(header::IF_RANGE, "\"stale-etag\"")
            .send()
            .await
            .expect("stale If-Range");
        assert_eq!(stale_if_range.status(), StatusCode::OK);
        assert_eq!(stale_if_range.bytes().await.unwrap().len(), video_len);

        // Weak ETag validator in If-Range must be rejected -> full 200 OK.
        let weak_if_range = client
            .get(format!("{base}/play/{info_hash}/{mkv_id}"))
            .header(header::RANGE, "bytes=0-99")
            .header(header::IF_RANGE, format!("W/{play_etag}"))
            .send()
            .await
            .expect("weak If-Range");
        assert_eq!(weak_if_range.status(), StatusCode::OK);
        assert_eq!(weak_if_range.bytes().await.unwrap().len(), video_len);

        // Multi-range: `bytes=100000000-,0-9` -> 206 with 0-9; `bytes=0-9,990-999` -> 200 OK.
        let multi_partial = client
            .get(format!("{base}/play/{info_hash}/{mkv_id}"))
            .header(header::RANGE, format!("bytes={video_len}-,0-9"))
            .send()
            .await
            .expect("multi one valid");
        assert_eq!(multi_partial.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            multi_partial.bytes().await.unwrap().as_ref(),
            &video_bytes[0..10]
        );

        let multi_full = client
            .get(format!("{base}/play/{info_hash}/{mkv_id}"))
            .header(header::RANGE, "bytes=0-9,990-999")
            .send()
            .await
            .expect("multi both valid");
        assert_eq!(multi_full.status(), StatusCode::OK);
        assert_eq!(multi_full.bytes().await.unwrap().len(), video_len);

        // 5. Playback marked file viewed automatically without overwriting an explicit timecode.
        let viewed: Vec<Viewed> = client
            .post(format!("{base}/viewed"))
            .json(&serde_json::json!({ "action": "list", "hash": info_hash }))
            .send()
            .await
            .expect("viewed list")
            .json()
            .await
            .expect("parse viewed");
        assert!(viewed.iter().any(|v| v.file_index == mkv_id));

        // 6. M3U playlist with #EXTVLCOPT:input-slave for .rus.srt and ETag -> 304
        let m3u_resp = client
            .get(format!("{base}/playlist?hash={info_hash}"))
            .send()
            .await
            .expect("playlist");
        assert_eq!(m3u_resp.status(), StatusCode::OK);
        let etag = m3u_resp
            .headers()
            .get(header::ETAG)
            .expect("etag")
            .to_str()
            .expect("etag str")
            .to_owned();
        let m3u_text = m3u_resp.text().await.expect("m3u text");
        assert!(m3u_text.starts_with("#EXTM3U\n"));
        assert!(m3u_text.contains("#EXTINF:0,episode1.mkv"));
        assert!(m3u_text.contains("#EXTVLCOPT:input-slave="));

        let cached_m3u = client
            .get(format!("{base}/playlist?hash={info_hash}"))
            .header(header::IF_NONE_MATCH, etag)
            .send()
            .await
            .expect("304 playlist");
        assert_eq!(cached_m3u.status(), StatusCode::NOT_MODIFIED);

        // 7. Subtitles endpoint & /playlistall/all.m3u & /download/1 & /stat & /magnets
        let subs: serde_json::Value = client
            .get(format!("{base}/subs/{info_hash}/{mkv_id}"))
            .send()
            .await
            .expect("subs list")
            .json()
            .await
            .expect("subs json");
        assert_eq!(subs.as_array().map(|a| a.len()), Some(1));

        let dl = client
            .get(format!("{base}/download/1"))
            .header(header::RANGE, "bytes=0-1023")
            .send()
            .await
            .expect("download speedtest");
        assert_eq!(dl.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(dl.bytes().await.expect("dl bytes").len(), 1024);

        let stat_text = client
            .get(format!("{base}/stat"))
            .send()
            .await
            .expect("stat")
            .text()
            .await
            .expect("stat body");
        assert!(stat_text.contains(&info_hash));

        let magnets_html = client
            .get(format!("{base}/magnets"))
            .send()
            .await
            .expect("magnets")
            .text()
            .await
            .expect("magnets body");
        assert!(magnets_html.contains(&format!("magnet:?xt=urn:btih:{info_hash}")));
        assert!(state.is_file_viewed(&info_hash, mkv_id));
        assert_eq!(media_mime_type("track.m4a"), "audio/mp4");
        assert_eq!(media_mime_type("track.aac"), "audio/aac");

        let rem_viewed = client
            .post(format!("{base}/viewed"))
            .json(&serde_json::json!({ "action": "rem", "hash": info_hash, "file_index": mkv_id }))
            .send()
            .await
            .expect("rem viewed");
        assert_eq!(rem_viewed.status(), StatusCode::OK);
        assert!(!state.is_file_viewed(&info_hash, mkv_id));

        state.engine.stop().await;
        seeder.stop().await;
    }

    #[tokio::test]
    async fn max_size_and_auth_enforcement_on_play_and_stream() {
        let mut accs = HashMap::new();
        accs.insert("u".to_owned(), "p".to_owned());
        let (base, state, _dir) = spawn_isolated_server_with_auth(Some(accs), 1024).await;
        let client = reqwest::Client::new();

        // Unknown torrent on /play -> 401 when unauthenticated
        let missing_play = client
            .get(format!(
                "{base}/play/08ada5a7a6183aae1e09d831df6748d566095a10/1"
            ))
            .send()
            .await
            .expect("play unauth");
        assert_eq!(missing_play.status(), StatusCode::UNAUTHORIZED);

        // /stream with non-magnet http link -> 400 wrong link when unauth
        let bad_link = client
            .get(format!(
                "{base}/stream?link=http://example.com/a.torrent&play"
            ))
            .send()
            .await
            .expect("bad unauth link");
        assert_eq!(bad_link.status(), StatusCode::BAD_REQUEST);

        // Upload a 4096-byte torrent (> max_size 1024) and verify /play returns 403 Forbidden
        let payload = deterministic_pattern(4096);
        let (tb, hash) = build_multi_file_torrent("BigDir", &[("big.bin", &payload)], 4096);
        let _ = state
            .engine
            .add_torrent_bytes(tb, "Big", "", "", "", true)
            .await
            .expect("add");

        // Pre-authorize /play (unauthenticated allowed for existing torrent) -> hits max_size -> 403
        let oversized = client
            .get(format!("{base}/play/{hash}/1"))
            .send()
            .await
            .expect("oversized play");
        assert_eq!(oversized.status(), StatusCode::FORBIDDEN);

        // Kodi external subtitle probe on `/stream/` / `/stream/subs/` / `/playlist/` / `/play/{hash}/`
        // must never fall through to 200 text/html SPA fallback (which poisons g_directoryCache).
        for probe in [
            "/stream/",
            "/stream/subs/",
            "/playlist/",
            &format!("/play/{hash}/"),
        ] {
            let resp = client
                .get(format!("{base}{probe}"))
                .send()
                .await
                .expect("probe");
            assert!(
                resp.status().is_client_error(),
                "probe {probe} returned unexpected status {}",
                resp.status()
            );
            let ct = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            assert!(
                !ct.contains("text/html"),
                "probe {probe} returned text/html"
            );
        }

        assert_eq!(format_http_date(0), "Thu, 01 Jan 1970 00:00:00 GMT");
        assert_eq!(
            format_http_date(1_700_000_000),
            "Tue, 14 Nov 2023 22:13:20 GMT"
        );

        state.engine.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stream_if_none_match_returns_304_without_viewed_write_or_stream_open() {
        use sha1::{Digest, Sha1};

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
        .expect("state");

        let piece_len = 16 * 1024usize;
        let data = vec![0x42u8; piece_len];
        let digest = Sha1::digest(&data);
        let mut raw = Vec::new();
        raw.extend_from_slice(
            format!(
                "d4:infod6:lengthi{}e4:name9:movie.mkv12:piece lengthi{piece_len}e6:pieces20:",
                data.len()
            )
            .as_bytes(),
        );
        raw.extend_from_slice(&digest);
        raw.extend_from_slice(b"ee");
        let added = state
            .engine
            .add_torrent_bytes(bytes::Bytes::from(raw), "Movie", "", "", "", false)
            .await
            .expect("add torrent");
        let hash = added.hash;
        let expected_etag = format!(
            "\"{}\"",
            hex::encode(format!("{hash}/movie.mkv").as_bytes())
        );

        // Strong ETag match -> 304
        let mut h = HeaderMap::new();
        h.insert(header::IF_NONE_MATCH, expected_etag.parse().unwrap());
        let resp = stream_torrent_file(&state, Method::GET, &h, &hash, 1)
            .await
            .expect("strong 304");
        assert_eq!(resp.status(), StatusCode::NOT_MODIFIED);
        assert!(state.list_viewed_cached(&hash).is_empty());

        // Weak ETag + Range header -> still 304
        let mut h_weak = HeaderMap::new();
        h_weak.insert(
            header::IF_NONE_MATCH,
            format!("W/{expected_etag}").parse().unwrap(),
        );
        h_weak.insert(header::RANGE, "bytes=0-10".parse().unwrap());
        let resp_weak = stream_torrent_file(&state, Method::GET, &h_weak, &hash, 1)
            .await
            .expect("weak 304");
        assert_eq!(resp_weak.status(), StatusCode::NOT_MODIFIED);
        assert!(state.list_viewed_cached(&hash).is_empty());

        // Stale ETag -> HEAD 200 (not 304)
        let mut h_stale = HeaderMap::new();
        h_stale.insert(header::IF_NONE_MATCH, "\"stale\"".parse().unwrap());
        let resp_stale = stream_torrent_file(&state, Method::HEAD, &h_stale, &hash, 1)
            .await
            .expect("stale HEAD");
        assert_eq!(resp_stale.status(), StatusCode::OK);
        assert!(state.list_viewed_cached(&hash).is_empty());

        state.engine.stop().await;
    }
}
