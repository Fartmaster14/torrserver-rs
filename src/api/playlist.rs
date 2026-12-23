use std::time::Duration;

use axum::{
    Json,
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header},
    response::{Html, IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;

use crate::{
    api::stream::{RangeParseError, parse_byte_range},
    error::AppError,
    models::{TorrentStatus, Viewed},
    state::AppState,
};

#[derive(Deserialize)]
pub struct PlaylistQuery {
    #[serde(default)]
    hash: String,
    #[serde(default)]
    fromlast: Option<String>,
    #[serde(default)]
    index: String,
}

#[derive(Deserialize)]
pub struct AllPlaylistQuery {
    #[serde(default)]
    category: String,
    #[serde(default)]
    search: String,
}

#[derive(Deserialize)]
pub struct SubsQuery {
    #[serde(default)]
    track: Option<i32>,
    #[serde(default)]
    format: Option<String>,
}

/// Computes the media base URL (`http(s)://host`) from incoming request headers.
/// Only trusts `X-Forwarded-*` headers when the direct TCP peer is loopback.
pub fn media_base_url(
    headers: &HeaderMap,
    connect_ip: Option<std::net::IpAddr>,
    is_tls: bool,
    port: u16,
) -> String {
    let scheme = crate::api::extract_forwarded_proto(headers, connect_ip, is_tls);
    let host = crate::api::extract_forwarded_host(headers, connect_ip, port);
    format!("{scheme}://{host}")
}

fn sanitize_m3u_attr(raw: &str) -> String {
    raw.chars()
        .filter(|&c| c != '\r' && c != '\n' && c != '"')
        .collect()
}

pub(crate) fn etag_matches(if_none_match: &str, current_etag: &str) -> bool {
    if_none_match.split(',').any(|raw| {
        let candidate = raw.trim();
        candidate == "*"
            || candidate == current_etag
            || candidate
                .strip_prefix("W/")
                .map(str::trim)
                .is_some_and(|weak| weak == current_etag)
    })
}

/// Builds an M3U response with `ETag`, `If-None-Match` -> `304`, and download filename headers.
pub fn send_m3u(req_headers: &HeaderMap, name: &str, hash: &str, m3u: String) -> Response {
    let file_name = if name.trim().is_empty() {
        "playlist.m3u".to_owned()
    } else {
        let cleaned = name.replace(['"', '\r', '\n', '/', '\\'], "");
        if cleaned.to_ascii_lowercase().ends_with(".m3u")
            || cleaned.to_ascii_lowercase().ends_with(".m3u8")
        {
            cleaned
        } else {
            format!("{cleaned}.m3u")
        }
    };

    let mut out_headers = HeaderMap::new();
    out_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("audio/x-mpegurl"),
    );
    out_headers.insert(header::CONNECTION, HeaderValue::from_static("close"));
    if let Ok(disp) = HeaderValue::from_str(&format!("attachment; filename=\"{file_name}\"")) {
        out_headers.insert(header::CONTENT_DISPOSITION, disp);
    }

    if !hash.is_empty() {
        let tag_digest = fnv1a_64(&format!("{hash}/{file_name}\n{m3u}"));
        let etag = format!("\"{hash}-{tag_digest:016x}\"");
        if let Ok(val) = HeaderValue::from_str(&etag) {
            out_headers.insert(header::ETAG, val);
        }
        if let Some(inm) = req_headers
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
            && etag_matches(inm, &etag)
        {
            return (StatusCode::NOT_MODIFIED, out_headers).into_response();
        }
    }

    (StatusCode::OK, out_headers, m3u).into_response()
}

/// Formats M3U entries (excluding `#EXTM3U` header) for a single torrent.
pub fn format_torrent_m3u_entries(
    status: &TorrentStatus,
    base_url: &str,
    viewed: &[Viewed],
    from_last: bool,
    start_index: Option<i32>,
) -> String {
    let mut from_pos = 0usize;
    if let Some(id) = start_index {
        if let Some(pos) = status.file_stats.iter().position(|f| f.id == id) {
            from_pos = pos;
        }
    } else if from_last
        && let Some(max_viewed_id) = viewed
            .iter()
            .filter(|v| v.hash.eq_ignore_ascii_case(&status.hash))
            .map(|v| v.file_index)
            .max()
        && let Some(pos) = status.file_stats.iter().position(|f| f.id == max_viewed_id)
    {
        from_pos = pos;
    }

    let mut out = String::new();
    for file in status.file_stats.iter().skip(from_pos) {
        if !is_playable_media(&file.path) {
            continue;
        }
        let base_name = file_basename(&file.path);
        out.push_str("#EXTINF:0,");
        out.push_str(&base_name);
        out.push('\n');

        let namesakes = find_file_namesakes(&status.file_stats, file);
        if !namesakes.is_empty() {
            let slave_urls: Vec<String> = namesakes
                .into_iter()
                .map(|ns| {
                    let sname = file_basename(&ns.path);
                    format!(
                        "{base_url}/stream/{}?link={}&index={}&play",
                        escape_path_segment(&sname),
                        status.hash,
                        ns.id
                    )
                })
                .collect();
            out.push_str("#EXTVLCOPT:input-slave=");
            out.push_str(&slave_urls.join("#"));
            out.push('\n');
        }

        out.push_str(&format!(
            "{base_url}/stream/{}?link={}&index={}&play\n",
            escape_path_segment(&base_name),
            status.hash,
            file.id
        ));
    }
    out
}

/// `GET /playlist` and `GET /playlist/{*fname}`.
pub async fn handle_playlist(
    State(state): State<AppState>,
    peer_ip: Option<axum::Extension<crate::auth::PeerIp>>,
    tls_conn: Option<axum::Extension<crate::tls::TlsConnection>>,
    auth_ctx: Option<axum::Extension<crate::auth::AuthContext>>,
    headers: HeaderMap,
    fname: Option<Path<String>>,
    Query(query): Query<PlaylistQuery>,
) -> Result<Response, AppError> {
    let hash = query.hash.trim().to_ascii_lowercase();
    if hash.is_empty() {
        return Err(AppError::bad_request("hash is empty"));
    }

    if !state.engine.has_torrent(&hash) {
        if auth_ctx.is_some_and(|ctx| ctx.0.required && ctx.0.user.is_none()) {
            return Ok(crate::auth::unauthorized_response());
        }
        return Ok(StatusCode::NOT_FOUND.into_response());
    }

    let timeout_secs = state.settings.read().torrent_disconnect_timeout.max(5) as u64;
    let status = state
        .engine
        .wait_for_info(&hash, Duration::from_secs(timeout_secs))
        .await
        .map_err(|err| AppError::internal(err.to_string()))?;

    let viewed = state.list_viewed_cached(&hash);
    let start_index = query.index.parse::<i32>().ok();
    let from_last = query.fromlast.is_some();
    let base_url = media_base_url(
        &headers,
        peer_ip.and_then(|p| p.0.0),
        tls_conn.is_some(),
        state.config.port,
    );

    let body = format!(
        "#EXTM3U\n{}",
        format_torrent_m3u_entries(&status, &base_url, &viewed, from_last, start_index)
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

    Ok(send_m3u(&headers, &name, &status.hash, body))
}

/// `GET /playlistall/all.m3u`.
pub async fn handle_playlist_all(
    State(state): State<AppState>,
    peer_ip: Option<axum::Extension<crate::auth::PeerIp>>,
    tls_conn: Option<axum::Extension<crate::tls::TlsConnection>>,
    headers: HeaderMap,
    Query(query): Query<AllPlaylistQuery>,
) -> Response {
    let mut torrents = state.engine.list_torrents();
    if !query.category.is_empty() || !query.search.is_empty() {
        let cat = query.category.as_str();
        let needle = query.search.to_ascii_lowercase();
        torrents.retain(|t| {
            let cat_ok = if cat == "uncategorized" {
                t.category.is_empty()
            } else if !cat.is_empty() {
                t.category == cat
            } else {
                true
            };
            let search_ok = needle.is_empty() || t.title.to_ascii_lowercase().contains(&needle);
            cat_ok && search_ok
        });
    }

    let merge_all = state.settings.read().merge_all_m3u;
    let base_url = media_base_url(
        &headers,
        peer_ip.and_then(|p| p.0.0),
        tls_conn.is_some(),
        state.config.port,
    );
    let mut m3u = String::from("#EXTM3U\n");
    let mut combined_hash = String::new();

    for t in &torrents {
        if merge_all {
            m3u.push_str(&format_torrent_m3u_entries(t, &base_url, &[], false, None));
        } else {
            m3u.push_str("#EXTINF:0");
            if !t.poster.is_empty() {
                let safe_poster = sanitize_m3u_attr(&t.poster);
                m3u.push_str(&format!(" tvg-logo=\"{safe_poster}\""));
            }
            let display = sanitize_m3u_attr(if t.title.is_empty() {
                &t.hash
            } else {
                &t.title
            });
            m3u.push_str(&format!(" type=\"playlist\",{display}\n"));
            m3u.push_str(&format!(
                "{base_url}/stream/{}.m3u?link={}&m3u&fn=file.m3u\n",
                escape_path_segment(&display),
                t.hash
            ));
        }
        combined_hash.push_str(&t.hash);
    }

    send_m3u(&headers, "all.m3u", &combined_hash, m3u)
}

const MAX_DOWNLOAD_SPEEDTEST_MB: u64 = 4096;
const MAX_SUBTITLE_BYTES: usize = 16 * 1024 * 1024;

fn escape_html(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

/// `GET` / `HEAD /download/{size}` synthetic zero-byte speed-test endpoint with `Range` support.
pub async fn handle_download_speedtest(
    method: Method,
    headers: HeaderMap,
    Path(size_mb): Path<String>,
) -> Result<Response, AppError> {
    let mb: u64 = size_mb
        .parse()
        .map_err(|_| AppError::bad_request("invalid size parameter"))?;
    if mb == 0 || mb > MAX_DOWNLOAD_SPEEDTEST_MB {
        return Err(AppError::bad_request("size must be between 1 and 4096 MB"));
    }
    let total_len = mb * 1024 * 1024;

    let range_hdr = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let parsed_range = match parse_byte_range(range_hdr, total_len) {
        Ok(r) => r,
        Err(RangeParseError::NotSatisfiable) => {
            let mut h = HeaderMap::new();
            if let Ok(v) = HeaderValue::from_str(&format!("bytes */{total_len}")) {
                h.insert(header::CONTENT_RANGE, v);
            }
            return Ok((StatusCode::RANGE_NOT_SATISFIABLE, h).into_response());
        }
    };

    let (status_code, start, end) = match parsed_range {
        Some(r) => (StatusCode::PARTIAL_CONTENT, r.start, r.end),
        None => (StatusCode::OK, 0, total_len.saturating_sub(1)),
    };
    let content_len = if total_len == 0 { 0 } else { end - start + 1 };

    let mut out_headers = HeaderMap::new();
    out_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    out_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    out_headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&content_len.to_string())
            .unwrap_or_else(|_| HeaderValue::from_static("0")),
    );
    if status_code == StatusCode::PARTIAL_CONTENT
        && let Ok(cr) = HeaderValue::from_str(&format!("bytes {start}-{end}/{total_len}"))
    {
        out_headers.insert(header::CONTENT_RANGE, cr);
    }

    if method == Method::HEAD {
        return Ok((status_code, out_headers).into_response());
    }

    let reader = tokio::io::repeat(0u8).take(content_len);
    let stream = ReaderStream::with_capacity(reader, 64 * 1024);
    Ok((status_code, out_headers, Body::from_stream(stream)).into_response())
}

/// `GET /stat` human-readable engine statistics.
pub async fn handle_stat(State(state): State<AppState>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        state.engine.stat_text(),
    )
}

/// `GET /magnets` HTML page listing stored magnet links.
pub async fn handle_magnets(State(state): State<AppState>) -> Html<String> {
    let recs = state.engine.list_db_records();
    let mut html = String::from("<div>");
    for rec in recs {
        let mut mag = format!("magnet:?xt=urn:btih:{}", rec.hash);
        if !rec.title.is_empty() {
            let dn: String = url::form_urlencoded::byte_serialize(rec.title.as_bytes()).collect();
            mag.push_str("&dn=");
            mag.push_str(&dn);
        }
        for tr in &rec.trackers {
            let enc: String = url::form_urlencoded::byte_serialize(tr.as_bytes()).collect();
            mag.push_str("&tr=");
            mag.push_str(&enc);
        }
        let escaped_href = escape_html(&mag);
        let escaped_text = escape_html(&format!("magnet:?xt=urn:btih:{}", rec.hash));
        html.push_str(&format!(
            "<p><a href='{escaped_href}'>{escaped_text}</a></p>"
        ));
    }
    html.push_str("</div>");
    Html(html)
}

/// `GET /subs/{hash}/{id}` external subtitles listing/fetch.
pub async fn handle_subs(
    State(state): State<AppState>,
    auth_ctx: Option<axum::Extension<crate::auth::AuthContext>>,
    Path((hash, id)): Path<(String, i32)>,
    Query(query): Query<SubsQuery>,
) -> Result<Response, AppError> {
    let key = hash.to_ascii_lowercase();
    if !state.engine.has_torrent(&key) {
        if auth_ctx.is_some_and(|ctx| ctx.0.required && ctx.0.user.is_none()) {
            return Ok(crate::auth::unauthorized_response());
        }
        return Ok(StatusCode::NOT_FOUND.into_response());
    }
    let files = state.engine.resolve_file_map(&key);
    let Some(video_file) = files.iter().find(|f| f.ts_id == id) else {
        return Ok(Json(Vec::<Value>::new()).into_response());
    };

    let stem = file_stem(&video_file.path);
    let sub_tracks: Vec<_> = files
        .iter()
        .filter(|f| {
            f.ts_id != id && is_subtitle_ext(&f.path) && contains_whole_name(&f.path, &stem)
        })
        .collect();

    if let Some(track_idx) = query.track {
        let Some(track_file) = sub_tracks.iter().find(|f| f.ts_id == track_idx) else {
            return Ok(StatusCode::NOT_FOUND.into_response());
        };
        let (mut stream, mapped, _) = state
            .engine
            .open_stream_with_info(&key, track_file.ts_id)
            .await
            .map_err(|err| AppError::internal(err.to_string()))?;
        stream
            .seek(std::io::SeekFrom::Start(0))
            .await
            .map_err(|err| AppError::internal(err.to_string()))?;
        if mapped.length < 0 {
            return Err(AppError::internal("invalid subtitle length"));
        }
        if mapped.length > MAX_SUBTITLE_BYTES as i64 {
            return Err(AppError::payload_too_large(
                "subtitle file exceeds 16 MiB limit",
            ));
        }
        let cap = usize::try_from(mapped.length)
            .unwrap_or(0)
            .min(MAX_SUBTITLE_BYTES);
        let mut raw = Vec::with_capacity(cap);
        stream
            .take((MAX_SUBTITLE_BYTES + 1) as u64)
            .read_to_end(&mut raw)
            .await
            .map_err(|err| AppError::internal(format!("failed reading subtitle stream: {err}")))?;
        if raw.len() > MAX_SUBTITLE_BYTES {
            return Err(AppError::payload_too_large(
                "subtitle file exceeds 16 MiB limit",
            ));
        }
        let text = String::from_utf8_lossy(&raw).into_owned();
        let want_original = query.format.as_deref() == Some("original");
        if want_original {
            return Ok((
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
                text,
            )
                .into_response());
        }
        let vtt = if text.trim_start().starts_with("WEBVTT") {
            text
        } else {
            srt_to_vtt(&text)
        };
        return Ok((
            StatusCode::OK,
            [(
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("text/vtt; charset=utf-8"),
            )],
            vtt,
        )
            .into_response());
    }

    let items: Vec<Value> = sub_tracks
        .into_iter()
        .map(|f| {
            json!({
                "index": f.ts_id,
                "label": file_basename(&f.path),
                "url": format!("/subs/{key}/{id}?track={}", f.ts_id)
            })
        })
        .collect();
    Ok(Json(items).into_response())
}

/// `GET /ffp/{hash}/{id}` ffprobe probe fallback when external ffprobe is disabled.
pub async fn handle_ffp(
    State(state): State<AppState>,
    Path((hash, _id)): Path<(String, i32)>,
) -> Response {
    if !state.engine.has_torrent(&hash) {
        return StatusCode::NOT_FOUND.into_response();
    }
    Json(json!({ "available": false })).into_response()
}

pub(crate) fn is_playable_media(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    const EXTS: &[&str] = &[
        // extVideo (37)
        ".3g2", ".3gp", ".aaf", ".asf", ".avchd", ".avi", ".drc", ".dv", ".flv", ".iso", ".m2ts",
        ".m2v", ".m4p", ".m4v", ".mkv", ".mng", ".mov", ".mp2", ".mp4", ".mpe", ".mpeg", ".mpg",
        ".mpv", ".mts", ".mxf", ".nsv", ".ogv", ".qt", ".rm", ".rmvb", ".roq", ".svi", ".ts",
        ".vob", ".webm", ".wmv", ".yuv",
        // extAudio (31) + modern lossless/surround extensions
        ".aac", ".ac3", ".aiff", ".ape", ".au", ".dff", ".dsf", ".flac", ".gsm", ".it", ".m3u",
        ".m4a", ".mid", ".mod", ".mp3", ".mpa", ".mpga", ".oga", ".ogg", ".opus", ".pls", ".ra",
        ".s3m", ".sid", ".spx", ".wav", ".weba", ".wma", ".wv", ".wvc", ".xm", ".eac3", ".dts",
        ".alac",
    ];
    EXTS.iter().any(|ext| lower.ends_with(ext))
}

fn is_subtitle_ext(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    [".srt", ".vtt", ".ass", ".ssa", ".sub"]
        .iter()
        .any(|ext| lower.ends_with(ext))
}

fn is_subtitle_or_ext_audio_ext(path: &str) -> bool {
    const EXTS: &[&str] = &[
        "srt", "vtt", "ass", "ssa", "sub", "idx", "sup", "mka", "ac3", "eac3", "dts", "aac",
        "flac", "mp3", "ogg", "opus", "wav", "m4a",
    ];
    path.rsplit('.')
        .next()
        .is_some_and(|ext| EXTS.iter().any(|&known| ext.eq_ignore_ascii_case(known)))
}

fn find_file_namesakes<'a>(
    files: &'a [crate::models::TorrentFileStat],
    target: &crate::models::TorrentFileStat,
) -> Vec<&'a crate::models::TorrentFileStat> {
    let stem = file_stem(&target.path);
    if stem.is_empty() {
        return Vec::new();
    }
    files
        .iter()
        .filter(|f| {
            f.id != target.id
                && is_subtitle_or_ext_audio_ext(&f.path)
                && contains_whole_name(&f.path, &stem)
        })
        .collect()
}

fn contains_whole_name(path: &str, name: &str) -> bool {
    if name.is_empty() {
        return false;
    }
    let mut start = 0usize;
    while let Some(rel) = path[start..].find(name) {
        let match_start = start + rel;
        let end = match_start + name.len();
        let prev_is_alnum = path[..match_start]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_alphanumeric());
        let next_is_alnum = path[end..]
            .chars()
            .next()
            .is_some_and(|c| c.is_alphanumeric());
        if !prev_is_alnum && !next_is_alnum {
            return true;
        }
        let step = path[match_start..].chars().next().map_or(1, char::len_utf8);
        start = match_start + step;
    }
    false
}

fn file_basename(path: &str) -> String {
    path.rsplit('/').next().unwrap_or(path).to_owned()
}

fn file_stem(path: &str) -> String {
    let base = file_basename(path);
    match base.rfind('.') {
        Some(idx) if idx > 0 => base[..idx].to_owned(),
        _ => base,
    }
}

pub(crate) fn escape_path_segment(seg: &str) -> String {
    url::form_urlencoded::byte_serialize(seg.as_bytes())
        .collect::<String>()
        .replace('+', "%20")
}

fn fnv1a_64(input: &str) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in input.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn srt_to_vtt(srt: &str) -> String {
    let mut out = String::from("WEBVTT\n\n");
    for line in srt.lines() {
        if line.contains("-->") {
            out.push_str(&line.replace(',', "."));
        } else {
            out.push_str(line);
        }
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{TorrentFileStat, TorrentStat};

    #[test]
    fn m3u_formatting_fromlast_start_index_and_namesake_subtitles() {
        let files = vec![
            TorrentFileStat {
                id: 1,
                path: "Season1/Episode1.mkv".to_owned(),
                length: 1000,
            },
            TorrentFileStat {
                id: 2,
                path: "Season1/Episode2.mkv".to_owned(),
                length: 1000,
            },
            TorrentFileStat {
                id: 3,
                path: "Season1/Episode2.srt".to_owned(),
                length: 100,
            },
        ];
        let status = TorrentStatus {
            hash: "abcdef0123456789abcdef0123456789abcdef01".to_owned(),
            name: "Season1".to_owned(),
            title: "Season1".to_owned(),
            category: String::new(),
            poster: String::new(),
            data: String::new(),
            timestamp: 0,
            torrs_hash: String::new(),
            stat: TorrentStat::TorrentInDB,
            stat_string: String::new(),
            loaded_size: 0,
            torrent_size: 0,
            preloaded_bytes: 0,
            preload_size: 0,
            download_speed: 0.0,
            upload_speed: 0.0,
            total_peers: 0,
            pending_peers: 0,
            active_peers: 0,
            connected_seeders: 0,
            half_open_peers: 0,
            bytes_written: 0,
            bytes_written_data: 0,
            bytes_read: 0,
            bytes_read_data: 0,
            bytes_read_useful_data: 0,
            chunks_written: 0,
            chunks_read: 0,
            chunks_read_useful: 0,
            chunks_read_wasted: 0,
            pieces_dirtied_good: 0,
            pieces_dirtied_bad: 0,
            duration_seconds: 0.0,
            bit_rate: String::new(),
            file_stats: files.into(),
        };

        let viewed = vec![Viewed {
            hash: status.hash.clone(),
            file_index: 2,
            timecode: 10.0,
        }];
        let m3u_from_last =
            format_torrent_m3u_entries(&status, "http://127.0.0.1:8090", &viewed, true, None);
        assert!(!m3u_from_last.contains("Episode1.mkv"));
        assert!(m3u_from_last.contains("Episode2.mkv"));
        assert!(m3u_from_last.contains("#EXTVLCOPT:input-slave="));
        assert!(m3u_from_last.contains("Episode2.srt"));
        for line in m3u_from_last.lines() {
            if line.starts_with("#EXTVLCOPT:input-slave=") {
                assert!(!line.ends_with('#'), "unexpected trailing # in {line}");
            }
        }

        let m3u_idx =
            format_torrent_m3u_entries(&status, "http://127.0.0.1:8090", &[], false, Some(1));
        assert!(m3u_idx.contains("Episode1.mkv"));
        assert!(m3u_idx.contains("Episode2.mkv"));
    }

    #[test]
    fn send_m3u_handles_etag_and_if_none_match() {
        let req_headers = HeaderMap::new();
        let resp = send_m3u(
            &req_headers,
            "My\"Movie\n",
            "deadbeef",
            "#EXTM3U\n".to_owned(),
        );
        assert_eq!(resp.status(), StatusCode::OK);
        let etag = resp
            .headers()
            .get(header::ETAG)
            .and_then(|v| v.to_str().ok())
            .expect("etag")
            .to_owned();
        let disp = resp
            .headers()
            .get(header::CONTENT_DISPOSITION)
            .and_then(|v| v.to_str().ok())
            .expect("disp");
        assert!(disp.contains("MyMovie.m3u"));

        let mut cached_req = HeaderMap::new();
        cached_req.insert(
            header::IF_NONE_MATCH,
            HeaderValue::from_str(&etag).expect("hdr"),
        );
        let not_mod = send_m3u(&cached_req, "MyMovie", "deadbeef", "#EXTM3U\n".to_owned());
        assert_eq!(not_mod.status(), StatusCode::NOT_MODIFIED);

        let mut weak_and_list = HeaderMap::new();
        weak_and_list.insert(
            header::IF_NONE_MATCH,
            HeaderValue::from_str(&format!("\"other\", W/{etag}")).expect("hdr"),
        );
        let weak_not_mod = send_m3u(
            &weak_and_list,
            "MyMovie",
            "deadbeef",
            "#EXTM3U\n".to_owned(),
        );
        assert_eq!(weak_not_mod.status(), StatusCode::NOT_MODIFIED);

        let default_name = send_m3u(&HeaderMap::new(), "", "", "#EXTM3U\n".to_owned());
        assert_eq!(default_name.status(), StatusCode::OK);
        assert!(
            default_name
                .headers()
                .get(header::CONTENT_DISPOSITION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .contains("playlist.m3u")
        );
    }

    #[test]
    fn helpers_convert_srt_and_detect_media_and_names() {
        let vtt = srt_to_vtt("1\n00:00:01,000 --> 00:00:02,500\nHello, world\n");
        assert!(vtt.starts_with("WEBVTT"));
        assert!(vtt.contains("00:00:01.000 --> 00:00:02.500"));
        assert!(vtt.contains("Hello, world"));

        assert!(is_playable_media("movie.MKV"));
        assert!(!is_playable_media("readme.txt"));
        assert!(is_subtitle_ext("subs.vtt"));
        assert!(!is_subtitle_ext("video.mp4"));
        assert!(contains_whole_name("dir/Movie.en.srt", "Movie"));
        assert!(!contains_whole_name("dir/Movie2.srt", "Movie"));
        assert!(!contains_whole_name("dir/MyMovie.srt", "Movie"));
        // Cyrillic UTF-8 boundary check: advance must never panic mid-codepoint.
        assert!(!contains_whole_name("серия_Фильм2.srt", "Фильм"));
        assert!(!contains_whole_name("СуперФильм/серия.srt", "Фильм"));
        assert!(contains_whole_name("Супер/Фильм.2026.ru.srt", "Фильм"));

        let files = vec![
            crate::models::TorrentFileStat {
                id: 1,
                path: "Movie.mkv".to_owned(),
                length: 1000,
            },
            crate::models::TorrentFileStat {
                id: 2,
                path: "Movie.mp4".to_owned(),
                length: 900,
            },
            crate::models::TorrentFileStat {
                id: 3,
                path: "Movie.en.srt".to_owned(),
                length: 50,
            },
            crate::models::TorrentFileStat {
                id: 4,
                path: "Movie.mka".to_owned(),
                length: 200,
            },
        ];
        let namesakes = find_file_namesakes(&files, &files[0]);
        let ids: Vec<i32> = namesakes.iter().map(|f| f.id).collect();
        assert_eq!(ids, vec![3, 4]);

        assert_eq!(escape_html("a&b<c>'d\"e"), "a&amp;b&lt;c&gt;&#39;d&quot;e");

        let mut h = HeaderMap::new();
        h.insert("x-forwarded-proto", HeaderValue::from_static("https"));
        h.insert(
            "x-forwarded-host",
            HeaderValue::from_static("proxy.example.com, internal.local"),
        );
        h.insert(header::HOST, HeaderValue::from_static("ts.example.com"));
        // Loopback peer trusts X-Forwarded-*; non-loopback or unknown peer ignores X-Forwarded-*.
        let loopback = Some("127.0.0.1".parse().unwrap());
        let remote = Some("198.51.100.10".parse().unwrap());
        assert_eq!(
            media_base_url(&h, loopback, false, 8090),
            "https://proxy.example.com"
        );
        assert_eq!(
            media_base_url(&h, remote, false, 8090),
            "http://ts.example.com"
        );
        assert_eq!(
            media_base_url(&h, None, false, 8090),
            "http://ts.example.com"
        );
        assert_eq!(
            media_base_url(&h, remote, true, 8090),
            "https://ts.example.com"
        );
        assert_eq!(
            media_base_url(&HeaderMap::new(), loopback, false, 8090),
            "http://127.0.0.1:8090"
        );
        assert_eq!(
            media_base_url(&HeaderMap::new(), loopback, true, 8090),
            "https://127.0.0.1:8090"
        );
    }

    #[tokio::test]
    async fn download_speedtest_rejects_zero_and_oversized_bounds() {
        let zero = handle_download_speedtest(Method::GET, HeaderMap::new(), Path("0".to_owned()))
            .await
            .unwrap_err();
        assert_eq!(zero.status, StatusCode::BAD_REQUEST);

        let huge =
            handle_download_speedtest(Method::GET, HeaderMap::new(), Path("4097".to_owned()))
                .await
                .unwrap_err();
        assert_eq!(huge.status, StatusCode::BAD_REQUEST);

        let ok = handle_download_speedtest(Method::HEAD, HeaderMap::new(), Path("1".to_owned()))
            .await
            .expect("1 MB HEAD");
        assert_eq!(ok.status(), StatusCode::OK);
    }

    #[test]
    fn go_extended_media_extensions_appear_in_m3u_with_original_ids() {
        assert!(is_playable_media("disc/movie.iso"));
        assert!(is_playable_media("album/track.ape"));
        assert!(is_playable_media("video/sample.rmvb"));
        assert!(is_playable_media("audio/song.dsf"));
        assert!(!is_playable_media("subs/eng.srt"));

        let status = TorrentStatus {
            hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            name: "Mixed".to_owned(),
            title: "Mixed".to_owned(),
            category: String::new(),
            poster: String::new(),
            data: String::new(),
            timestamp: 0,
            torrs_hash: String::new(),
            stat: TorrentStat::TorrentInDB,
            stat_string: String::new(),
            loaded_size: 0,
            torrent_size: 0,
            preloaded_bytes: 0,
            preload_size: 0,
            download_speed: 0.0,
            upload_speed: 0.0,
            total_peers: 0,
            pending_peers: 0,
            active_peers: 0,
            connected_seeders: 0,
            half_open_peers: 0,
            bytes_written: 0,
            bytes_written_data: 0,
            bytes_read: 0,
            bytes_read_data: 0,
            bytes_read_useful_data: 0,
            chunks_written: 0,
            chunks_read: 0,
            chunks_read_useful: 0,
            chunks_read_wasted: 0,
            pieces_dirtied_good: 0,
            pieces_dirtied_bad: 0,
            duration_seconds: 0.0,
            bit_rate: String::new(),
            file_stats: vec![
                crate::models::TorrentFileStat {
                    id: 1,
                    path: "Mixed/readme.nfo".to_owned(),
                    length: 100,
                },
                crate::models::TorrentFileStat {
                    id: 2,
                    path: "Mixed/disc.iso".to_owned(),
                    length: 4096,
                },
                crate::models::TorrentFileStat {
                    id: 3,
                    path: "Mixed/track.ape".to_owned(),
                    length: 2048,
                },
            ]
            .into(),
        };
        let m3u = format_torrent_m3u_entries(&status, "http://127.0.0.1:8090", &[], false, None);
        assert!(m3u.contains("index=2&play"), "missing .iso entry: {m3u}");
        assert!(m3u.contains("index=3&play"), "missing .ape entry: {m3u}");
        assert!(
            !m3u.contains("index=1&play"),
            "non-media .nfo must be skipped"
        );
    }
}
