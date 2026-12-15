use axum::{
    Json,
    body::Bytes,
    extract::{Multipart, State},
    http::StatusCode,
    response::IntoResponse,
};
use serde::Deserialize;

use crate::{
    api::parse_go_json,
    error::AppError,
    models::{TorrentStatus, deserialize_null_default},
    state::AppState,
};

#[derive(Deserialize)]
pub(crate) struct TorrentsReq {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    action: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    link: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    hash: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    title: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    category: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    poster: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    data: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    save_to_db: bool,
}

/// `POST /torrents` handler (`add`, `get`, `set`, `rem`, `list`, `drop`, `wipe`).
pub async fn handle_torrents(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<impl IntoResponse, AppError> {
    let req: TorrentsReq = parse_go_json(&body)
        .map_err(|err| AppError::bad_request(format!("invalid torrents JSON: {err}")))?;

    match req.action.as_str() {
        "add" => {
            let clean_link = req.link.trim().replace("&amp;", "&");
            if clean_link.is_empty() {
                return Err(AppError::bad_request("link is empty"));
            }
            if req.save_to_db && state.config.read_only {
                return Err(AppError::forbidden("read-only DB mode"));
            }
            let status = state
                .engine
                .add_torrent(
                    &clean_link,
                    &req.title,
                    &req.poster,
                    &req.category,
                    &req.data,
                    req.save_to_db,
                )
                .await
                .map_err(|err| AppError::bad_request(err.to_string()))?;
            Ok(Json(status).into_response())
        }
        "get" => {
            if req.hash.trim().is_empty() {
                return Err(AppError::bad_request("hash is empty"));
            }
            match state.engine.get_or_wake_status(&req.hash) {
                Some(st) => Ok(Json(st).into_response()),
                None => Ok(StatusCode::NOT_FOUND.into_response()),
            }
        }
        "set" => {
            if req.hash.trim().is_empty() {
                return Err(AppError::bad_request("hash is empty"));
            }
            if state.config.read_only {
                return Err(AppError::forbidden("read-only DB mode"));
            }
            state.engine.set_torrent(
                &req.hash,
                &req.title,
                &req.poster,
                &req.category,
                &req.data,
            )?;
            Ok(StatusCode::OK.into_response())
        }
        "rem" => {
            if req.hash.trim().is_empty() {
                return Err(AppError::bad_request("hash is empty"));
            }
            if state.config.read_only {
                return Err(AppError::forbidden("read-only DB mode"));
            }
            state.engine.remove_torrent(&req.hash).await?;
            Ok(StatusCode::OK.into_response())
        }
        "list" => {
            let list = state.engine.list_torrents();
            Ok(Json(list).into_response())
        }
        "drop" => {
            if req.hash.trim().is_empty() {
                return Err(AppError::bad_request("hash is empty"));
            }
            state.engine.drop_torrent(&req.hash).await?;
            Ok(StatusCode::OK.into_response())
        }
        "wipe" => {
            if state.config.read_only {
                return Err(AppError::forbidden("read-only DB mode"));
            }
            state.engine.wipe_all().await?;
            Ok(StatusCode::OK.into_response())
        }
        "" => Err(AppError::bad_request("action is empty")),
        other => Err(AppError::bad_request(format!("unknown action: {other:?}"))),
    }
}

/// `POST /torrent/upload` multipart `.torrent` upload handler.
pub async fn handle_upload(
    State(state): State<AppState>,
    mut multipart: Multipart,
) -> Result<impl IntoResponse, AppError> {
    let mut save = false;
    let mut title = String::new();
    let mut category = String::new();
    let mut poster = String::new();
    let mut data = String::new();
    let mut uploaded_files: Vec<bytes::Bytes> = Vec::new();

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|err| AppError::bad_request(format!("invalid multipart body: {err}")))?
    {
        let name = field.name().unwrap_or_default().to_owned();
        let has_filename = field.file_name().is_some();

        if has_filename || name == "file" {
            let file_bytes = field.bytes().await.map_err(|err| {
                AppError::bad_request(format!("failed reading uploaded file: {err}"))
            })?;
            if !file_bytes.is_empty() {
                uploaded_files.push(file_bytes);
            }
            continue;
        }

        let text = field
            .text()
            .await
            .map_err(|err| AppError::bad_request(format!("invalid multipart text field: {err}")))?;
        match name.as_str() {
            "save" => save = !text.is_empty() && text != "false" && text != "0",
            "title" => title = text,
            "category" => category = text,
            "poster" => poster = text,
            "data" => data = text,
            _ => {}
        }
    }

    if uploaded_files.is_empty() {
        return Err(AppError::bad_request("no .torrent file uploaded"));
    }
    if save && state.config.read_only {
        return Err(AppError::forbidden("read-only DB mode"));
    }

    let mut statuses: Vec<TorrentStatus> = Vec::with_capacity(uploaded_files.len());
    for file_bytes in uploaded_files {
        let st = state
            .engine
            .add_torrent_bytes(file_bytes, &title, &poster, &category, &data, save)
            .await
            .map_err(|err| AppError::bad_request(format!("invalid .torrent upload: {err}")))?;
        statuses.push(st);
    }

    if statuses.len() == 1 {
        Ok(Json(statuses.into_iter().next()).into_response())
    } else {
        Ok(Json(statuses).into_response())
    }
}

#[cfg(test)]
mod tests {
    use reqwest::header::CONTENT_TYPE;
    use serde_json::{Value, json};
    use tempfile::TempDir;
    use tokio::net::TcpListener;

    use crate::{
        api::build_router,
        state::{AppConfig, AppState},
    };

    fn build_multipart_body(
        boundary: &str,
        fields: &[(&str, &str)],
        files: &[(&str, &str, &[u8])],
    ) -> Vec<u8> {
        let mut body = Vec::new();
        for (name, val) in fields {
            body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
            body.extend_from_slice(
                format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n{val}\r\n")
                    .as_bytes(),
            );
        }
        for (field, filename, data) in files {
            body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
            body.extend_from_slice(
                format!(
                    "Content-Disposition: form-data; name=\"{field}\"; filename=\"{filename}\"\r\n\
                     Content-Type: application/x-bittorrent\r\n\r\n"
                )
                .as_bytes(),
            );
            body.extend_from_slice(data);
            body.extend_from_slice(b"\r\n");
        }
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
        body
    }

    fn build_single_torrent(name: &str, size: usize) -> (bytes::Bytes, String) {
        use sha1::{Digest, Sha1};
        let payload = vec![0x5Au8; size];
        let piece_len = 16 * 1024usize;
        let mut pieces_sha1 = Vec::new();
        for chunk in payload.chunks(piece_len) {
            pieces_sha1.extend_from_slice(&Sha1::digest(chunk));
        }

        let mut info = Vec::new();
        info.extend_from_slice(b"d");
        info.extend_from_slice(format!("6:lengthi{}e", payload.len()).as_bytes());
        info.extend_from_slice(format!("4:name{}:{}", name.len(), name).as_bytes());
        info.extend_from_slice(format!("12:piece lengthi{piece_len}e").as_bytes());
        info.extend_from_slice(format!("6:pieces{}:", pieces_sha1.len()).as_bytes());
        info.extend_from_slice(&pieces_sha1);
        info.extend_from_slice(b"e");
        let hash = hex::encode(Sha1::digest(&info));

        let mut raw = Vec::new();
        raw.extend_from_slice(b"d4:info");
        raw.extend_from_slice(&info);
        raw.extend_from_slice(b"e");
        (bytes::Bytes::from(raw), hash)
    }

    #[tokio::test]
    async fn torrent_upload_single_multi_and_torrents_crud() {
        crate::init_crypto_provider();
        let dir = TempDir::new().expect("dir");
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
        // Keep CI/test isolated from DHT
        let engine = crate::engine::TorrEngine::new_isolated_for_tests(
            state.config.clone(),
            state.db.clone(),
            state.settings.clone(),
        )
        .expect("isolated engine");
        let state = AppState { engine, ..state };

        let app = build_router(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let base = format!("http://{addr}");
        let client = reqwest::Client::new();

        // Single upload -> returns object
        let (t1, h1) = build_single_torrent("one.mkv", 16 * 1024);
        let boundary1 = "TORRSERVER_BOUNDARY_1";
        let body1 = build_multipart_body(
            boundary1,
            &[("save", "true"), ("category", "movie")],
            &[("file", "one.torrent", t1.as_ref())],
        );
        let resp1: Value = client
            .post(format!("{base}/torrent/upload"))
            .header(
                CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary1}"),
            )
            .body(body1)
            .send()
            .await
            .expect("upload 1")
            .json()
            .await
            .expect("json 1");
        assert!(resp1.is_object());
        assert_eq!(resp1["hash"], h1);

        // Multi upload -> returns array
        let (t2, h2) = build_single_torrent("two.mkv", 16 * 1024);
        let (t3, _h3) = build_single_torrent("three.mkv", 16 * 1024);
        let boundary2 = "TORRSERVER_BOUNDARY_2";
        let body2 = build_multipart_body(
            boundary2,
            &[("save", "true")],
            &[
                ("file", "two.torrent", t2.as_ref()),
                ("file", "three.torrent", t3.as_ref()),
            ],
        );
        let resp2: Value = client
            .post(format!("{base}/torrent/upload"))
            .header(
                CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary2}"),
            )
            .body(body2)
            .send()
            .await
            .expect("upload multi")
            .json()
            .await
            .expect("json 2");
        assert!(resp2.is_array());
        assert_eq!(resp2.as_array().unwrap().len(), 2);

        // POST /torrents list & set & get & rem & wipe
        let list: Value = client
            .post(format!("{base}/torrents"))
            .json(&json!({ "action": "list" }))
            .send()
            .await
            .expect("list")
            .json()
            .await
            .expect("json");
        assert_eq!(list.as_array().unwrap().len(), 3);

        client
            .post(format!("{base}/torrents"))
            .json(&json!({
                "action": "set",
                "hash": h2,
                "title": "Custom Title",
                "poster": "https://img/p.jpg",
                "category": "tv",
                "data": "meta"
            }))
            .send()
            .await
            .expect("set");

        let got: Value = client
            .post(format!("{base}/torrents"))
            .json(&json!({ "action": "get", "hash": h2 }))
            .send()
            .await
            .expect("get")
            .json()
            .await
            .expect("got json");
        assert_eq!(got["title"], "Custom Title");
        assert_eq!(got["category"], "tv");

        // /playlistall/all.m3u filter by category
        let all_m3u = client
            .get(format!("{base}/playlistall/all.m3u?category=tv"))
            .send()
            .await
            .expect("all.m3u")
            .text()
            .await
            .expect("m3u text");
        assert!(all_m3u.contains("Custom Title"));
        assert!(!all_m3u.contains(&h1));

        // Viewed entries survive `rem` and `wipe` (explicit deletion is via `/viewed rem`).
        client
            .post(format!("{base}/viewed"))
            .json(&json!({ "action": "set", "hash": h2, "file_index": 1, "timecode": 12.5 }))
            .send()
            .await
            .expect("set viewed");
        client
            .post(format!("{base}/torrents"))
            .json(&json!({ "action": "rem", "hash": h2 }))
            .send()
            .await
            .expect("rem h2");
        assert!(
            state.is_file_viewed(&h2, 1),
            "rem must preserve viewed_cache"
        );

        // Wipe all
        client
            .post(format!("{base}/torrents"))
            .json(&json!({ "action": "wipe" }))
            .send()
            .await
            .expect("wipe");
        assert!(
            state.is_file_viewed(&h2, 1),
            "wipe must preserve viewed_cache"
        );
        let after_wipe: Value = client
            .post(format!("{base}/torrents"))
            .json(&json!({ "action": "list" }))
            .send()
            .await
            .expect("list after wipe")
            .json()
            .await
            .expect("json");
        assert!(after_wipe.as_array().unwrap().is_empty());

        state.engine.stop().await;
    }
}
