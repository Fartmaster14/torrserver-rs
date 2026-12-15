#![forbid(unsafe_code)]

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::models::TMDBConfig;

/// Single poster search result returned by `GET /poster/search` and auto-lookup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PosterCandidate {
    pub poster: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub year: Option<String>,
    pub source: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedTitleQuery {
    pub candidates: Vec<String>,
    pub year: Option<String>,
}

/// Extracts clean movie/series title query candidates (plus optional release year) from a
/// torrent release title or filename (e.g. `rutor.info_Обитель зла / Resident Evil (2026) WEB-DL`).
pub fn parse_release_title(raw: &str) -> ParsedTitleQuery {
    let trimmed = raw.trim();
    if trimmed.is_empty() || is_hex_40(trimmed) {
        return ParsedTitleQuery {
            candidates: Vec::new(),
            year: None,
        };
    }

    // Strip leading tracker domains like `rutor.info_` or `rutracker.org_`.
    let without_tracker = strip_tracker_prefix(trimmed);

    // Capture a plausible release year (1920..=2035) before stripping parentheticals.
    let year = extract_year(without_tracker);

    // Drop bracketed/parenthetical noise `[...]` / `{...}` / `(...)`.
    let no_brackets = strip_bracket_groups(without_tracker);

    // Split bilingual titles like `Русское название / English Title`.
    let raw_parts: Vec<&str> = no_brackets
        .split(['/', '\\'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();

    let mut candidates = Vec::new();
    // Prefer later Latin segments when dual-titled (usually original title), then primary.
    if raw_parts.len() > 1 {
        for part in raw_parts.iter().rev() {
            if let Some(clean) = clean_single_title_segment(part)
                && !candidates.contains(&clean)
            {
                candidates.push(clean);
            }
        }
    }
    if let Some(first) = raw_parts.first()
        && let Some(clean) = clean_single_title_segment(first)
        && !candidates.contains(&clean)
    {
        candidates.push(clean);
    }
    if candidates.is_empty()
        && let Some(clean) = clean_single_title_segment(&no_brackets)
    {
        candidates.push(clean);
    }

    ParsedTitleQuery { candidates, year }
}

fn is_hex_40(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn strip_tracker_prefix(s: &str) -> &str {
    let prefixes = [
        "rutor.info_",
        "rutor.is_",
        "rutracker.org_",
        "kinozal.tv_",
        "nnmclub.to_",
        "nnm-club.me_",
    ];
    let lower = s.to_ascii_lowercase();
    for p in prefixes {
        if lower.starts_with(p) {
            return &s[p.len()..];
        }
    }
    s
}

fn extract_year(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    for i in 0..bytes.len().saturating_sub(3) {
        if bytes[i..i + 4].iter().all(|b| b.is_ascii_digit()) {
            let prev_ok = i == 0 || !bytes[i - 1].is_ascii_digit();
            let next_ok = i + 4 == bytes.len() || !bytes[i + 4].is_ascii_digit();
            if prev_ok
                && next_ok
                && let Ok(num) = s[i..i + 4].parse::<u16>()
                && (1920..=2035).contains(&num)
            {
                return Some(s[i..i + 4].to_owned());
            }
        }
    }
    None
}

fn strip_bracket_groups(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut round_depth = 0usize;
    let mut square_depth = 0usize;
    let mut curly_depth = 0usize;
    for ch in s.chars() {
        match ch {
            '(' => round_depth += 1,
            ')' => {
                round_depth = round_depth.saturating_sub(1);
                out.push(' ');
            }
            '[' => square_depth += 1,
            ']' => {
                square_depth = square_depth.saturating_sub(1);
                out.push(' ');
            }
            '{' => curly_depth += 1,
            '}' => {
                curly_depth = curly_depth.saturating_sub(1);
                out.push(' ');
            }
            _ if round_depth == 0 && square_depth == 0 && curly_depth == 0 => out.push(ch),
            _ => {}
        }
    }
    out
}

fn clean_single_title_segment(segment: &str) -> Option<String> {
    // Strip known video file extensions at end.
    let segment = segment.trim().trim_end_matches(['|', '-', '_']).trim();
    let lower_seg = segment.to_ascii_lowercase();
    let segment = [
        ".mkv", ".mp4", ".avi", ".mov", ".ts", ".m4v", ".webm", ".torrent",
    ]
    .iter()
    .find_map(|ext| {
        lower_seg
            .strip_suffix(ext)
            .map(|_| &segment[..segment.len() - ext.len()])
    })
    .unwrap_or(segment);

    // Replace underscores and dots with spaces when separating release words.
    let spaced: String = segment
        .chars()
        .map(|c| {
            if c == '_' || c == '.' || c == '+' {
                ' '
            } else {
                c
            }
        })
        .collect();

    let stop_tokens = [
        "1080p",
        "720p",
        "2160p",
        "4k",
        "480p",
        "uhd",
        "fhd",
        "hd",
        "hdr",
        "hdr10",
        "dolby",
        "dv",
        "web-dl",
        "webdl",
        "web-dlrip",
        "webrip",
        "bdrip",
        "bdremux",
        "bluray",
        "blu-ray",
        "remux",
        "hdrip",
        "dvdrip",
        "hdtv",
        "satrip",
        "ts",
        "camrip",
        "h264",
        "h265",
        "x264",
        "x265",
        "hevc",
        "avc",
        "av1",
        "aac",
        "ac3",
        "dts",
        "rus",
        "eng",
        "dub",
        "sub",
        "subs",
        "mvo",
        "dvo",
        "avo",
        "от",
    ];

    let mut kept = Vec::new();
    for raw_tok in spaced.split_whitespace() {
        let tok = raw_tok.trim_matches(['|', ',', ':', '-']);
        if tok.is_empty() {
            continue;
        }
        let low = tok.to_ascii_lowercase();
        if raw_tok.starts_with('|') || stop_tokens.contains(&low.as_str()) {
            break;
        }
        if is_season_tag(&low) {
            break;
        }
        // Stop on standalone release year token once we already have title words.
        if !kept.is_empty()
            && low.len() == 4
            && low.bytes().all(|b| b.is_ascii_digit())
            && low.parse::<u16>().is_ok_and(|y| (1920..=2035).contains(&y))
        {
            break;
        }
        kept.push(tok);
    }

    let joined = kept.join(" ").trim().to_owned();
    if joined.chars().count() < 2 {
        None
    } else {
        Some(joined)
    }
}

fn is_season_tag(low: &str) -> bool {
    let b = low.as_bytes();
    b.len() >= 3 && b[0] == b's' && b[1].is_ascii_digit() && b[2].is_ascii_digit()
}

static POSTER_CLIENT: std::sync::LazyLock<reqwest::Client> = std::sync::LazyLock::new(|| {
    crate::init_crypto_provider();
    reqwest::Client::builder()
        .timeout(Duration::from_millis(3500))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent("TorrServer-RS/0.1 (poster-resolver)")
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
});

/// Searches TMDB (if API key set) plus keyless public media metadata endpoints (IMDb, iTunes, TVMaze).
pub async fn search_posters(raw_query: &str, tmdb: &TMDBConfig) -> Vec<PosterCandidate> {
    let parsed = parse_release_title(raw_query);
    let queries = if parsed.candidates.is_empty() {
        let trimmed = raw_query.trim();
        if trimmed.len() >= 2 && !is_hex_40(trimmed) {
            vec![trimmed.to_owned()]
        } else {
            return Vec::new();
        }
    } else {
        parsed.candidates
    };

    let client = &*POSTER_CLIENT;

    let mut out = Vec::new();
    for query in queries {
        if !tmdb.api_key.trim().is_empty() {
            let mut tmdb_hits = search_tmdb(client, &query, tmdb).await;
            out.append(&mut tmdb_hits);
            if !out.is_empty() {
                break;
            }
        }

        let (imdb_hits, itunes_hits, tvmaze_hits) = tokio::join!(
            search_imdb(client, &query),
            search_itunes(client, &query),
            search_tvmaze(client, &query),
        );
        out.extend(imdb_hits);
        out.extend(itunes_hits);
        out.extend(tvmaze_hits);
        if !out.is_empty() {
            break;
        }
    }

    // Deduplicate by poster URL while preserving rank order.
    let mut seen = std::collections::HashSet::new();
    out.retain(|item| !item.poster.is_empty() && seen.insert(item.poster.clone()));
    out.truncate(12);
    out
}

/// Resolves the highest-ranked poster URL for background metadata enrichment.
pub async fn resolve_best_poster(raw_title: &str, tmdb: &TMDBConfig) -> Option<String> {
    search_posters(raw_title, tmdb)
        .await
        .into_iter()
        .next()
        .map(|c| c.poster)
}

async fn search_tmdb(
    client: &reqwest::Client,
    query: &str,
    tmdb: &TMDBConfig,
) -> Vec<PosterCandidate> {
    let api_base = tmdb.api_url.trim_end_matches('/');
    if crate::net_guard::validate_public_http_url(api_base)
        .await
        .is_err()
    {
        return Vec::new();
    }
    let img_base = if tmdb.image_url.trim().is_empty() {
        "https://image.tmdb.org"
    } else {
        tmdb.image_url.trim_end_matches('/')
    };

    let Ok(mut url) = url::Url::parse(&format!("{api_base}/3/search/multi")) else {
        return Vec::new();
    };
    url.query_pairs_mut()
        .append_pair("api_key", tmdb.api_key.trim())
        .append_pair("query", query)
        .append_pair("include_adult", "false");

    let Ok(resp) = client.get(url).send().await else {
        return Vec::new();
    };
    let Ok(json) = resp.json::<serde_json::Value>().await else {
        return Vec::new();
    };
    let Some(results) = json.get("results").and_then(|v| v.as_array()) else {
        return Vec::new();
    };

    results
        .iter()
        .filter_map(|item| {
            let path = item.get("poster_path").and_then(|v| v.as_str())?;
            let title = item
                .get("title")
                .or_else(|| item.get("name"))
                .and_then(|v| v.as_str())
                .unwrap_or(query)
                .to_owned();
            let year = item
                .get("release_date")
                .or_else(|| item.get("first_air_date"))
                .and_then(|v| v.as_str())
                .and_then(|d| d.get(0..4))
                .map(str::to_owned);
            Some(PosterCandidate {
                poster: format!("{img_base}/t/p/w500{path}"),
                title,
                year,
                source: "tmdb".to_owned(),
            })
        })
        .take(8)
        .collect()
}

async fn search_imdb(client: &reqwest::Client, query: &str) -> Vec<PosterCandidate> {
    let first = query
        .chars()
        .find(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .unwrap_or('x');
    let encoded: String = url::form_urlencoded::byte_serialize(query.as_bytes()).collect();
    let url = format!("https://v3.sg.media-imdb.com/suggestion/{first}/{encoded}.json");
    let Ok(resp) = client.get(&url).send().await else {
        return Vec::new();
    };
    let Ok(json) = resp.json::<serde_json::Value>().await else {
        return Vec::new();
    };
    let Some(items) = json.get("d").and_then(|v| v.as_array()) else {
        return Vec::new();
    };

    items
        .iter()
        .filter_map(|item| {
            let img = item
                .get("i")
                .and_then(|i| i.get("imageUrl"))
                .and_then(|u| u.as_str())?;
            if !img.starts_with("http") {
                return None;
            }
            let title = item
                .get("l")
                .and_then(|v| v.as_str())
                .unwrap_or(query)
                .to_owned();
            let year = item
                .get("y")
                .and_then(|v| v.as_i64())
                .map(|y| y.to_string());
            Some(PosterCandidate {
                poster: img.to_owned(),
                title,
                year,
                source: "imdb".to_owned(),
            })
        })
        .take(6)
        .collect()
}

async fn search_itunes(client: &reqwest::Client, query: &str) -> Vec<PosterCandidate> {
    let Ok(mut url) = url::Url::parse("https://itunes.apple.com/search") else {
        return Vec::new();
    };
    url.query_pairs_mut()
        .append_pair("term", query)
        .append_pair("media", "movie")
        .append_pair("limit", "6");

    let Ok(resp) = client.get(url).send().await else {
        return Vec::new();
    };
    let Ok(json) = resp.json::<serde_json::Value>().await else {
        return Vec::new();
    };
    let Some(results) = json.get("results").and_then(|v| v.as_array()) else {
        return Vec::new();
    };

    results
        .iter()
        .filter_map(|item| {
            let art = item
                .get("artworkUrl100")
                .and_then(|v| v.as_str())?
                .replace("100x100bb", "600x900bb");
            let title = item
                .get("trackName")
                .or_else(|| item.get("collectionName"))
                .and_then(|v| v.as_str())
                .unwrap_or(query)
                .to_owned();
            let year = item
                .get("releaseDate")
                .and_then(|v| v.as_str())
                .and_then(|d| d.get(0..4))
                .map(str::to_owned);
            Some(PosterCandidate {
                poster: art,
                title,
                year,
                source: "itunes".to_owned(),
            })
        })
        .take(4)
        .collect()
}

async fn search_tvmaze(client: &reqwest::Client, query: &str) -> Vec<PosterCandidate> {
    let Ok(mut url) = url::Url::parse("https://api.tvmaze.com/search/shows") else {
        return Vec::new();
    };
    url.query_pairs_mut().append_pair("q", query);

    let Ok(resp) = client.get(url).send().await else {
        return Vec::new();
    };
    let Ok(items) = resp.json::<Vec<serde_json::Value>>().await else {
        return Vec::new();
    };

    items
        .into_iter()
        .filter_map(|entry| {
            let show = entry.get("show")?;
            let img = show
                .get("image")
                .and_then(|i| i.get("original").or_else(|| i.get("medium")))
                .and_then(|v| v.as_str())?;
            let title = show
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or(query)
                .to_owned();
            let year = show
                .get("premiered")
                .and_then(|v| v.as_str())
                .and_then(|d| d.get(0..4))
                .map(str::to_owned);
            Some(PosterCandidate {
                poster: img.to_owned(),
                title,
                year,
                source: "tvmaze".to_owned(),
            })
        })
        .take(4)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_bilingual_rutor_release_title() {
        let q = parse_release_title(
            "rutor.info_Обитель зла / Resident Evil (2026) WEB-DL 1080p от EniaHD | D | MovieDalen",
        );
        assert_eq!(q.year.as_deref(), Some("2026"));
        assert_eq!(q.candidates, vec!["Resident Evil", "Обитель зла"]);
    }

    #[test]
    fn parses_dotted_scene_and_skips_infohash() {
        let q = parse_release_title("The.Matrix.1999.BDRip.1080p.mkv");
        assert_eq!(q.year.as_deref(), Some("1999"));
        assert_eq!(q.candidates, vec!["The Matrix"]);

        let hash_q = parse_release_title("566081c25fc25dc850ad7b3616f1af4a9bcb9734");
        assert!(hash_q.candidates.is_empty());
    }
}
