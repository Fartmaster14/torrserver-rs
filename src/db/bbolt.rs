#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashSet};

use anyhow::{Context, bail};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::models::{BTSets, TorrentDBRecord, Viewed, serde_bytes_b64};

/// Wraps raw bencoded `info` dictionary bytes (as stored by Go `anacrolix/torrent`)
/// into a valid `.torrent` (`d4:info<dict>e`) container accepted by `librqbit`.
/// Returns `None` if `raw` is empty or corrupted so invalid bytes are discarded rather than kept.
pub fn normalize_torrent_bytes(raw: impl Into<Bytes>) -> Option<Bytes> {
    let orig: Bytes = raw.into();
    if orig.is_empty() {
        return None;
    }
    if librqbit::torrent_from_bytes(&orig).is_ok() {
        return Some(orig);
    }
    let mut wrapped = Vec::with_capacity(orig.len() + 8);
    wrapped.extend_from_slice(b"d4:info");
    wrapped.extend_from_slice(&orig);
    wrapped.push(b'e');
    let wrapped_bytes = Bytes::from(wrapped);
    if librqbit::torrent_from_bytes(&wrapped_bytes).is_ok() {
        return Some(wrapped_bytes);
    }
    tracing::warn!(
        len = orig.len(),
        "discarding corrupted torrent info_bytes; will re-resolve via magnet on demand"
    );
    None
}

const PAGE_HEADER_SIZE: usize = 16;
const META_OFFSET: usize = PAGE_HEADER_SIZE;
const META_SIZE: usize = 64;
const META_HASHABLE_LEN: usize = 56;
const META_MAGIC: u32 = 0xED0C_DAED;
const META_VERSION: u32 = 2;

const FLAG_BRANCH: u16 = 0x01;
const FLAG_LEAF: u16 = 0x02;
const FLAG_META: u16 = 0x04;
const LEAF_BUCKET_FLAG: u32 = 0x01;
const BUCKET_HEADER_SIZE: usize = 16;
const BRANCH_ELEM_SIZE: usize = 16;
const LEAF_ELEM_SIZE: usize = 16;
const MAX_BTREE_DEPTH: usize = 64;

const BUCKET_SETTINGS: &[u8] = b"Settings";
const BUCKET_TORRENTS: &[u8] = b"Torrents";
const BUCKET_VIEWED: &[u8] = b"Viewed";
const KEY_BITTORR: &[u8] = b"BitTorr";

/// Summary returned after importing a legacy Go TorrServer `config.db` (`bbolt`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BboltImportData {
    pub settings: Option<BTSets>,
    pub torrents: Vec<TorrentDBRecord>,
    pub viewed: Vec<Viewed>,
}

/// Summary counters returned by CLI and `POST /db/import`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportStats {
    pub imported_settings: bool,
    pub imported_torrents: usize,
    pub imported_viewed: usize,
}

type LeafEntry<'a> = (u32, &'a [u8], &'a [u8]);

#[derive(Debug, Clone, Copy)]
struct PageHeader {
    flags: u16,
    count: u16,
}

#[derive(Debug, Clone, Copy)]
struct MetaPage {
    page_size: usize,
    root_pgid: u64,
    total_pgid: u64,
    txid: u64,
}

#[derive(Deserialize)]
struct GoTorrentDb {
    #[serde(default, alias = "Title")]
    title: String,
    #[serde(default, alias = "Category")]
    category: String,
    #[serde(default, alias = "Poster")]
    poster: String,
    #[serde(default, alias = "Data")]
    data: String,
    #[serde(default, alias = "Timestamp")]
    timestamp: i64,
    #[serde(default, alias = "Size")]
    size: i64,
    #[serde(default, rename = "DisplayName", alias = "display_name")]
    display_name: String,
    #[serde(default, rename = "Trackers", alias = "trackers")]
    trackers: Option<Value>,
    #[serde(
        default,
        rename = "InfoBytes",
        alias = "info_bytes",
        with = "serde_bytes_b64"
    )]
    info_bytes: Bytes,
    #[serde(default, rename = "InfoHash", alias = "info_hash")]
    info_hash: Option<Value>,
}

fn read_u16_le(buf: &[u8], off: usize) -> anyhow::Result<u16> {
    let slice = buf
        .get(off..off + 2)
        .context("unexpected EOF reading u16")?;
    Ok(u16::from_le_bytes([slice[0], slice[1]]))
}

fn read_u32_le(buf: &[u8], off: usize) -> anyhow::Result<u32> {
    let slice = buf
        .get(off..off + 4)
        .context("unexpected EOF reading u32")?;
    Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_u64_le(buf: &[u8], off: usize) -> anyhow::Result<u64> {
    let slice = buf
        .get(off..off + 8)
        .context("unexpected EOF reading u64")?;
    Ok(u64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ]))
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    const OFFSET_BASIS: u64 = 14_695_981_039_346_656_037;
    const PRIME: u64 = 1_099_511_628_211;
    let mut hash = OFFSET_BASIS;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

fn parse_page_header(buf: &[u8]) -> anyhow::Result<PageHeader> {
    if buf.len() < PAGE_HEADER_SIZE {
        bail!("bbolt page truncated ({} bytes)", buf.len());
    }
    Ok(PageHeader {
        flags: read_u16_le(buf, 8)?,
        count: read_u16_le(buf, 10)?,
    })
}

fn parse_meta_page(page: &[u8], expected_id: u64) -> Option<MetaPage> {
    if page.len() < PAGE_HEADER_SIZE + META_SIZE {
        return None;
    }
    let page_id = read_u64_le(page, 0).ok()?;
    let hdr = parse_page_header(page).ok()?;
    if page_id != expected_id || (hdr.flags & FLAG_META) == 0 {
        return None;
    }

    let magic = read_u32_le(page, META_OFFSET).ok()?;
    let version = read_u32_le(page, META_OFFSET + 4).ok()?;
    let page_size = read_u32_le(page, META_OFFSET + 8).ok()? as usize;
    if magic != META_MAGIC
        || version != META_VERSION
        || !page_size.is_power_of_two()
        || !(1024..=1024 * 1024).contains(&page_size)
    {
        return None;
    }

    let root_pgid = read_u64_le(page, META_OFFSET + 16).ok()?;
    let total_pgid = read_u64_le(page, META_OFFSET + 40).ok()?;
    let txid = read_u64_le(page, META_OFFSET + 48).ok()?;
    let stored_sum = read_u64_le(page, META_OFFSET + 56).ok()?;
    let computed_sum = fnv1a_64(&page[META_OFFSET..META_OFFSET + META_HASHABLE_LEN]);
    if stored_sum != computed_sum {
        return None;
    }

    Some(MetaPage {
        page_size,
        root_pgid,
        total_pgid,
        txid,
    })
}

fn select_active_meta(data: &[u8]) -> anyhow::Result<MetaPage> {
    if data.len() < 1024 * 2 {
        bail!("file is too small to be a valid bbolt database");
    }

    let meta0 = parse_meta_page(data, 0);
    let candidate_page_sizes: Vec<usize> = if let Some(m0) = meta0 {
        vec![m0.page_size]
    } else {
        vec![1024, 2048, 4096, 8192, 16384, 32768, 65536]
    };

    let mut meta1: Option<MetaPage> = None;
    for ps in candidate_page_sizes {
        if let Some(slice) = data.get(ps..)
            && let Some(m1) = parse_meta_page(slice, 1)
            && m1.page_size == ps
        {
            meta1 = Some(m1);
            break;
        }
    }

    match (meta0, meta1) {
        (Some(m0), Some(m1)) => Ok(if m1.txid > m0.txid { m1 } else { m0 }),
        (Some(m0), None) => Ok(m0),
        (None, Some(m1)) => Ok(m1),
        (None, None) => bail!("no valid bbolt meta page found (expected config.db bbolt format)"),
    }
}

fn collect_leaf_entries<'a>(
    data: &'a [u8],
    page_size: usize,
    total_pgid: u64,
    page_slice: &'a [u8],
    depth: usize,
    visited_pages: &mut HashSet<u64>,
    out: &mut Vec<LeafEntry<'a>>,
) -> anyhow::Result<()> {
    if depth >= MAX_BTREE_DEPTH {
        bail!("bbolt B+tree exceeded maximum depth");
    }
    let hdr = parse_page_header(page_slice)?;

    if (hdr.flags & FLAG_BRANCH) != 0 {
        for i in 0..usize::from(hdr.count) {
            let elem_off = PAGE_HEADER_SIZE + i * BRANCH_ELEM_SIZE;
            if elem_off + BRANCH_ELEM_SIZE > page_slice.len() {
                bail!("bbolt branch element out of bounds");
            }
            let child_pgid = read_u64_le(page_slice, elem_off + 8)?;
            if child_pgid < 2 || child_pgid >= total_pgid {
                bail!("bbolt branch child pgid {child_pgid} out of range (total {total_pgid})");
            }
            if !visited_pages.insert(child_pgid) {
                bail!("bbolt cycle detected at pgid {child_pgid}");
            }
            let child_off = usize::try_from(child_pgid)
                .ok()
                .and_then(|p| p.checked_mul(page_size))
                .context("bbolt page offset overflow")?;
            let child_slice = data.get(child_off..).context("bbolt child page past EOF")?;
            collect_leaf_entries(
                data,
                page_size,
                total_pgid,
                child_slice,
                depth + 1,
                visited_pages,
                out,
            )?;
        }
        return Ok(());
    }

    if (hdr.flags & FLAG_LEAF) == 0 {
        bail!("unexpected bbolt page flags {:#x}", hdr.flags);
    }

    for i in 0..usize::from(hdr.count) {
        let elem_off = PAGE_HEADER_SIZE + i * LEAF_ELEM_SIZE;
        if elem_off + LEAF_ELEM_SIZE > page_slice.len() {
            bail!("bbolt leaf element out of bounds");
        }
        let flags = read_u32_le(page_slice, elem_off)?;
        let pos = read_u32_le(page_slice, elem_off + 4)? as usize;
        let ksize = read_u32_le(page_slice, elem_off + 8)? as usize;
        let vsize = read_u32_le(page_slice, elem_off + 12)? as usize;

        let key_start = elem_off
            .checked_add(pos)
            .context("bbolt leaf key offset overflow")?;
        let val_start = key_start
            .checked_add(ksize)
            .context("bbolt leaf value offset overflow")?;
        let val_end = val_start
            .checked_add(vsize)
            .context("bbolt leaf value end overflow")?;
        if val_end > page_slice.len() {
            bail!("bbolt leaf entry extends past page/file bounds");
        }
        out.push((
            flags,
            &page_slice[key_start..val_start],
            &page_slice[val_start..val_end],
        ));
    }

    Ok(())
}

fn read_bucket<'a>(
    data: &'a [u8],
    meta: MetaPage,
    bucket_val: &'a [u8],
) -> anyhow::Result<Vec<LeafEntry<'a>>> {
    if bucket_val.len() < BUCKET_HEADER_SIZE {
        bail!("bbolt sub-bucket value truncated");
    }
    let root_pgid = read_u64_le(bucket_val, 0)?;
    let mut visited = HashSet::new();
    let mut entries = Vec::new();
    if root_pgid == 0 {
        // Inline bucket stored directly after the 16-byte bucket header.
        let inline_page = &bucket_val[BUCKET_HEADER_SIZE..];
        collect_leaf_entries(
            data,
            meta.page_size,
            meta.total_pgid,
            inline_page,
            0,
            &mut visited,
            &mut entries,
        )?;
    } else {
        if root_pgid < 2 || root_pgid >= meta.total_pgid {
            bail!("bbolt bucket root pgid {root_pgid} out of range");
        }
        visited.insert(root_pgid);
        let off = usize::try_from(root_pgid)
            .ok()
            .and_then(|p| p.checked_mul(meta.page_size))
            .context("bbolt bucket offset overflow")?;
        let slice = data.get(off..).context("bbolt bucket root past EOF")?;
        collect_leaf_entries(
            data,
            meta.page_size,
            meta.total_pgid,
            slice,
            0,
            &mut visited,
            &mut entries,
        )?;
    }
    Ok(entries)
}

fn normalize_info_hash(key_bytes: &[u8], fallback: Option<&Value>) -> Option<String> {
    let key = String::from_utf8_lossy(key_bytes)
        .trim()
        .to_ascii_lowercase();
    if key.len() == 40 && key.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Some(key);
    }
    match fallback {
        Some(Value::String(s)) => {
            let trimmed = s.trim().to_ascii_lowercase();
            if trimmed.len() == 40 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
                Some(trimmed)
            } else {
                None
            }
        }
        Some(Value::Array(arr)) if arr.len() == 20 => {
            let mut hex = String::with_capacity(40);
            for v in arr {
                let b = u8::try_from(v.as_u64()?).ok()?;
                use std::fmt::Write as _;
                let _ = write!(hex, "{b:02x}");
            }
            Some(hex)
        }
        _ => None,
    }
}

fn flatten_trackers(val: Option<Value>) -> Vec<String> {
    let mut out = Vec::new();
    let Some(val) = val else {
        return out;
    };
    if let Value::Array(items) = val {
        for item in items {
            match item {
                Value::String(s) if !s.trim().is_empty() => out.push(s.trim().to_owned()),
                Value::Array(tier) => {
                    for t in tier {
                        if let Some(s) = t.as_str()
                            && !s.trim().is_empty()
                        {
                            out.push(s.trim().to_owned());
                        }
                    }
                }
                _ => {}
            }
        }
    }
    out
}

/// Parses a Go TorrServer `config.db` (`etcd-io/bbolt`) binary buffer in read-only safe Rust.
pub fn parse_bbolt_torrserver_db(data: &[u8]) -> anyhow::Result<BboltImportData> {
    let meta = select_active_meta(data)?;
    if meta.root_pgid < 2 || meta.root_pgid >= meta.total_pgid {
        bail!("bbolt root pgid {} out of range", meta.root_pgid);
    }

    let root_off = usize::try_from(meta.root_pgid)
        .ok()
        .and_then(|p| p.checked_mul(meta.page_size))
        .context("bbolt root offset overflow")?;
    let root_slice = data.get(root_off..).context("bbolt root page past EOF")?;
    let mut root_visited = HashSet::from([meta.root_pgid]);
    let mut top_buckets = Vec::new();
    collect_leaf_entries(
        data,
        meta.page_size,
        meta.total_pgid,
        root_slice,
        0,
        &mut root_visited,
        &mut top_buckets,
    )?;

    let mut result = BboltImportData::default();

    for (flags, name, val) in top_buckets {
        if (flags & LEAF_BUCKET_FLAG) == 0 {
            continue;
        }
        if name == BUCKET_SETTINGS {
            for (kflags, k, v) in read_bucket(data, meta, val)? {
                if (kflags & LEAF_BUCKET_FLAG) == 0 && k == KEY_BITTORR {
                    match serde_json::from_slice::<BTSets>(v) {
                        Ok(mut sets) => {
                            sets.normalize();
                            result.settings = Some(sets);
                        }
                        Err(err) => {
                            tracing::warn!(error = %err, "failed to deserialize Go BitTorr settings");
                        }
                    }
                }
            }
        } else if name == BUCKET_TORRENTS {
            for (kflags, k, v) in read_bucket(data, meta, val)? {
                if (kflags & LEAF_BUCKET_FLAG) != 0 {
                    continue;
                }
                let parsed: GoTorrentDb = match serde_json::from_slice(v) {
                    Ok(p) => p,
                    Err(_) => continue,
                };
                let Some(hash) = normalize_info_hash(k, parsed.info_hash.as_ref()) else {
                    continue;
                };
                let title = if !parsed.title.trim().is_empty() {
                    parsed.title
                } else if !parsed.display_name.trim().is_empty() {
                    parsed.display_name
                } else {
                    hash.clone()
                };
                result.torrents.push(TorrentDBRecord {
                    hash,
                    title,
                    category: parsed.category,
                    poster: parsed.poster,
                    data: parsed.data,
                    timestamp: parsed.timestamp,
                    size: parsed.size,
                    trackers: flatten_trackers(parsed.trackers),
                    info_bytes: normalize_torrent_bytes(parsed.info_bytes).unwrap_or_default(),
                });
            }
        } else if name == BUCKET_VIEWED {
            for (kflags, k, v) in read_bucket(data, meta, val)? {
                if (kflags & LEAF_BUCKET_FLAG) != 0 {
                    continue;
                }
                let Some(hash) = normalize_info_hash(k, None) else {
                    continue;
                };
                let Ok(map) = serde_json::from_slice::<BTreeMap<String, Value>>(v) else {
                    continue;
                };
                for (idx_str, time_val) in map {
                    let Ok(file_index) = idx_str.parse::<i32>() else {
                        continue;
                    };
                    let timecode = time_val.as_f64().unwrap_or(0.0);
                    result.viewed.push(Viewed {
                        hash: hash.clone(),
                        file_index,
                        timecode,
                    });
                }
            }
        }
    }

    Ok(result)
}

#[cfg(test)]
pub(crate) fn build_test_bbolt_with_settings(settings_json: &[u8]) -> Vec<u8> {
    let ps = 4096usize;
    let build_leaf = |pgid: u64, entries: &[(u32, &[u8], &[u8])]| -> Vec<u8> {
        let header_and_elems = PAGE_HEADER_SIZE + entries.len() * LEAF_ELEM_SIZE;
        let mut page = vec![0u8; header_and_elems];
        page[0..8].copy_from_slice(&pgid.to_le_bytes());
        page[8..10].copy_from_slice(&FLAG_LEAF.to_le_bytes());
        page[10..12].copy_from_slice(&(entries.len() as u16).to_le_bytes());
        for (i, (flags, k, v)) in entries.iter().enumerate() {
            let elem_off = PAGE_HEADER_SIZE + i * LEAF_ELEM_SIZE;
            let kv_abs_off = page.len();
            let pos = (kv_abs_off - elem_off) as u32;
            page[elem_off..elem_off + 4].copy_from_slice(&flags.to_le_bytes());
            page[elem_off + 4..elem_off + 8].copy_from_slice(&pos.to_le_bytes());
            page[elem_off + 8..elem_off + 12].copy_from_slice(&(k.len() as u32).to_le_bytes());
            page[elem_off + 12..elem_off + 16].copy_from_slice(&(v.len() as u32).to_le_bytes());
            page.extend_from_slice(k);
            page.extend_from_slice(v);
        }
        page
    };
    let mut settings_inline = vec![0u8; BUCKET_HEADER_SIZE];
    settings_inline.extend_from_slice(&build_leaf(0, &[(0, b"BitTorr", settings_json)]));
    let root_leaf = build_leaf(2, &[(LEAF_BUCKET_FLAG, b"Settings", &settings_inline)]);
    let total_pgid = 3u64;
    let mut db = vec![0u8; total_pgid as usize * ps];
    for (id, txid) in [(0u64, 10u64), (1u64, 11u64)] {
        let page = &mut db[id as usize * ps..(id as usize + 1) * ps];
        page[0..8].copy_from_slice(&id.to_le_bytes());
        page[8..10].copy_from_slice(&FLAG_META.to_le_bytes());
        page[META_OFFSET..META_OFFSET + 4].copy_from_slice(&META_MAGIC.to_le_bytes());
        page[META_OFFSET + 4..META_OFFSET + 8].copy_from_slice(&META_VERSION.to_le_bytes());
        page[META_OFFSET + 8..META_OFFSET + 12].copy_from_slice(&(ps as u32).to_le_bytes());
        page[META_OFFSET + 16..META_OFFSET + 24].copy_from_slice(&2u64.to_le_bytes());
        page[META_OFFSET + 40..META_OFFSET + 48].copy_from_slice(&total_pgid.to_le_bytes());
        page[META_OFFSET + 48..META_OFFSET + 56].copy_from_slice(&txid.to_le_bytes());
        let sum = fnv1a_64(&page[META_OFFSET..META_OFFSET + META_HASHABLE_LEN]);
        page[META_OFFSET + 56..META_OFFSET + 64].copy_from_slice(&sum.to_le_bytes());
    }
    db[2 * ps..2 * ps + root_leaf.len()].copy_from_slice(&root_leaf);
    db
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_leaf_page(pgid: u64, entries: &[(u32, &[u8], &[u8])]) -> Vec<u8> {
        let header_and_elems = PAGE_HEADER_SIZE + entries.len() * LEAF_ELEM_SIZE;
        let mut page = vec![0u8; header_and_elems];
        page[0..8].copy_from_slice(&pgid.to_le_bytes());
        page[8..10].copy_from_slice(&FLAG_LEAF.to_le_bytes());
        page[10..12].copy_from_slice(&(entries.len() as u16).to_le_bytes());

        for (i, (flags, k, v)) in entries.iter().enumerate() {
            let elem_off = PAGE_HEADER_SIZE + i * LEAF_ELEM_SIZE;
            let kv_abs_off = page.len();
            let pos = (kv_abs_off - elem_off) as u32;
            page[elem_off..elem_off + 4].copy_from_slice(&flags.to_le_bytes());
            page[elem_off + 4..elem_off + 8].copy_from_slice(&pos.to_le_bytes());
            page[elem_off + 8..elem_off + 12].copy_from_slice(&(k.len() as u32).to_le_bytes());
            page[elem_off + 12..elem_off + 16].copy_from_slice(&(v.len() as u32).to_le_bytes());
            page.extend_from_slice(k);
            page.extend_from_slice(v);
        }
        page
    }

    fn build_inline_bucket(entries: &[(u32, &[u8], &[u8])]) -> Vec<u8> {
        let mut out = vec![0u8; BUCKET_HEADER_SIZE]; // root=0, sequence=0
        out.extend_from_slice(&build_leaf_page(0, entries));
        out
    }

    fn write_meta(page: &mut [u8], id: u64, page_size: u32, root: u64, total_pgid: u64, txid: u64) {
        page.fill(0);
        page[0..8].copy_from_slice(&id.to_le_bytes());
        page[8..10].copy_from_slice(&FLAG_META.to_le_bytes());
        page[META_OFFSET..META_OFFSET + 4].copy_from_slice(&META_MAGIC.to_le_bytes());
        page[META_OFFSET + 4..META_OFFSET + 8].copy_from_slice(&META_VERSION.to_le_bytes());
        page[META_OFFSET + 8..META_OFFSET + 12].copy_from_slice(&page_size.to_le_bytes());
        page[META_OFFSET + 16..META_OFFSET + 24].copy_from_slice(&root.to_le_bytes());
        page[META_OFFSET + 40..META_OFFSET + 48].copy_from_slice(&total_pgid.to_le_bytes());
        page[META_OFFSET + 48..META_OFFSET + 56].copy_from_slice(&txid.to_le_bytes());
        let sum = fnv1a_64(&page[META_OFFSET..META_OFFSET + META_HASHABLE_LEN]);
        page[META_OFFSET + 56..META_OFFSET + 64].copy_from_slice(&sum.to_le_bytes());
    }

    #[test]
    fn parses_synthetic_bbolt_with_inline_and_paged_buckets() {
        let ps = 4096usize;
        let hash = "0123456789abcdef0123456789abcdef01234567";
        let settings_json = br#"{"CacheSize":134217728,"PreloadCache":25,"EnableIPv6":false,"TorznabUrls":[{"Host":"x","CatType":""}]}"#;
        let torrent_json = br#"{"DisplayName":"SpecName","title":"Go Movie","category":"movie","poster":"https://img/p.jpg","timestamp":1700000123,"size":2048,"Trackers":[["udp://t1:6969"],["http://t2/announce"]],"InfoBytes":"AQIDBA==","InfoHash":"0123456789abcdef0123456789abcdef01234567"}"#;
        let viewed_json = br#"{"1":42.5,"2":{}}"#;

        let settings_inline = build_inline_bucket(&[(0, b"BitTorr", settings_json)]);
        let viewed_inline = build_inline_bucket(&[(0, hash.as_bytes(), viewed_json)]);

        // Page 2: Torrents leaf page; Page 3: root bucket leaf page.
        let torrents_leaf = build_leaf_page(2, &[(0, hash.as_bytes(), torrent_json)]);
        let mut torrents_bucket_val = vec![0u8; BUCKET_HEADER_SIZE];
        torrents_bucket_val[0..8].copy_from_slice(&2u64.to_le_bytes()); // root_pgid = 2

        let root_leaf = build_leaf_page(
            3,
            &[
                (LEAF_BUCKET_FLAG, b"Settings", &settings_inline),
                (LEAF_BUCKET_FLAG, b"Torrents", &torrents_bucket_val),
                (LEAF_BUCKET_FLAG, b"Viewed", &viewed_inline),
            ],
        );

        let total_pgid = 4u64;
        let mut db = vec![0u8; total_pgid as usize * ps];
        write_meta(&mut db[0..ps], 0, ps as u32, 3, total_pgid, 10);
        write_meta(&mut db[ps..2 * ps], 1, ps as u32, 3, total_pgid, 11);
        db[2 * ps..2 * ps + torrents_leaf.len()].copy_from_slice(&torrents_leaf);
        db[3 * ps..3 * ps + root_leaf.len()].copy_from_slice(&root_leaf);

        let parsed = parse_bbolt_torrserver_db(&db).expect("parse synthetic bbolt");
        let sets = parsed.settings.expect("settings imported");
        assert_eq!(sets.cache_size, 134_217_728);
        assert_eq!(sets.preload_cache, 25);
        assert_eq!(sets.torznab_urls.len(), 1);
        assert_eq!(sets.torznab_urls[0].host, "x");
        assert_eq!(
            sets.torznab_urls[0].cat_type,
            crate::models::CategoryType::Default
        );

        assert_eq!(parsed.torrents.len(), 1);
        let t = &parsed.torrents[0];
        assert_eq!(t.hash, hash);
        assert_eq!(t.title, "Go Movie");
        assert_eq!(t.category, "movie");
        assert_eq!(t.poster, "https://img/p.jpg");
        assert!(t.info_bytes.is_empty());
        assert_eq!(t.trackers, vec!["udp://t1:6969", "http://t2/announce"]);

        assert_eq!(parsed.viewed.len(), 2);
        assert_eq!(parsed.viewed[0].file_index, 1);
        assert!((parsed.viewed[0].timecode - 42.5).abs() < f64::EPSILON);
        assert_eq!(parsed.viewed[1].file_index, 2);
        assert_eq!(parsed.viewed[1].timecode, 0.0);
    }

    #[test]
    fn normalize_torrent_bytes_wraps_raw_go_info_dict() {
        let raw_info_dict = b"d6:lengthi1024e4:name8:test.bin12:piece lengthi16384e6:pieces20:01234567890123456789e".to_vec();
        let wrapped = normalize_torrent_bytes(raw_info_dict).expect("valid wrapped");
        assert_eq!(&wrapped[..7], b"d4:info");
        assert_eq!(*wrapped.last().unwrap(), b'e');
        assert!(librqbit::torrent_from_bytes(&wrapped).is_ok());
        // Already-wrapped bytes stay unchanged.
        assert_eq!(normalize_torrent_bytes(wrapped.clone()), Some(wrapped));
        // Corrupted non-bencoded bytes return None instead of passing silently.
        assert!(normalize_torrent_bytes(vec![1, 2, 3, 4]).is_none());
        assert!(normalize_torrent_bytes(Vec::new()).is_none());
    }
}
