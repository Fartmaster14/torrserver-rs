use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, bail};
use parking_lot::Mutex;
use redb::{
    CompactionMode, Database, ReadOnlyDatabase, ReadableDatabase, ReadableTable,
    ReadableTableMetadata, TableDefinition,
};

pub mod bbolt;

use crate::models::{BTSets, TorrentDBRecord, Viewed, WafLists};

const SETTINGS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("settings");
const TORRENTS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("torrents");
const VIEWED_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("viewed");
const WAF_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("waf");

const SETTINGS_KEY_BITTORR: &str = "BitTorr";
const WAF_KEY_LISTS: &str = "lists";

#[derive(Clone)]
enum DbBackend {
    ReadWrite(Arc<Database>),
    ReadOnly(Option<Arc<ReadOnlyDatabase>>),
}

/// Pure-Rust ACID persistence layer backed by `redb`.
#[derive(Clone)]
pub struct TorrDb {
    data_dir: PathBuf,
    read_only: bool,
    backend: DbBackend,
    json_lock: Arc<Mutex<()>>,
    #[cfg(test)]
    fail_upsert: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(test)]
    fail_list_raw: Arc<std::sync::atomic::AtomicBool>,
}

impl TorrDb {
    /// Opens `<data_dir>/config.redb`. In read-only mode (`--rdb`), avoids creating or writing DB files.
    pub fn open(data_dir: &Path, read_only: bool) -> anyhow::Result<Self> {
        let db_path = data_dir.join("config.redb");

        let mut auto_import_legacy = false;

        let backend = if read_only {
            if db_path.exists() {
                let ro = ReadOnlyDatabase::open(&db_path).with_context(|| {
                    format!("failed to open read-only redb at {}", db_path.display())
                })?;
                DbBackend::ReadOnly(Some(Arc::new(ro)))
            } else {
                DbBackend::ReadOnly(None)
            }
        } else {
            fs::create_dir_all(data_dir).with_context(|| {
                format!("failed to create data directory {}", data_dir.display())
            })?;
            let existing_db_len = fs::metadata(&db_path).map_or(0, |m| m.len());
            let mut db = Database::create(&db_path)
                .with_context(|| format!("failed to open redb at {}", db_path.display()))?;
            let write_txn = db.begin_write()?;
            let had_upgrades = {
                let settings_tbl = write_txn.open_table(SETTINGS_TABLE)?;
                let mut torrents_tbl = write_txn.open_table(TORRENTS_TABLE)?;
                write_txn.open_table(VIEWED_TABLE)?;
                write_txn.open_table(WAF_TABLE)?;

                auto_import_legacy = settings_tbl.is_empty()? && torrents_tbl.is_empty()?;

                // Upgrade legacy `[u8]` `info_bytes` arrays to base64 and wrap raw Go `info` dicts.
                let mut upgrades: Vec<(String, Vec<u8>)> = Vec::new();
                for item in torrents_tbl.iter()? {
                    let (k, v) = item?;
                    let raw = v.value();
                    let has_array_bytes = raw
                        .windows(b"\"info_bytes\":[".len())
                        .any(|w| w == b"\"info_bytes\":[");
                    if let Ok(mut rec) = serde_json::from_slice::<TorrentDBRecord>(raw) {
                        let normalized = bbolt::normalize_torrent_bytes(rec.info_bytes.clone())
                            .unwrap_or_default();
                        let changed = normalized != rec.info_bytes;
                        if has_array_bytes || changed {
                            rec.info_bytes = normalized;
                            if let Ok(compact) = serde_json::to_vec(&rec) {
                                upgrades.push((k.value().to_owned(), compact));
                            }
                        }
                    }
                }
                let had_upgrades = !upgrades.is_empty();
                for (k, compact) in upgrades {
                    torrents_tbl.insert(k.as_str(), compact.as_slice())?;
                }
                had_upgrades
            };
            write_txn.commit()?;
            if had_upgrades || existing_db_len > 1024 * 1024 {
                let _ = db.compact(CompactionMode::Maximum);
            }
            DbBackend::ReadWrite(Arc::new(db))
        };

        let torr_db = Self {
            data_dir: data_dir.to_owned(),
            read_only,
            backend,
            json_lock: Arc::new(Mutex::new(())),
            #[cfg(test)]
            fail_upsert: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            #[cfg(test)]
            fail_list_raw: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };

        let legacy_path = data_dir.join("config.db");
        if !read_only && auto_import_legacy && legacy_path.exists() {
            match torr_db.import_bbolt_file(&legacy_path) {
                Ok(stats) => {
                    tracing::info!(
                        torrents = stats.imported_torrents,
                        viewed = stats.imported_viewed,
                        settings = stats.imported_settings,
                        path = %legacy_path.display(),
                        "auto-imported legacy Go TorrServer config.db"
                    );
                }
                Err(err) => {
                    tracing::warn!(error = %err, path = %legacy_path.display(), "failed auto-importing config.db");
                }
            }
        }

        Ok(torr_db)
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// Loads `BTSets` from `settings.json` (if present and valid) or `redb`, falling back to defaults.
    pub fn load_btsets(&self) -> anyhow::Result<BTSets> {
        {
            let _guard = self.json_lock.lock();
            let json_path = self.data_dir.join("settings.json");
            if json_path.exists()
                && let Ok(raw) = fs::read(&json_path)
                && let Ok(root) = serde_json::from_slice::<serde_json::Value>(&raw)
                && let Some(bt) = root.get("BitTorr")
                && let Ok(mut sets) = serde_json::from_value::<BTSets>(bt.clone())
            {
                sets.normalize();
                return Ok(sets);
            }
        }

        if let Some(bytes) = self.get_raw(SETTINGS_TABLE, SETTINGS_KEY_BITTORR)? {
            let mut sets: BTSets =
                serde_json::from_slice(&bytes).context("failed to deserialize BTSets from redb")?;
            sets.normalize();
            return Ok(sets);
        }

        let sets = BTSets::default();
        if !self.read_only {
            self.save_btsets(&sets)?;
        }
        Ok(sets)
    }

    /// Persists `BTSets` into `redb` and synchronizes `settings.json` (deleting stale JSON when disabled).
    pub fn save_btsets(&self, sets: &BTSets) -> anyhow::Result<BTSets> {
        if self.read_only {
            bail!("read-only DB mode");
        }
        let mut normalized = sets.clone();
        normalized.normalize();
        let bytes = serde_json::to_vec(&normalized)?;

        let _guard = self.json_lock.lock();
        self.commit_with_settings_json_locked(Some(&normalized), || {
            self.put_raw(SETTINGS_TABLE, SETTINGS_KEY_BITTORR, &bytes)
        })?;
        Ok(normalized)
    }

    fn commit_with_settings_json_locked<F>(
        &self,
        sets_opt: Option<&BTSets>,
        commit_fn: F,
    ) -> anyhow::Result<()>
    where
        F: FnOnce() -> anyhow::Result<()>,
    {
        let json_path = self.data_dir.join("settings.json");
        let removing_path = self.data_dir.join("settings.json.removing");
        let (tmp_path_opt, staged_removing) = if let Some(sets) = sets_opt {
            match fs::remove_file(&removing_path) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
            let tmp_path_opt = if sets.store_settings_in_json {
                Some(self.prepare_settings_json_tmp_locked("BitTorr", serde_json::to_value(sets)?)?)
            } else {
                None
            };
            let staged_removing = match fs::rename(&json_path, &removing_path) {
                Ok(()) => true,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
                Err(err) => {
                    if let Some(ref tmp_path) = tmp_path_opt {
                        let _ = fs::remove_file(tmp_path);
                    }
                    return Err(err.into());
                }
            };
            (tmp_path_opt, staged_removing)
        } else {
            (None, false)
        };

        if let Err(err) = commit_fn() {
            if let Some(ref tmp_path) = tmp_path_opt {
                let _ = fs::remove_file(tmp_path);
            }
            if staged_removing && let Err(rb_err) = fs::rename(&removing_path, &json_path) {
                tracing::error!(
                    error = %rb_err,
                    commit_error = %err,
                    "failed to restore settings.json after redb commit failure"
                );
                return Err(err.context(format!(
                    "additionally failed to restore {} from {}: {rb_err}",
                    json_path.display(),
                    removing_path.display()
                )));
            }
            return Err(err);
        }

        if let Some(sets) = sets_opt {
            if sets.store_settings_in_json {
                if let Some(ref tmp_path) = tmp_path_opt
                    && let Err(err) = fs::rename(tmp_path, &json_path)
                {
                    tracing::error!(
                        error = %err,
                        tmp = %tmp_path.display(),
                        dest = %json_path.display(),
                        "failed to publish settings.json after redb commit; keeping committed redb authoritative"
                    );
                    return Ok(());
                }
                if staged_removing
                    && let Err(err) = fs::remove_file(&removing_path)
                    && err.kind() != std::io::ErrorKind::NotFound
                {
                    tracing::warn!(
                        error = %err,
                        path = %removing_path.display(),
                        "failed to remove staged settings.json.removing after commit"
                    );
                }
            } else if staged_removing
                && let Err(err) = fs::remove_file(&removing_path)
                && err.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(
                    error = %err,
                    path = %removing_path.display(),
                    "failed to remove staged settings.json.removing after commit"
                );
            }
        }
        Ok(())
    }

    /// Resets settings to defaults and saves them.
    pub fn reset_btsets(&self) -> anyhow::Result<BTSets> {
        let defaults = BTSets::default();
        self.save_btsets(&defaults)
    }

    /// Inserts or updates a torrent record in `redb`.
    pub fn upsert_torrent(&self, record: &TorrentDBRecord) -> anyhow::Result<()> {
        if self.read_only {
            bail!("read-only DB mode");
        }
        #[cfg(test)]
        if self.fail_upsert.load(std::sync::atomic::Ordering::Acquire) {
            bail!("injected upsert_torrent failure");
        }
        let hash = record.hash.to_ascii_lowercase();
        let bytes = serde_json::to_vec(record)?;
        self.put_raw(TORRENTS_TABLE, &hash, &bytes)
    }

    #[cfg(test)]
    pub(crate) fn set_fail_upsert(&self, fail: bool) {
        self.fail_upsert
            .store(fail, std::sync::atomic::Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn set_fail_list_raw(&self, fail: bool) {
        self.fail_list_raw
            .store(fail, std::sync::atomic::Ordering::Release);
    }

    pub fn get_torrent(&self, hash: &str) -> anyhow::Result<Option<TorrentDBRecord>> {
        let key = hash.to_ascii_lowercase();
        let Some(bytes) = self.get_raw(TORRENTS_TABLE, &key)? else {
            return Ok(None);
        };
        let rec: TorrentDBRecord = serde_json::from_slice(&bytes)?;
        Ok(Some(rec))
    }

    pub fn list_torrents(&self) -> anyhow::Result<Vec<TorrentDBRecord>> {
        let entries = self.list_raw(TORRENTS_TABLE)?;
        let mut out = Vec::with_capacity(entries.len());
        for (k, bytes) in entries {
            match serde_json::from_slice::<TorrentDBRecord>(&bytes) {
                Ok(rec) => out.push(rec),
                Err(err) => {
                    tracing::warn!(
                        key = %k,
                        error = %err,
                        "skipping undecodable torrent record in redb"
                    );
                }
            }
        }
        out.sort_by(|a, b| {
            b.timestamp
                .cmp(&a.timestamp)
                .then_with(|| b.title.cmp(&a.title))
        });
        Ok(out)
    }

    pub fn remove_torrent(&self, hash: &str) -> anyhow::Result<()> {
        if self.read_only {
            bail!("read-only DB mode");
        }
        let key = hash.to_ascii_lowercase();
        self.delete_raw(TORRENTS_TABLE, &key)
    }

    /// Marks a file index as viewed (storing `timecode` only when `track_timecode` is true).
    pub fn set_viewed(
        &self,
        hash: &str,
        file_index: i32,
        timecode: f64,
        track_timecode: bool,
    ) -> anyhow::Result<()> {
        self.set_viewed_inner(hash, file_index, timecode, track_timecode, true)
            .map(|_| ())
    }

    /// Marks a file index as viewed only if absent (never overwriting an existing timecode).
    /// Returns `true` when a new entry was inserted.
    pub fn set_viewed_if_absent(
        &self,
        hash: &str,
        file_index: i32,
        timecode: f64,
        track_timecode: bool,
    ) -> anyhow::Result<bool> {
        self.set_viewed_inner(hash, file_index, timecode, track_timecode, false)
    }

    fn set_viewed_inner(
        &self,
        hash: &str,
        file_index: i32,
        timecode: f64,
        track_timecode: bool,
        overwrite: bool,
    ) -> anyhow::Result<bool> {
        if self.read_only {
            bail!("read-only DB mode");
        }
        let key = hash.to_ascii_lowercase();
        let db = self.rw_db()?;
        let write_txn = db.begin_write()?;
        let changed = {
            let mut table = write_txn.open_table(VIEWED_TABLE)?;
            let mut map = match table.get(key.as_str())? {
                Some(guard) => {
                    serde_json::from_slice::<BTreeMap<i32, f64>>(guard.value()).unwrap_or_default()
                }
                None => BTreeMap::new(),
            };
            if !overwrite && map.contains_key(&file_index) {
                false
            } else {
                let tc = if track_timecode { timecode } else { 0.0 };
                map.insert(file_index, tc);
                let encoded = serde_json::to_vec(&map)?;
                table.insert(key.as_str(), encoded.as_slice())?;
                true
            }
        };
        write_txn.commit()?;
        Ok(changed)
    }

    /// Removes one viewed file index, or all entries for `hash` when `file_index == -1`.
    pub fn remove_viewed(&self, hash: &str, file_index: i32) -> anyhow::Result<()> {
        if self.read_only {
            bail!("read-only DB mode");
        }
        let key = hash.to_ascii_lowercase();
        let db = self.rw_db()?;
        let write_txn = db.begin_write()?;
        {
            let mut table = write_txn.open_table(VIEWED_TABLE)?;
            if file_index == -1 {
                table.remove(key.as_str())?;
            } else {
                let existing = table.get(key.as_str())?.map(|guard| {
                    serde_json::from_slice::<BTreeMap<i32, f64>>(guard.value()).unwrap_or_default()
                });
                if let Some(mut map) = existing {
                    map.remove(&file_index);
                    let encoded = serde_json::to_vec(&map)?;
                    table.insert(key.as_str(), encoded.as_slice())?;
                }
            }
        }
        write_txn.commit()?;
        Ok(())
    }

    /// Lists viewed records for one hash or all hashes when `hash` is empty.
    pub fn list_viewed(&self, hash: &str) -> anyhow::Result<Vec<Viewed>> {
        let mut out = Vec::new();
        if !hash.is_empty() {
            let key = hash.to_ascii_lowercase();
            if let Some(bytes) = self.get_raw(VIEWED_TABLE, &key)?
                && let Ok(map) = serde_json::from_slice::<BTreeMap<i32, f64>>(&bytes)
            {
                for (file_index, timecode) in map {
                    out.push(Viewed {
                        hash: key.clone(),
                        file_index,
                        timecode,
                    });
                }
            }
            return Ok(out);
        }

        for (key, bytes) in self.list_raw(VIEWED_TABLE)? {
            if let Ok(map) = serde_json::from_slice::<BTreeMap<i32, f64>>(&bytes) {
                for (file_index, timecode) in map {
                    out.push(Viewed {
                        hash: key.clone(),
                        file_index,
                        timecode,
                    });
                }
            }
        }
        Ok(out)
    }

    pub fn load_waf(&self) -> anyhow::Result<WafLists> {
        if let Some(bytes) = self.get_raw(WAF_TABLE, WAF_KEY_LISTS)? {
            let waf: WafLists = serde_json::from_slice(&bytes)?;
            return Ok(waf);
        }
        Ok(WafLists::default())
    }

    pub fn save_waf(&self, waf: &WafLists) -> anyhow::Result<()> {
        if self.read_only {
            bail!("read-only DB mode");
        }
        let bytes = serde_json::to_vec(waf)?;
        self.put_raw(WAF_TABLE, WAF_KEY_LISTS, &bytes)
    }

    fn rw_db(&self) -> anyhow::Result<&Database> {
        match &self.backend {
            DbBackend::ReadWrite(db) => Ok(db.as_ref()),
            DbBackend::ReadOnly(_) => bail!("read-only DB mode"),
        }
    }

    fn get_raw(
        &self,
        table_def: TableDefinition<&str, &[u8]>,
        key: &str,
    ) -> anyhow::Result<Option<Vec<u8>>> {
        match &self.backend {
            DbBackend::ReadWrite(db) => {
                let read_txn = db.begin_read()?;
                let table = read_txn.open_table(table_def)?;
                Ok(table.get(key)?.map(|g| g.value().to_vec()))
            }
            DbBackend::ReadOnly(Some(db)) => {
                let read_txn = db.begin_read()?;
                match read_txn.open_table(table_def) {
                    Ok(table) => Ok(table.get(key)?.map(|g| g.value().to_vec())),
                    Err(redb::TableError::TableDoesNotExist(_)) => Ok(None),
                    Err(err) => Err(err.into()),
                }
            }
            DbBackend::ReadOnly(None) => Ok(None),
        }
    }

    fn list_raw(
        &self,
        table_def: TableDefinition<&str, &[u8]>,
    ) -> anyhow::Result<Vec<(String, Vec<u8>)>> {
        #[cfg(test)]
        if self
            .fail_list_raw
            .load(std::sync::atomic::Ordering::Acquire)
        {
            bail!("injected list_raw failure");
        }
        match &self.backend {
            DbBackend::ReadWrite(db) => {
                let read_txn = db.begin_read()?;
                let table = read_txn.open_table(table_def)?;
                collect_table_entries(&table)
            }
            DbBackend::ReadOnly(Some(db)) => {
                let read_txn = db.begin_read()?;
                match read_txn.open_table(table_def) {
                    Ok(table) => collect_table_entries(&table),
                    Err(redb::TableError::TableDoesNotExist(_)) => Ok(Vec::new()),
                    Err(err) => Err(err.into()),
                }
            }
            DbBackend::ReadOnly(None) => Ok(Vec::new()),
        }
    }

    fn put_raw(
        &self,
        table_def: TableDefinition<&str, &[u8]>,
        key: &str,
        value: &[u8],
    ) -> anyhow::Result<()> {
        let db = self.rw_db()?;
        let write_txn = db.begin_write()?;
        {
            let mut table = write_txn.open_table(table_def)?;
            table.insert(key, value)?;
        }
        write_txn.commit()?;
        Ok(())
    }

    fn delete_raw(&self, table_def: TableDefinition<&str, &[u8]>, key: &str) -> anyhow::Result<()> {
        let db = self.rw_db()?;
        let write_txn = db.begin_write()?;
        {
            let mut table = write_txn.open_table(table_def)?;
            table.remove(key)?;
        }
        write_txn.commit()?;
        Ok(())
    }

    fn prepare_settings_json_tmp_locked(
        &self,
        key: &str,
        value: serde_json::Value,
    ) -> anyhow::Result<PathBuf> {
        use std::io::Write;
        let path = self.data_dir.join("settings.json");
        let mut root = if path.exists() {
            let raw = fs::read(&path)?;
            serde_json::from_slice::<serde_json::Map<String, serde_json::Value>>(&raw)
                .unwrap_or_default()
        } else {
            serde_json::Map::new()
        };
        root.insert(key.to_owned(), value);

        let pretty = serde_json::to_vec_pretty(&root)?;
        let tmp_path = self.data_dir.join("settings.json.tmp");
        let mut file = fs::File::create(&tmp_path)?;
        file.write_all(&pretty)?;
        file.sync_all()?;
        Ok(tmp_path)
    }

    /// Imports settings, torrents, and viewed progress from Go TorrServer `config.db` (`bbolt`).
    pub fn import_bbolt_file(&self, path: &Path) -> anyhow::Result<bbolt::ImportStats> {
        let bytes = fs::read(path)
            .with_context(|| format!("failed to read legacy config.db at {}", path.display()))?;
        self.import_bbolt_bytes(&bytes)
    }

    /// Imports parsed Go TorrServer `config.db` bytes in a single atomic transaction.
    pub fn import_bbolt_bytes(&self, bytes: &[u8]) -> anyhow::Result<bbolt::ImportStats> {
        if self.read_only {
            bail!("read-only DB mode");
        }
        let parsed = bbolt::parse_bbolt_torrserver_db(bytes)?;
        let db = self.rw_db()?;
        let _guard = self.json_lock.lock();
        let mut stats = bbolt::ImportStats::default();

        self.commit_with_settings_json_locked(parsed.settings.as_ref(), || {
            let write_txn = db.begin_write()?;
            {
                if let Some(ref sets) = parsed.settings {
                    let mut settings_tbl = write_txn.open_table(SETTINGS_TABLE)?;
                    let encoded = serde_json::to_vec(sets)?;
                    settings_tbl.insert(SETTINGS_KEY_BITTORR, encoded.as_slice())?;
                    stats.imported_settings = true;
                }

                {
                    let mut torrents_tbl = write_txn.open_table(TORRENTS_TABLE)?;
                    for rec in &parsed.torrents {
                        let encoded = serde_json::to_vec(rec)?;
                        torrents_tbl.insert(rec.hash.as_str(), encoded.as_slice())?;
                        stats.imported_torrents += 1;
                    }
                }

                {
                    let mut viewed_tbl = write_txn.open_table(VIEWED_TABLE)?;
                    let mut grouped: BTreeMap<String, BTreeMap<i32, f64>> = BTreeMap::new();
                    for v in &parsed.viewed {
                        grouped
                            .entry(v.hash.clone())
                            .or_default()
                            .insert(v.file_index, v.timecode);
                        stats.imported_viewed += 1;
                    }
                    for (hash, incoming_map) in grouped {
                        let mut merged = match viewed_tbl.get(hash.as_str())? {
                            Some(guard) => {
                                serde_json::from_slice::<BTreeMap<i32, f64>>(guard.value())
                                    .unwrap_or_default()
                            }
                            None => BTreeMap::new(),
                        };
                        merged.extend(incoming_map);
                        let encoded = serde_json::to_vec(&merged)?;
                        viewed_tbl.insert(hash.as_str(), encoded.as_slice())?;
                    }
                }
            }

            write_txn.commit()?;
            Ok(())
        })?;

        Ok(stats)
    }
}

fn collect_table_entries(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
) -> anyhow::Result<Vec<(String, Vec<u8>)>> {
    let mut entries = Vec::new();
    for item in table.iter()? {
        let (k, v) = item?;
        entries.push((k.value().to_owned(), v.value().to_vec()));
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use std::thread;

    use tempfile::TempDir;

    use super::*;

    #[test]
    fn settings_torrents_and_viewed_roundtrip() {
        let dir = TempDir::new().expect("temp dir");
        let db = TorrDb::open(dir.path(), false).expect("open redb");

        let mut sets = db.load_btsets().expect("load defaults");
        assert_eq!(sets.cache_size, 64 * 1024 * 1024);

        sets.cache_size = 128 * 1024 * 1024;
        sets.track_timecode = true;
        db.save_btsets(&sets).expect("save btsets");

        let reloaded = db.load_btsets().expect("reload btsets");
        assert_eq!(reloaded.cache_size, 128 * 1024 * 1024);
        assert!(reloaded.track_timecode);
        assert!(dir.path().join("settings.json").exists());

        let rec = TorrentDBRecord {
            hash: "AABBCCDDEEFF00112233445566778899AABBCCDD".to_owned(),
            title: "Movie".to_owned(),
            category: "movie".to_owned(),
            poster: String::new(),
            data: String::new(),
            timestamp: 100,
            size: 2048,
            trackers: vec!["udp://tracker.opentrackr.org:1337/announce".to_owned()],
            info_bytes: bytes::Bytes::from_static(&[1, 2, 3]),
        };
        db.upsert_torrent(&rec).expect("upsert torrent");
        let got = db
            .get_torrent("aabbccddeeff00112233445566778899aabbccdd")
            .expect("get torrent")
            .expect("torrent exists");
        assert_eq!(got.title, "Movie");
        assert_eq!(db.list_torrents().expect("list").len(), 1);

        db.set_viewed(&rec.hash, 1, 42.5, true).expect("set viewed");
        db.set_viewed(&rec.hash, 2, 10.0, false)
            .expect("set viewed 2");
        let viewed = db.list_viewed(&rec.hash).expect("list viewed");
        assert_eq!(viewed.len(), 2);
        assert_eq!(viewed[0].timecode, 42.5);
        assert_eq!(viewed[1].timecode, 0.0);

        db.remove_viewed(&rec.hash, 1).expect("rem viewed 1");
        assert_eq!(db.list_viewed(&rec.hash).expect("list viewed").len(), 1);
        db.remove_viewed(&rec.hash, -1).expect("rem all viewed");
        assert!(db.list_viewed(&rec.hash).expect("list viewed").is_empty());
    }

    #[test]
    fn multithreaded_redb_transactions_are_safe() {
        let dir = TempDir::new().expect("temp dir");
        let db = TorrDb::open(dir.path(), false).expect("open redb");

        let mut handles = Vec::new();
        for worker in 0..8 {
            let db_clone = db.clone();
            handles.push(thread::spawn(move || {
                for i in 0..25 {
                    let hash = format!("{worker:08x}{i:032x}");
                    let rec = TorrentDBRecord {
                        hash: hash.clone(),
                        title: format!("Item {worker}-{i}"),
                        category: "tv".to_owned(),
                        poster: String::new(),
                        data: String::new(),
                        timestamp: (worker * 100 + i) as i64,
                        size: 1024,
                        trackers: vec![],
                        info_bytes: bytes::Bytes::new(),
                    };
                    db_clone.upsert_torrent(&rec).expect("concurrent upsert");
                    db_clone
                        .set_viewed(&hash, 1, i as f64, true)
                        .expect("concurrent viewed");
                    let _ = db_clone.list_torrents().expect("concurrent list");
                }
            }));
        }

        for h in handles {
            h.join().expect("thread join");
        }

        assert_eq!(db.list_torrents().expect("final list").len(), 200);
        assert_eq!(db.list_viewed("").expect("all viewed").len(), 200);
    }

    #[test]
    fn save_btsets_deletes_stale_settings_json_when_disabled() {
        let dir = TempDir::new().expect("temp dir");
        let db = TorrDb::open(dir.path(), false).expect("open redb");
        let json_path = dir.path().join("settings.json");

        let mut sets = BTSets {
            store_settings_in_json: true,
            cache_size: 128 * 1024 * 1024,
            ..BTSets::default()
        };
        db.save_btsets(&sets).expect("save with json enabled");
        assert!(json_path.exists());

        sets.store_settings_in_json = false;
        sets.cache_size = 32 * 1024 * 1024;
        db.save_btsets(&sets).expect("save with json disabled");
        assert!(!json_path.exists());

        drop(db);
        let reopened = TorrDb::open(dir.path(), false).expect("reopen redb");
        let loaded = reopened.load_btsets().expect("reload btsets");
        assert!(!loaded.store_settings_in_json);
        assert_eq!(loaded.cache_size, 32 * 1024 * 1024);
    }

    #[test]
    fn save_btsets_and_import_fail_atomically_when_stale_settings_json_cannot_be_removed() {
        let dir = TempDir::new().expect("temp dir");
        let db = TorrDb::open(dir.path(), false).expect("open redb");

        let initial = BTSets {
            store_settings_in_json: true,
            cache_size: 64 * 1024 * 1024,
            ..BTSets::default()
        };
        db.save_btsets(&initial).expect("save initial");

        // Block staging rename `settings.json -> settings.json.removing` with a non-empty directory.
        let blocking_dir = dir.path().join("settings.json.removing");
        std::fs::create_dir_all(&blocking_dir).expect("mkdir removing");
        std::fs::write(blocking_dir.join("keep"), b"x").expect("write blocker");

        let mut next = initial.clone();
        next.store_settings_in_json = false;
        next.cache_size = 128 * 1024 * 1024;
        assert!(
            db.save_btsets(&next).is_err(),
            "save_btsets must fail when settings.json cannot be removed"
        );
        // Verify redb was NOT mutated before the failed JSON removal.
        let raw_redb = db
            .get_raw(SETTINGS_TABLE, SETTINGS_KEY_BITTORR)
            .expect("read raw")
            .expect("present");
        let in_redb: BTSets = serde_json::from_slice(&raw_redb).expect("decode redb");
        assert_eq!(in_redb.cache_size, 64 * 1024 * 1024);
        assert!(in_redb.store_settings_in_json);

        // import_bbolt_bytes must also fail cleanly before committing redb when settings.json cannot be removed.
        let bbolt_bytes = bbolt::build_test_bbolt_with_settings(
            br#"{"CacheSize":268435456,"StoreSettingsInJson":false,"TorznabUrls":[{"Host":"x","CatType":""}]}"#,
        );
        assert!(
            db.import_bbolt_bytes(&bbolt_bytes).is_err(),
            "import_bbolt_bytes must fail when settings.json cannot be removed"
        );
        let raw_redb_after = db
            .get_raw(SETTINGS_TABLE, SETTINGS_KEY_BITTORR)
            .expect("read raw after import")
            .expect("present");
        let in_redb_after: BTSets = serde_json::from_slice(&raw_redb_after).expect("decode");
        assert_eq!(in_redb_after.cache_size, 64 * 1024 * 1024);

        // Also test set_viewed_if_absent preserving existing timecode.
        let h = "0123456789abcdef0123456789abcdef01234567";
        db.set_viewed(h, 1, 77.5, true)
            .expect("set explicit timecode");
        assert!(
            !db.set_viewed_if_absent(h, 1, 0.0, false)
                .expect("if absent")
        );
        assert!(
            db.set_viewed_if_absent(h, 2, 0.0, false)
                .expect("insert new")
        );
        let viewed = db.list_viewed(h).expect("list viewed");
        let f1 = viewed.iter().find(|v| v.file_index == 1).unwrap();
        assert!((f1.timecode - 77.5).abs() < f64::EPSILON);
    }

    #[test]
    fn leftover_settings_json_removing_file_does_not_block_save_btsets() {
        let dir = TempDir::new().expect("temp dir");
        let db = TorrDb::open(dir.path(), false).expect("open redb");

        let initial = BTSets {
            store_settings_in_json: true,
            cache_size: 64 * 1024 * 1024,
            ..BTSets::default()
        };
        db.save_btsets(&initial).expect("save initial");
        assert!(dir.path().join("settings.json").exists());

        // Simulate crash leaving a regular `settings.json.removing` file behind.
        let stale_removing = dir.path().join("settings.json.removing");
        std::fs::write(&stale_removing, b"{\"CacheSize\":1}").expect("write stale removing");

        let mut next = initial.clone();
        next.store_settings_in_json = false;
        next.cache_size = 96 * 1024 * 1024;
        let saved = db
            .save_btsets(&next)
            .expect("leftover settings.json.removing must be cleaned before staging");
        assert!(!saved.store_settings_in_json);
        assert_eq!(saved.cache_size, 96 * 1024 * 1024);
        assert!(!dir.path().join("settings.json").exists());
        assert!(!stale_removing.exists());

        drop(db);
        let reopened = TorrDb::open(dir.path(), false).expect("reopen redb");
        let loaded = reopened.load_btsets().expect("reload btsets");
        assert!(!loaded.store_settings_in_json);
        assert_eq!(loaded.cache_size, 96 * 1024 * 1024);
    }

    #[test]
    fn staged_json_restores_old_a_on_commit_failure() {
        let dir = TempDir::new().expect("temp dir");
        let db = TorrDb::open(dir.path(), false).expect("open redb");

        let sets_a = BTSets {
            store_settings_in_json: true,
            cache_size: 64 * 1024 * 1024,
            ..BTSets::default()
        };
        db.save_btsets(&sets_a).expect("save A");

        let sets_b = BTSets {
            store_settings_in_json: true,
            cache_size: 128 * 1024 * 1024,
            ..BTSets::default()
        };
        let err = {
            let _guard = db.json_lock.lock();
            db.commit_with_settings_json_locked(Some(&sets_b), || {
                Err(anyhow::anyhow!("simulated redb commit failure"))
            })
        };
        assert!(err.is_err());
        assert!(dir.path().join("settings.json").exists());
        assert!(!dir.path().join("settings.json.tmp").exists());
        assert!(!dir.path().join("settings.json.removing").exists());

        let loaded = db.load_btsets().expect("load A");
        assert_eq!(loaded.cache_size, 64 * 1024 * 1024);
    }

    #[test]
    fn staged_json_keeps_committed_b_when_post_commit_publish_interrupted() {
        let dir = TempDir::new().expect("temp dir");
        let db = TorrDb::open(dir.path(), false).expect("open redb");

        let sets_a = BTSets {
            store_settings_in_json: true,
            cache_size: 64 * 1024 * 1024,
            ..BTSets::default()
        };
        db.save_btsets(&sets_a).expect("save A");

        let sets_b = BTSets {
            store_settings_in_json: true,
            cache_size: 128 * 1024 * 1024,
            ..BTSets::default()
        };
        // Simulate crash right after staging `settings.json -> settings.json.removing`
        // and committing B into `redb`, before `settings.json.tmp -> settings.json`.
        let json_path = dir.path().join("settings.json");
        let removing_path = dir.path().join("settings.json.removing");
        let tmp_path = dir.path().join("settings.json.tmp");
        std::fs::rename(&json_path, &removing_path).expect("stage removing");
        let bytes_b = serde_json::to_vec(&sets_b).expect("serialize B");
        db.put_raw(SETTINGS_TABLE, SETTINGS_KEY_BITTORR, &bytes_b)
            .expect("commit B");
        std::fs::write(&tmp_path, b"{}").expect("leave tmp behind");
        drop(db);

        let reopened = TorrDb::open(dir.path(), false).expect("reopen redb");
        let loaded = reopened
            .load_btsets()
            .expect("load after interrupted publish");
        assert_eq!(
            loaded.cache_size,
            128 * 1024 * 1024,
            "committed redb B must win over interrupted JSON publish (I7)"
        );
    }

    #[test]
    fn list_torrents_skips_corrupt_record_and_loads_valid_ones() {
        let dir = TempDir::new().expect("temp dir");
        let db = TorrDb::open(dir.path(), false).expect("open redb");
        let valid = TorrentDBRecord {
            hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            title: "Valid".to_owned(),
            category: String::new(),
            poster: String::new(),
            data: String::new(),
            timestamp: 100,
            size: 1024,
            trackers: Vec::new(),
            info_bytes: bytes::Bytes::new(),
        };
        db.upsert_torrent(&valid).expect("upsert valid");
        db.put_raw(
            TORRENTS_TABLE,
            "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
            b"{not-valid-json",
        )
        .expect("insert corrupt");

        let list = db.list_torrents().expect("list must skip corrupt record");
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].hash, valid.hash);
    }
}
