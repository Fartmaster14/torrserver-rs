use std::{
    marker::PhantomData,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

use anyhow::{Context, bail};
use buffers::{ByteBuf, ByteBufOwned};
use librqbit_core::{
    lengths::{ChunkInfo, ValidPieceIndex},
    torrent_metainfo::ValidatedTorrentMetaV1Info,
};
use peer_binary_protocol::{DoubleBufHelper, Piece};
use sha1w::{ISha1, Sha1};
use tracing::{debug, trace, warn};

use crate::{
    file_info::FileInfo,
    storage::TorrentStorage,
    type_aliases::{BF, FileInfos, PeerHandle},
};

pub fn update_hash_from_file<Sha1: ISha1>(
    file_id: usize,
    file_info: &FileInfo,
    mut pos: u64,
    files: &dyn TorrentStorage,
    hash: &mut Sha1,
    buf: &mut [u8],
    mut bytes_to_read: usize,
) -> anyhow::Result<()> {
    let mut read = 0;
    while bytes_to_read > 0 {
        let chunk = std::cmp::min(buf.len(), bytes_to_read);
        if file_info.attrs.padding {
            buf[..chunk].fill(0);
        } else {
            files
                .pread_exact(file_id, pos, &mut buf[..chunk])
                .with_context(|| {
                    format!("failed reading chunk of size {chunk}, read so far {read}")
                })?;
        }
        bytes_to_read -= chunk;
        read += chunk;
        pos += chunk as u64;
        hash.update(&buf[..chunk]);
    }
    Ok(())
}

pub(crate) struct FileOps<'a> {
    torrent: &'a ValidatedTorrentMetaV1Info<ByteBufOwned>,
    files: &'a dyn TorrentStorage,
    file_infos: &'a FileInfos,
    phantom_data: PhantomData<Sha1>,
}

impl<'a> FileOps<'a> {
    pub fn new(
        torrent: &'a ValidatedTorrentMetaV1Info<ByteBufOwned>,
        files: &'a dyn TorrentStorage,
        file_infos: &'a FileInfos,
    ) -> Self {
        Self {
            torrent,
            files,
            file_infos,
            phantom_data: PhantomData,
        }
    }

    fn first_file_for_offset(&self, abs_offset: u64) -> usize {
        self.file_infos
            .partition_point(|fi| fi.offset_in_torrent <= abs_offset)
            .saturating_sub(1)
    }

    // Returns the bitvector with pieces we have.
    pub fn initial_check(
        &self,
        progress: &AtomicU64,
        pause_requested: &AtomicBool,
    ) -> anyhow::Result<BF> {
        let mut have_pieces =
            BF::from_boxed_slice(vec![0u8; self.torrent.lengths().piece_bitfield_bytes()].into());
        let mut piece_files = Vec::<usize>::new();

        #[derive(Debug)]
        struct CurrentFile<'a> {
            index: usize,
            fi: &'a FileInfo,
            processed_bytes: u64,
            is_broken: bool,
        }
        impl CurrentFile<'_> {
            fn remaining(&self) -> u64 {
                self.fi.len - self.processed_bytes
            }
            fn mark_processed_bytes(&mut self, bytes: u64) {
                self.processed_bytes += bytes
            }
        }
        let mut file_iterator = self
            .file_infos
            .iter()
            .enumerate()
            .map(|(idx, fi)| CurrentFile {
                index: idx,
                fi,
                processed_bytes: 0,
                is_broken: false,
            });

        let mut current_file = file_iterator.next().context("empty input file list")?;

        let mut read_buffer = vec![0u8; 65536];

        for piece_info in self.torrent.lengths().iter_piece_infos() {
            if pause_requested.load(Ordering::Relaxed) {
                bail!("initial check paused");
            }

            piece_files.clear();
            let mut computed_hash = Sha1::new();
            let mut piece_remaining = piece_info.len as usize;
            let mut some_files_broken = false;
            progress.fetch_add(piece_info.len as u64, Ordering::Relaxed);

            while piece_remaining > 0 {
                let mut to_read_in_file: usize =
                    std::cmp::min(current_file.remaining(), piece_remaining as u64).try_into()?;

                // Keep changing the current file to next until we find a file that has greater than 0 length.
                while to_read_in_file == 0 {
                    current_file = file_iterator.next().context("broken torrent metadata")?;

                    to_read_in_file =
                        std::cmp::min(current_file.remaining(), piece_remaining as u64)
                            .try_into()?;
                }

                piece_files.push(current_file.index);

                let pos = current_file.processed_bytes;
                piece_remaining -= to_read_in_file;
                current_file.mark_processed_bytes(to_read_in_file as u64);

                if current_file.is_broken {
                    // no need to read.
                    continue;
                }

                if let Err(err) = update_hash_from_file(
                    current_file.index,
                    current_file.fi,
                    pos,
                    self.files,
                    &mut computed_hash,
                    &mut read_buffer,
                    to_read_in_file,
                ) {
                    debug!(
                        "error reading from file {} ({:?}) at {}: {:#}",
                        current_file.index, current_file.fi.relative_filename, pos, &err
                    );
                    current_file.is_broken = true;
                    some_files_broken = true;
                }
            }

            if some_files_broken {
                trace!(
                    "piece {} had errors, marking as needed",
                    piece_info.piece_index
                );
                continue;
            }

            if self
                .torrent
                .info()
                .compare_hash(piece_info.piece_index.get(), computed_hash.finish())
                .context("bug: either torrent info broken or we have a bug - piece index invalid")?
            {
                have_pieces.set(piece_info.piece_index.get() as usize, true);
            }
        }

        Ok(have_pieces)
    }

    pub fn check_piece(&self, piece_index: ValidPieceIndex) -> anyhow::Result<bool> {
        if cfg!(feature = "_disable_disk_write_net_benchmark") {
            return Ok(true);
        }

        let mut h = Sha1::new();
        let piece_length = self.torrent.lengths().piece_length(piece_index);
        let mut absolute_offset = self.torrent.lengths().piece_offset(piece_index);
        let mut buf = vec![0u8; std::cmp::min(65536, piece_length as usize)];

        let mut piece_remaining_bytes = piece_length as usize;
        let start_idx = self.first_file_for_offset(absolute_offset);

        for (file_idx, fi) in self.file_infos.iter().enumerate().skip(start_idx) {
            let file_len = fi.len;
            let file_end = fi.offset_in_torrent.saturating_add(file_len);
            if absolute_offset >= file_end {
                continue;
            }
            let rel_offset = absolute_offset.saturating_sub(fi.offset_in_torrent);
            let file_remaining_len = file_len - rel_offset;

            let to_read_in_file: usize =
                std::cmp::min(file_remaining_len, piece_remaining_bytes as u64).try_into()?;
            trace!(
                "piece={}, file_idx={}, seeking to {}",
                piece_index, file_idx, rel_offset,
            );
            update_hash_from_file(
                file_idx,
                fi,
                rel_offset,
                self.files,
                &mut h,
                &mut buf,
                to_read_in_file,
            )
            .with_context(|| {
                format!(
                    "error reading {to_read_in_file} bytes, file_id: {file_idx} (\"{:?}\")",
                    fi.relative_filename
                )
            })?;

            piece_remaining_bytes -= to_read_in_file;

            if piece_remaining_bytes == 0 {
                break;
            }

            absolute_offset = file_end;
        }

        match self
            .torrent
            .info()
            .compare_hash(piece_index.get(), h.finish())
        {
            Some(true) => {
                trace!("piece={} hash matches", piece_index);
                Ok(true)
            }
            Some(false) => {
                let piece_length = self.torrent.lengths().piece_length(piece_index);
                let absolute_offset = self.torrent.lengths().piece_offset(piece_index);
                warn!(
                    piece_length,
                    absolute_offset, "the piece={} hash does not match", piece_index
                );
                Ok(false)
            }
            None => {
                // this is probably a bug?
                warn!("compare_hash() did not find the piece");
                anyhow::bail!("compare_hash() did not find the piece");
            }
        }
    }

    pub fn read_chunk(
        &self,
        who_sent: PeerHandle,
        chunk_info: &ChunkInfo,
        result_buf: &mut [u8],
    ) -> anyhow::Result<()> {
        if result_buf.len() < chunk_info.size as usize {
            anyhow::bail!("read_chunk(): not enough capacity in the provided buffer")
        }
        let mut absolute_offset = self.torrent.lengths().chunk_absolute_offset(chunk_info);
        let mut buf = result_buf;
        let start_idx = self.first_file_for_offset(absolute_offset);

        for (file_idx, file_info) in self.file_infos.iter().enumerate().skip(start_idx) {
            let file_len = file_info.len;
            let file_end = file_info.offset_in_torrent.saturating_add(file_len);
            if absolute_offset >= file_end {
                continue;
            }
            let rel_offset = absolute_offset.saturating_sub(file_info.offset_in_torrent);
            let file_remaining_len = file_len - rel_offset;
            let to_read_in_file = std::cmp::min(file_remaining_len, buf.len() as u64).try_into()?;

            trace!(
                "piece={}, handle={}, file_idx={}, seeking to {}. To read chunk: {:?}",
                chunk_info.piece_index, who_sent, file_idx, rel_offset, &chunk_info
            );
            if file_info.attrs.padding {
                buf[..to_read_in_file].fill(0);
            } else {
                self.files
                    .pread_exact(file_idx, rel_offset, &mut buf[..to_read_in_file])
                    .with_context(|| {
                        format!("error reading {file_idx} bytes, file_id: {to_read_in_file}")
                    })?;
            }

            buf = &mut buf[to_read_in_file..];

            if buf.is_empty() {
                break;
            }

            absolute_offset = file_end;
        }

        Ok(())
    }

    pub fn write_chunk(
        &self,
        who_sent: PeerHandle,
        data: &Piece<ByteBuf<'a>>,
        chunk_info: &ChunkInfo,
    ) -> anyhow::Result<()> {
        let mut absolute_offset = self.torrent.lengths().chunk_absolute_offset(chunk_info);
        let mut data = DoubleBufHelper::new(data.data().0, data.data().1);
        let start_idx = self.first_file_for_offset(absolute_offset);

        for (file_idx, file_info) in self.file_infos.iter().enumerate().skip(start_idx) {
            let file_len = file_info.len;
            let file_end = file_info.offset_in_torrent.saturating_add(file_len);
            if absolute_offset >= file_end {
                continue;
            }
            let rel_offset = absolute_offset.saturating_sub(file_info.offset_in_torrent);
            let remaining_len = file_len - rel_offset;
            let to_write = std::cmp::min(data.len() as u64, remaining_len).try_into()?;

            trace!(
                "piece={}, chunk={:?}, handle={}, begin={}, file={}, writing {} bytes at {}",
                chunk_info.piece_index,
                chunk_info,
                who_sent,
                chunk_info.offset,
                file_idx,
                to_write,
                rel_offset
            );
            let slices = data.as_ioslices(to_write);
            debug_assert_eq!(slices[0].len() + slices[1].len(), to_write);
            if !file_info.attrs.padding {
                let written = self
                    .files
                    .pwrite_all_vectored(file_idx, rel_offset, slices)
                    .with_context(|| {
                        format!(
                            "error writing to file {file_idx} (\"{:?}\")",
                            file_info.relative_filename
                        )
                    })?;
                debug_assert_eq!(written, to_write);
            }
            data.advance(to_write);
            if data.is_empty() {
                break;
            }

            absolute_offset = file_end;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ManagedTorrentShared, TorrentMetadata};
    use clone_to_owned::CloneToOwned;
    use librqbit_core::torrent_metainfo::{FileDetailsAttrs, torrent_from_bytes};
    use parking_lot::Mutex;
    use std::path::Path;

    struct MemStorage {
        files: Mutex<Vec<Vec<u8>>>,
    }

    impl TorrentStorage for MemStorage {
        fn init(
            &mut self,
            _shared: &ManagedTorrentShared,
            _metadata: &TorrentMetadata,
        ) -> anyhow::Result<()> {
            Ok(())
        }

        fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
            let files = self.files.lock();
            let f = files.get(file_id).context("file_id out of bounds")?;
            let start = offset as usize;
            let end = start + buf.len();
            buf.copy_from_slice(&f[start..end]);
            Ok(())
        }

        fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
            let mut files = self.files.lock();
            let f = files.get_mut(file_id).context("file_id out of bounds")?;
            let start = offset as usize;
            let end = start + buf.len();
            f[start..end].copy_from_slice(buf);
            Ok(())
        }

        fn remove_file(&self, _file_id: usize, _filename: &Path) -> anyhow::Result<()> {
            Ok(())
        }

        fn remove_directory_if_empty(&self, _path: &Path) -> anyhow::Result<()> {
            Ok(())
        }

        fn ensure_file_length(&self, _file_id: usize, _length: u64) -> anyhow::Result<()> {
            Ok(())
        }

        fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
            Ok(Box::new(MemStorage {
                files: Mutex::new(self.files.lock().clone()),
            }))
        }
    }

    fn make_fi(offset_in_torrent: u64, len: u64, padding: bool) -> FileInfo {
        FileInfo {
            relative_filename: "f".into(),
            offset_in_torrent,
            len,
            piece_range: 0..1,
            attrs: FileDetailsAttrs {
                padding,
                ..Default::default()
            },
        }
    }

    #[test]
    fn first_file_for_offset_handles_multifile_and_zero_length_files() {
        // Total payload: 350 bytes across 6 entries including leading & adjacent zero-length/padding files.
        // piece_length = 128 -> pieces: [0..128), [128..256), [256..350).
        let payload: Vec<u8> = (0..350u32).map(|i| (i * 31 + 7) as u8).collect();
        let piece_len = 128usize;
        let mut hashes = Vec::new();
        for chunk in payload.chunks(piece_len) {
            let mut h = Sha1::new();
            h.update(chunk);
            hashes.extend_from_slice(&h.finish());
        }

        let mut torrent_bytes = Vec::new();
        torrent_bytes.extend_from_slice(b"d4:infod5:filesl");
        // 0: leading zero-length padding
        torrent_bytes.extend_from_slice(b"d4:attr1:p6:lengthi0e4:pathl4:pad0ee");
        // 1: normal file [0, 100)
        torrent_bytes.extend_from_slice(b"d6:lengthi100e4:pathl2:f1ee");
        // 2: zero-length normal file at boundary 100
        torrent_bytes.extend_from_slice(b"d6:lengthi0e4:pathl2:z1ee");
        // 3: adjacent zero-length padding at boundary 100
        torrent_bytes.extend_from_slice(b"d4:attr1:p6:lengthi0e4:pathl4:pad1ee");
        // 4: normal file [100, 150)
        torrent_bytes.extend_from_slice(b"d6:lengthi50e4:pathl2:f2ee");
        // 5: normal file [150, 350)
        torrent_bytes.extend_from_slice(b"d6:lengthi200e4:pathl2:f3ee");
        torrent_bytes.extend_from_slice(
            format!("e4:name4:test12:piece lengthi{piece_len}e6:pieces{}:", hashes.len()).as_bytes(),
        );
        torrent_bytes.extend_from_slice(&hashes);
        torrent_bytes.extend_from_slice(b"ee");

        let torrent_bytes = bytes::Bytes::from(torrent_bytes);
        let parsed = torrent_from_bytes(&torrent_bytes)
            .expect("parse multifile torrent")
            .clone_to_owned(Some(&torrent_bytes));
        let meta_owned = parsed.info.data.validate().expect("validate info");
        let file_infos = vec![
            make_fi(0, 0, true),
            make_fi(0, 100, false),
            make_fi(100, 0, false),
            make_fi(100, 0, true),
            make_fi(100, 50, false),
            make_fi(150, 200, false),
        ];
        let storage = MemStorage {
            files: Mutex::new(vec![
                vec![],
                vec![0u8; 100],
                vec![],
                vec![],
                vec![0u8; 50],
                vec![0u8; 200],
            ]),
        };
        let ops = FileOps::new(&meta_owned, &storage, &file_infos);
        let lengths = meta_owned.lengths();
        let peer: PeerHandle = "127.0.0.1:6881".parse().unwrap();

        // Write every piece via real FileOps::write_chunk, read back via read_chunk, verify via check_piece.
        for piece_info in lengths.iter_piece_infos() {
            let pid = piece_info.piece_index;
            let p_off = lengths.piece_offset(pid) as usize;
            let p_len = piece_info.len as usize;
            let ci = lengths
                .iter_chunk_infos(pid)
                .next()
                .expect("chunk info for piece");
            assert_eq!(ci.offset, 0);
            assert_eq!(ci.size, piece_info.len);
            let data = &payload[p_off..p_off + p_len];
            let piece = Piece::from_data(pid.get(), 0, data);
            ops.write_chunk(peer, &piece, &ci)
                .expect("write_chunk across boundaries");

            let mut read_back = vec![0u8; p_len];
            ops.read_chunk(peer, &ci, &mut read_back)
                .expect("read_chunk across boundaries");
            assert_eq!(read_back.as_slice(), data);
            assert!(
                ops.check_piece(pid).expect("check_piece"),
                "SHA-1 mismatch on piece {}",
                pid.get()
            );
        }
    }
}
