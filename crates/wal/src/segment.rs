//! One WAL segment file: records are appended to an in-memory buffer and
//! become durable on `sync`, which writes the buffer and calls fsync.
//! Batching many appends per `sync` is what group commit builds on.

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::Record;

/// File name for the segment whose first record has `base_offset`.
/// Zero-padded so a directory listing sorts segments in log order.
pub fn segment_file_name(base_offset: u64) -> String {
    format!("{base_offset:020}.wal")
}

pub struct SegmentWriter {
    file: File,
    path: PathBuf,
    next_offset: u64,
    pending: Vec<u8>,
    synced_len: u64,
}

impl SegmentWriter {
    /// Creates a new segment in `dir`. Fails if the file already exists,
    /// so a segment is never silently overwritten.
    pub fn create(dir: &Path, base_offset: u64) -> io::Result<Self> {
        let path = dir.join(segment_file_name(base_offset));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        File::open(dir)?.sync_all()?; // make the new directory entry durable
        Ok(Self {
            file,
            path,
            next_offset: base_offset,
            pending: Vec::new(),
            synced_len: 0,
        })
    }

    /// Buffers a record and returns its offset. Not durable until `sync`.
    pub fn append(&mut self, payload: &[u8]) -> u64 {
        let offset = self.next_offset;
        Record::new(offset, payload).encode_into(&mut self.pending);
        self.next_offset += 1;
        offset
    }

    /// Writes buffered records and fsyncs. Returns the next offset: every
    /// record below it is durable.
    pub fn sync(&mut self) -> io::Result<u64> {
        if !self.pending.is_empty() {
            self.file.write_all(&self.pending)?;
            self.file.sync_data()?;
            self.synced_len += self.pending.len() as u64;
            self.pending.clear();
        }
        Ok(self.next_offset)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Bytes durably on disk, used to decide when to roll a new segment.
    pub fn synced_len(&self) -> u64 {
        self.synced_len
    }

    /// Syncs, then hands over the file and the next offset so a
    /// concurrent writer (group commit) can take over the segment.
    pub fn into_parts(mut self) -> io::Result<(File, u64)> {
        let next = self.sync()?;
        Ok((self.file, next))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("wal-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn names_sort_in_offset_order() {
        assert!(segment_file_name(9) < segment_file_name(10));
        assert_eq!(segment_file_name(7), "00000000000000000007.wal");
    }

    #[test]
    fn appends_are_written_only_on_sync() {
        let dir = temp_dir("sync");
        let mut seg = SegmentWriter::create(&dir, 100).unwrap();
        assert_eq!(seg.append(b"a"), 100);
        assert_eq!(seg.append(b"bb"), 101);
        assert_eq!(std::fs::read(seg.path()).unwrap().len(), 0);

        assert_eq!(seg.sync().unwrap(), 102);
        let bytes = std::fs::read(seg.path()).unwrap();
        assert_eq!(bytes.len() as u64, seg.synced_len());
        let (first, used) = Record::decode(&bytes).unwrap().unwrap();
        let (second, _) = Record::decode(&bytes[used..]).unwrap().unwrap();
        assert_eq!(
            [first, second],
            [Record::new(100, b"a"), Record::new(101, b"bb")]
        );
    }

    #[test]
    fn empty_sync_writes_nothing() {
        let dir = temp_dir("empty");
        let mut seg = SegmentWriter::create(&dir, 0).unwrap();
        assert_eq!(seg.sync().unwrap(), 0);
        assert_eq!(seg.synced_len(), 0);
    }

    #[test]
    fn refuses_to_overwrite_a_segment() {
        let dir = temp_dir("exists");
        SegmentWriter::create(&dir, 5).unwrap();
        let err = SegmentWriter::create(&dir, 5).err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    }
}
