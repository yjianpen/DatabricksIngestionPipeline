//! Group commit: many threads append concurrently and share fsyncs.
//!
//! The first waiting thread becomes the leader: it takes every record
//! buffered so far, writes and fsyncs them outside the lock, then wakes
//! everyone it made durable. Records appended meanwhile ride the next
//! fsync. Under load, one fsync covers many records.

use std::fs::File;
use std::io::{self, Write};
use std::sync::{Condvar, Mutex};

use crate::segment::SegmentWriter;
use crate::Record;

#[derive(Default)]
struct State {
    pending: Vec<u8>,
    next_offset: u64,
    durable_offset: u64, // every offset below this is on disk
    syncing: bool,
    failed: bool,
    sync_count: u64,
}

pub struct GroupCommit {
    file: File,
    state: Mutex<State>,
    synced: Condvar,
}

impl GroupCommit {
    pub fn new(segment: SegmentWriter) -> io::Result<Self> {
        let (file, next_offset) = segment.into_parts()?;
        let durable_offset = next_offset;
        let state = State {
            next_offset,
            durable_offset,
            ..State::default()
        };
        Ok(Self {
            file,
            state: Mutex::new(state),
            synced: Condvar::new(),
        })
    }

    /// Appends a record and returns its offset once it is durable.
    pub fn append_durable(&self, payload: &[u8]) -> io::Result<u64> {
        let mut st = self.state.lock().unwrap();
        let offset = st.next_offset;
        Record::new(offset, payload).encode_into(&mut st.pending);
        st.next_offset += 1;
        loop {
            if st.failed {
                return Err(io::Error::other("an earlier WAL fsync failed"));
            }
            if st.durable_offset > offset {
                return Ok(offset);
            }
            if st.syncing {
                st = self.synced.wait(st).unwrap();
                continue;
            }
            // Become the leader for everything buffered so far.
            st.syncing = true;
            let batch = std::mem::take(&mut st.pending);
            let target = st.next_offset;
            drop(st);
            let result = (&self.file)
                .write_all(&batch)
                .and_then(|_| self.file.sync_data());
            st = self.state.lock().unwrap();
            st.syncing = false;
            st.sync_count += 1;
            match result {
                Ok(()) => st.durable_offset = target,
                Err(_) => st.failed = true, // never ack after a failed fsync
            }
            self.synced.notify_all();
        }
    }

    /// Number of fsyncs so far; under concurrency this is below the
    /// number of appends.
    pub fn sync_count(&self) -> u64 {
        self.state.lock().unwrap().sync_count
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recovery::recover;
    use std::sync::Arc;

    fn group(name: &str) -> (std::path::PathBuf, GroupCommit) {
        let dir = std::env::temp_dir().join(format!("wal-gc-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let seg = SegmentWriter::create(&dir, 0).unwrap();
        (dir.clone(), GroupCommit::new(seg).unwrap())
    }

    #[test]
    fn sequential_appends_get_increasing_offsets() {
        let (dir, gc) = group("seq");
        assert_eq!(gc.append_durable(b"a").unwrap(), 0);
        assert_eq!(gc.append_durable(b"b").unwrap(), 1);
        assert_eq!(gc.sync_count(), 2);
        assert_eq!(recover(&dir).unwrap().next_offset, 2);
    }

    #[test]
    fn concurrent_appends_are_all_durable_and_unique() {
        let (dir, gc) = group("concurrent");
        let gc = Arc::new(gc);
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let gc = Arc::clone(&gc);
                std::thread::spawn(move || {
                    (0..50)
                        .map(|i| gc.append_durable(format!("{t}-{i}").as_bytes()).unwrap())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut offsets: Vec<u64> = threads
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        offsets.sort();
        assert_eq!(offsets, (0..400).collect::<Vec<_>>());
        assert!(gc.sync_count() <= 400);
        assert_eq!(recover(&dir).unwrap().records.len(), 400);
    }
}
