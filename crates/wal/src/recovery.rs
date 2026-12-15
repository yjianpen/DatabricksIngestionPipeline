//! Crash recovery: replay every segment in offset order. A torn record at
//! the end of the newest segment is cut off; damage anywhere else is real
//! corruption and is reported, never skipped.

use std::fs::{self, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

use crate::Record;

pub struct Recovered {
    pub records: Vec<Record>,
    pub next_offset: u64, // offset the next appended record gets
}

fn segments(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let entries = fs::read_dir(dir)?.collect::<io::Result<Vec<_>>>()?;
    let mut paths: Vec<PathBuf> = entries.iter().map(|e| e.path()).collect();
    paths.retain(|p| p.extension().is_some_and(|x| x == "wal"));
    paths.sort(); // names are zero-padded base offsets
    Ok(paths)
}

fn invalid(path: &Path, why: String) -> io::Error {
    let msg = format!("{}: {why}", path.display());
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

pub fn recover(dir: &Path) -> io::Result<Recovered> {
    let paths = segments(dir)?;
    let mut records = Vec::new();
    let mut expected: Option<u64> = None;
    for (i, path) in paths.iter().enumerate() {
        let bytes = fs::read(path)?;
        let mut pos = 0;
        while pos < bytes.len() {
            match Record::decode(&bytes[pos..]) {
                Ok(Some((rec, used))) => {
                    if expected.is_some_and(|e| e != rec.offset) {
                        return Err(invalid(path, format!("offset gap at {}", rec.offset)));
                    }
                    expected = Some(rec.offset + 1);
                    records.push(rec);
                    pos += used;
                }
                // Incomplete or damaged: a torn write is only possible at the tail.
                _ if i + 1 == paths.len() => break,
                _ => return Err(invalid(path, format!("bad record at byte {pos}"))),
            }
        }
        if pos < bytes.len() {
            let file = OpenOptions::new().write(true).open(path)?;
            file.set_len(pos as u64)?;
            file.sync_all()?;
        }
    }
    let next_offset = expected.unwrap_or(0);
    Ok(Recovered {
        records,
        next_offset,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segment::SegmentWriter;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("wal-rec-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_segment(dir: &Path, base: u64, payloads: &[&[u8]]) -> PathBuf {
        let mut seg = SegmentWriter::create(dir, base).unwrap();
        payloads.iter().for_each(|p| _ = seg.append(p));
        seg.sync().unwrap();
        seg.path().to_path_buf()
    }

    fn append_bytes(path: &Path, bytes: &[u8]) {
        fs::write(path, [fs::read(path).unwrap(), bytes.to_vec()].concat()).unwrap();
    }

    #[test]
    fn replays_segments_in_order() {
        let dir = temp_dir("order");
        write_segment(&dir, 2, &[b"c"]);
        write_segment(&dir, 0, &[b"a", b"b"]);
        let got = recover(&dir).unwrap();
        let payloads: Vec<_> = got.records.iter().map(|r| r.payload.clone()).collect();
        assert_eq!(payloads, [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        assert_eq!(got.next_offset, 3);
        assert_eq!(recover(&temp_dir("empty")).unwrap().next_offset, 0);
    }

    #[test]
    fn truncates_a_torn_tail() {
        let dir = temp_dir("torn");
        let path = write_segment(&dir, 0, &[b"keep"]);
        let clean_len = fs::metadata(&path).unwrap().len();
        append_bytes(&path, &[9, 0, 0, 0, 1, 2]); // half a header
        let got = recover(&dir).unwrap();
        assert_eq!(got.next_offset, 1);
        assert_eq!(fs::metadata(&path).unwrap().len(), clean_len);
    }

    #[test]
    fn older_damage_and_offset_gaps_are_errors() {
        let dir = temp_dir("corrupt");
        let old = write_segment(&dir, 0, &[b"a"]);
        write_segment(&dir, 1, &[b"b"]);
        append_bytes(&old, &[1, 2, 3]);
        let err = recover(&dir).err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        let dir = temp_dir("gap");
        write_segment(&dir, 0, &[b"a"]);
        write_segment(&dir, 5, &[b"b"]);
        assert_eq!(recover(&dir).err().unwrap().kind(), err.kind());
    }
}
