//! Write-ahead log record framing.
//!
//! On disk a record is a 16-byte header, then its payload. The header holds
//! the payload length (u32), a CRC32 over offset + payload (u32) and the
//! record's log offset (u64), all little-endian.
//!
//! A record cut off at the end of the buffer (a torn write after a crash)
//! decodes as `Ok(None)`, so recovery can truncate the tail. A complete
//! record whose checksum does not match is `Err(Corrupt)`.

pub mod group;
pub mod recovery;
pub mod segment;

pub const HEADER_LEN: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub offset: u64,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    /// The checksum did not match: the bytes were damaged on disk.
    Corrupt { offset: u64 },
}

fn checksum(offset: u64, payload: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(&offset.to_le_bytes());
    h.update(payload);
    h.finalize()
}

impl Record {
    pub fn new(offset: u64, payload: impl Into<Vec<u8>>) -> Self {
        Self {
            offset,
            payload: payload.into(),
        }
    }

    /// Bytes this record takes on disk.
    pub fn encoded_len(&self) -> usize {
        HEADER_LEN + self.payload.len()
    }

    /// Appends the framed record to `buf`.
    pub fn encode_into(&self, buf: &mut Vec<u8>) {
        let len = u32::try_from(self.payload.len()).expect("payload over 4 GiB");
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(&checksum(self.offset, &self.payload).to_le_bytes());
        buf.extend_from_slice(&self.offset.to_le_bytes());
        buf.extend_from_slice(&self.payload);
    }

    /// Decodes one record from the start of `buf`.
    ///
    /// Returns the record and the number of bytes it used, or `Ok(None)`
    /// when `buf` holds only part of a record.
    pub fn decode(buf: &[u8]) -> Result<Option<(Record, usize)>, DecodeError> {
        if buf.len() < HEADER_LEN {
            return Ok(None);
        }
        let len = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        let offset = u64::from_le_bytes(buf[8..16].try_into().unwrap());
        let Some(payload) = buf.get(HEADER_LEN..HEADER_LEN + len) else {
            return Ok(None);
        };
        if checksum(offset, payload) != crc {
            return Err(DecodeError::Corrupt { offset });
        }
        Ok(Some((Record::new(offset, payload), HEADER_LEN + len)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode(records: &[Record]) -> Vec<u8> {
        let mut buf = Vec::new();
        records.iter().for_each(|r| r.encode_into(&mut buf));
        buf
    }

    fn encode_one(rec: &Record) -> Vec<u8> {
        encode(std::slice::from_ref(rec))
    }

    #[test]
    fn round_trips_records() {
        for payload in [&b"hello"[..], b""] {
            let rec = Record::new(42, payload);
            let buf = encode_one(&rec);
            assert_eq!(buf.len(), rec.encoded_len());
            assert_eq!(Record::decode(&buf), Ok(Some((rec, buf.len()))));
        }
    }

    #[test]
    fn decodes_records_back_to_back() {
        let recs = [Record::new(1, b"a"), Record::new(2, b"bb")];
        let buf = encode(&recs);
        let (first, used) = Record::decode(&buf).unwrap().unwrap();
        let (second, _) = Record::decode(&buf[used..]).unwrap().unwrap();
        assert_eq!([first, second], recs);
    }

    #[test]
    fn torn_tail_is_incomplete_not_corrupt() {
        let buf = encode_one(&Record::new(7, b"payload"));
        for cut in 0..buf.len() {
            assert_eq!(Record::decode(&buf[..cut]), Ok(None), "cut at {cut}");
        }
    }

    #[test]
    fn damaged_payload_or_offset_is_detected() {
        let mut buf = encode_one(&Record::new(9, b"payload"));
        *buf.last_mut().unwrap() ^= 1;
        let corrupt = |offset| Err(DecodeError::Corrupt { offset });
        assert_eq!(Record::decode(&buf), corrupt(9));

        let mut buf = encode_one(&Record::new(9, b"payload"));
        buf[8] = 10;
        assert_eq!(Record::decode(&buf), corrupt(10));
    }
}
