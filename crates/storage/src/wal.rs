//! Global write-ahead log with CRC-protected records and group commit.
//!
//! WAL record layout:
//! ```text
//! u32 total_len
//! u32 crc32(payload)
//! payload:
//!   u64 lsn
//!   u32 op_count
//!   repeated:
//!     u8  kind (1 put, 2 delete)
//!     u64 collection_uid
//!     u64 doc_id
//!     u32 bson_len
//!     [u8; bson_len]  // only for put
//! ```

use crate::error::{Result, StorageError};
use crate::record::pwrite_all;
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::path::Path;
use std::sync::Mutex;

const HEADER_SIZE: usize = 8;
const MIN_PAYLOAD: usize = 12;
const MAX_WAL_RECORD: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct WalOp {
    pub kind: u8,
    pub collection_uid: u64,
    pub doc_id: u64,
    pub bson: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub struct WalRecord {
    pub lsn: u64,
    pub ops: Vec<WalOp>,
}

struct WalInner {
    file: File,
    len: u64,
    dirty: bool,
}

pub struct Wal {
    #[allow(dead_code)]
    path: std::path::PathBuf,
    inner: Mutex<WalInner>,
}

impl Wal {
    /// Open the WAL and return all intact records. A torn tail is truncated.
    pub fn open(path: &Path) -> Result<(Wal, Vec<WalRecord>)> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(path)?;
        let mut data = Vec::new();
        (&file).read_to_end(&mut data)?;
        let mut records = Vec::new();
        let mut offset = 0usize;
        let mut valid_len = 0usize;
        while offset + HEADER_SIZE <= data.len() {
            let total_len =
                u32::from_le_bytes(data[offset..offset + 4].try_into().unwrap()) as usize;
            if total_len < HEADER_SIZE + MIN_PAYLOAD || total_len > MAX_WAL_RECORD {
                break;
            }
            if offset + total_len > data.len() {
                break;
            }
            let record_bytes = &data[offset..offset + total_len];
            let crc = u32::from_le_bytes(record_bytes[4..8].try_into().unwrap());
            if crc != crc32fast::hash(&record_bytes[HEADER_SIZE..]) {
                break;
            }
            match decode_record(&record_bytes[HEADER_SIZE..]) {
                Ok(record) => {
                    records.push(record);
                    offset += total_len;
                    valid_len = offset;
                }
                Err(_) => break,
            }
        }
        if valid_len < data.len() {
            file.set_len(valid_len as u64)?;
            file.sync_all()?;
        }
        Ok((
            Wal {
                path: path.to_path_buf(),
                inner: Mutex::new(WalInner {
                    file,
                    len: valid_len as u64,
                    dirty: false,
                }),
            },
            records,
        ))
    }

    #[allow(dead_code)]
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn len(&self) -> u64 {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).len
    }

    pub fn is_dirty(&self) -> bool {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).dirty
    }

    pub fn append(&self, record: &WalRecord, sync: bool) -> Result<()> {
        let bytes = encode_record(record);
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        pwrite_all(&inner.file, &bytes, inner.len)?;
        inner.len += bytes.len() as u64;
        inner.dirty = true;
        if sync {
            inner.file.sync_data()?;
        }
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.dirty {
            inner.file.sync_data()?;
        }
        Ok(())
    }

    /// Truncate the WAL after a checkpoint. Caller must guarantee all replayed
    /// data is durable.
    pub fn truncate(&self) -> Result<()> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.file.set_len(0)?;
        inner.file.sync_data()?;
        inner.len = 0;
        inner.dirty = false;
        Ok(())
    }
}

pub fn encode_record(record: &WalRecord) -> Vec<u8> {
    let mut payload_len = 12usize;
    for op in &record.ops {
        payload_len += 1 + 8 + 8 + 4 + op.bson.as_ref().map_or(0, |b| b.len());
    }
    let total = HEADER_SIZE + payload_len;
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&(total as u32).to_le_bytes());
    out.extend_from_slice(&[0u8; 4]);
    out.extend_from_slice(&record.lsn.to_le_bytes());
    out.extend_from_slice(&(record.ops.len() as u32).to_le_bytes());
    for op in &record.ops {
        out.push(op.kind);
        out.extend_from_slice(&op.collection_uid.to_le_bytes());
        out.extend_from_slice(&op.doc_id.to_le_bytes());
        let len = op.bson.as_ref().map_or(0, |b| b.len());
        out.extend_from_slice(&(len as u32).to_le_bytes());
        if let Some(bytes) = &op.bson {
            out.extend_from_slice(bytes);
        }
    }
    let crc = crc32fast::hash(&out[HEADER_SIZE..]);
    out[4..8].copy_from_slice(&crc.to_le_bytes());
    out
}

fn decode_record(payload: &[u8]) -> Result<WalRecord> {
    if payload.len() < MIN_PAYLOAD {
        return Err(StorageError::Corruption("short WAL payload".into()));
    }
    let lsn = u64::from_le_bytes(payload[0..8].try_into().unwrap());
    let count = u32::from_le_bytes(payload[8..12].try_into().unwrap()) as usize;
    let mut pos = 12usize;
    let mut ops = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        if pos + 21 > payload.len() {
            return Err(StorageError::Corruption("truncated WAL operation".into()));
        }
        let kind = payload[pos];
        let collection_uid = u64::from_le_bytes(payload[pos + 1..pos + 9].try_into().unwrap());
        let doc_id = u64::from_le_bytes(payload[pos + 9..pos + 17].try_into().unwrap());
        let bson_len =
            u32::from_le_bytes(payload[pos + 17..pos + 21].try_into().unwrap()) as usize;
        pos += 21;
        if pos + bson_len > payload.len() {
            return Err(StorageError::Corruption("truncated WAL document".into()));
        }
        let bson = if bson_len > 0 {
            Some(payload[pos..pos + bson_len].to_vec())
        } else {
            None
        };
        pos += bson_len;
        ops.push(WalOp {
            kind,
            collection_uid,
            doc_id,
            bson,
        });
    }
    if pos != payload.len() {
        return Err(StorageError::Corruption("trailing bytes in WAL record".into()));
    }
    Ok(WalRecord { lsn, ops })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::{KIND_DELETE, KIND_PUT};
    use crate::test_util::TestDir;

    #[test]
    fn append_reopen_and_torn_tail_recovery() {
        let dir = TestDir::new();
        let path = dir.path().join("wal.log");
        {
            let (wal, records) = Wal::open(&path).unwrap();
            assert!(records.is_empty());
            wal.append(
                &WalRecord {
                    lsn: 1,
                    ops: vec![WalOp {
                        kind: KIND_PUT,
                        collection_uid: 7,
                        doc_id: 1,
                        bson: Some(bson::doc! { "a" => 1i32 }.to_vec().unwrap()),
                    }],
                },
                true,
            )
            .unwrap();
            wal.append(
                &WalRecord {
                    lsn: 2,
                    ops: vec![WalOp {
                        kind: KIND_DELETE,
                        collection_uid: 7,
                        doc_id: 1,
                        bson: None,
                    }],
                },
                true,
            )
            .unwrap();
        }
        {
            let (wal, records) = Wal::open(&path).unwrap();
            assert_eq!(records.len(), 2);
            assert_eq!(records[0].lsn, 1);
            assert_eq!(records[1].ops[0].kind, KIND_DELETE);
            wal.truncate().unwrap();
        }
        // Append garbage to simulate a torn write.
        {
            use std::io::Write;
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[1, 2, 3, 4, 5]).unwrap();
        }
        let (_wal, records) = Wal::open(&path).unwrap();
        assert!(records.is_empty());
    }

    #[test]
    fn record_roundtrip() {
        let record = WalRecord {
            lsn: 42,
            ops: vec![
                WalOp {
                    kind: KIND_PUT,
                    collection_uid: 9,
                    doc_id: 3,
                    bson: Some(bson::doc! { "x" => "y" }.to_vec().unwrap()),
                },
                WalOp {
                    kind: KIND_DELETE,
                    collection_uid: 9,
                    doc_id: 4,
                    bson: None,
                },
            ],
        };
        let bytes = encode_record(&record);
        let decoded = decode_record(&bytes[HEADER_SIZE..]).unwrap();
        assert_eq!(decoded.lsn, 42);
        assert_eq!(decoded.ops.len(), 2);
    }
}
