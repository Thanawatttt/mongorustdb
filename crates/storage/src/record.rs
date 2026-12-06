//! On-disk record format for collection data files, plus positional I/O helpers.
//!
//! Record layout (little endian):
//! ```text
//! u32 total_len          // record length including this header
//! u32 crc32              // CRC-32 of the payload
//! payload:
//!   u64 lsn
//!   u64 doc_id
//!   u8  kind             // 1 = put, 2 = delete
//!   [u8; doc_len] bson   // only for put records
//! ```

use crate::error::{Result, StorageError};
use bson::Document;
use std::fs::File;
use std::io;

pub const RECORD_HEADER_SIZE: usize = 8;
pub const RECORD_META_SIZE: usize = 17;
pub const KIND_PUT: u8 = 1;
pub const KIND_DELETE: u8 = 2;

#[derive(Debug, Clone, Copy)]
pub struct DocLoc {
    pub offset: u64,
    #[allow(dead_code)]
    pub lsn: u64,
    pub size: u32,
}

#[derive(Debug)]
pub struct Record {
    #[allow(dead_code)]
    pub lsn: u64,
    pub doc_id: u64,
    pub kind: u8,
    pub document: Option<Document>,
}

pub fn encode_record(lsn: u64, doc_id: u64, kind: u8, bson_bytes: Option<&[u8]>) -> Vec<u8> {
    let payload_len = RECORD_META_SIZE + bson_bytes.map_or(0, |b| b.len());
    let total_len = RECORD_HEADER_SIZE + payload_len;
    let mut out = Vec::with_capacity(total_len);
    out.extend_from_slice(&(total_len as u32).to_le_bytes());
    out.extend_from_slice(&[0u8; 4]);
    out.extend_from_slice(&lsn.to_le_bytes());
    out.extend_from_slice(&doc_id.to_le_bytes());
    out.push(kind);
    if let Some(bytes) = bson_bytes {
        out.extend_from_slice(bytes);
    }
    let crc = crc32fast::hash(&out[RECORD_HEADER_SIZE..]);
    out[4..8].copy_from_slice(&crc.to_le_bytes());
    out
}

pub fn parse_record(bytes: &[u8]) -> Result<Record> {
    if bytes.len() < RECORD_HEADER_SIZE + RECORD_META_SIZE {
        return Err(StorageError::Corruption("record shorter than header".into()));
    }
    let total_len = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    if total_len != bytes.len() {
        return Err(StorageError::Corruption("record length mismatch".into()));
    }
    let crc = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    let actual = crc32fast::hash(&bytes[RECORD_HEADER_SIZE..]);
    if crc != actual {
        return Err(StorageError::Corruption("record checksum mismatch".into()));
    }
    let payload = &bytes[RECORD_HEADER_SIZE..];
    let lsn = u64::from_le_bytes(payload[0..8].try_into().unwrap());
    let doc_id = u64::from_le_bytes(payload[8..16].try_into().unwrap());
    let kind = payload[16];
    let document = match kind {
        KIND_PUT => {
            let doc = Document::from_slice(&payload[RECORD_META_SIZE..])?;
            Some(doc)
        }
        KIND_DELETE => {
            if payload.len() != RECORD_META_SIZE {
                return Err(StorageError::Corruption(
                    "delete record contains trailing data".into(),
                ));
            }
            None
        }
        other => {
            return Err(StorageError::Corruption(format!(
                "unknown record kind {other}"
            )))
        }
    };
    Ok(Record {
        lsn,
        doc_id,
        kind,
        document,
    })
}

/// Read exactly `buf.len()` bytes at `offset`.
pub fn pread_exact(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(buf, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut read = 0usize;
        while read < buf.len() {
            let n = file.seek_read(&mut buf[read..], offset + read as u64)?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "short positional read",
                ));
            }
            read += n;
        }
        Ok(())
    }
}

/// Write all bytes at `offset`.
pub fn pwrite_all(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.write_all_at(buf, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut written = 0usize;
        while written < buf.len() {
            let n = file.seek_write(&buf[written..], offset + written as u64)?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "short positional write",
                ));
            }
            written += n;
        }
        Ok(())
    }
}

pub fn read_record_at(file: &File, loc: &DocLoc) -> Result<Record> {
    let mut bytes = vec![0u8; loc.size as usize];
    pread_exact(file, &mut bytes, loc.offset)?;
    parse_record(&bytes)
}

/// Sequential scanner used at startup to rebuild the offset map.
pub struct FileScanner {
    file: File,
    len: u64,
}

impl FileScanner {
    pub fn new(file: File) -> io::Result<Self> {
        let len = file.metadata()?.len();
        Ok(FileScanner { file, len })
    }

    pub fn len(&self) -> u64 {
        self.len
    }

    /// Iterate valid records. Stops at the first torn or corrupt tail and
    /// reports the byte offset of the last valid record boundary.
    pub fn scan(&self, mut on_record: impl FnMut(u64, Record) -> Result<()>) -> Result<u64> {
        let mut offset = 0u64;
        let mut header = [0u8; RECORD_HEADER_SIZE];
        while offset + RECORD_HEADER_SIZE as u64 <= self.len {
            if pread_exact(&self.file, &mut header, offset).is_err() {
                break;
            }
            let total_len = u32::from_le_bytes(header[0..4].try_into().unwrap()) as usize;
            if total_len < RECORD_HEADER_SIZE + RECORD_META_SIZE || total_len > 20 * 1024 * 1024 {
                break;
            }
            if offset + total_len as u64 > self.len {
                break;
            }
            let mut bytes = vec![0u8; total_len];
            if pread_exact(&self.file, &mut bytes, offset).is_err() {
                break;
            }
            let record = match parse_record(&bytes) {
                Ok(record) => record,
                Err(_) => break,
            };
            let next = offset + total_len as u64;
            on_record(offset, record)?;
            offset = next;
        }
        Ok(offset)
    }
}
