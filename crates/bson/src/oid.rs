//! BSON ObjectId generation and parsing.

use std::fmt;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

/// A 12-byte BSON ObjectId:
/// 4 bytes big-endian timestamp, 5 bytes per-process random value, 3 byte counter.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectId([u8; 12]);

static PROCESS_UNIQUE: OnceLock<[u8; 5]> = OnceLock::new();
static COUNTER: AtomicU32 = AtomicU32::new(0);
static COUNTER_SEED: OnceLock<u32> = OnceLock::new();

fn process_unique() -> &'static [u8; 5] {
    PROCESS_UNIQUE.get_or_init(|| {
        // Derive a process-unique value from the process id, wall clock and
        // RandomState's per-process random seed. This needs no external RNG.
        use std::collections::hash_map::RandomState;
        use std::hash::{BuildHasher, Hasher};
        let mut h = RandomState::new().build_hasher();
        h.write_u32(std::process::id());
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        h.write_u64(nanos);
        let a = h.finish();
        let mut h2 = RandomState::new().build_hasher();
        h2.write_u64(a ^ nanos.rotate_left(17));
        let b = h2.finish();
        let mut out = [0u8; 5];
        out[..4].copy_from_slice(&a.to_be_bytes()[..4]);
        out[4] = (b >> 24) as u8;
        out
    })
}

fn counter_seed() -> u32 {
    *COUNTER_SEED.get_or_init(|| {
        use std::collections::hash_map::RandomState;
        use std::hash::{BuildHasher, Hasher};
        let mut h = RandomState::new().build_hasher();
        h.write_u128(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0),
        );
        h.finish() as u32
    })
}

impl ObjectId {
    pub const fn from_bytes(bytes: [u8; 12]) -> Self {
        ObjectId(bytes)
    }

    pub fn parse_hex(s: &str) -> Option<Self> {
        if s.len() != 24 {
            return None;
        }
        let mut out = [0u8; 12];
        for (i, chunk) in s.as_bytes().chunks_exact(2).enumerate() {
            let hi = (chunk[0] as char).to_digit(16)?;
            let lo = (chunk[1] as char).to_digit(16)?;
            out[i] = ((hi << 4) | lo) as u8;
        }
        Some(ObjectId(out))
    }

    /// Generate a new, roughly time-ordered ObjectId.
    pub fn new() -> Self {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() as u32)
            .unwrap_or(0);
        Self::with_timestamp(secs)
    }

    pub fn with_timestamp(secs: u32) -> Self {
        let mut bytes = [0u8; 12];
        bytes[..4].copy_from_slice(&secs.to_be_bytes());
        bytes[4..9].copy_from_slice(process_unique());
        let counter = COUNTER.fetch_add(1, Ordering::Relaxed).wrapping_add(counter_seed());
        bytes[9..12].copy_from_slice(&counter.to_be_bytes()[1..]);
        ObjectId(bytes)
    }

    pub fn from_datetime(ms: i64) -> Self {
        let secs = ms.div_euclid(1000);
        Self::with_timestamp(if secs < 0 {
            0
        } else if secs > u32::MAX as i64 {
            u32::MAX
        } else {
            secs as u32
        })
    }

    pub fn bytes(&self) -> &[u8; 12] {
        &self.0
    }

    pub fn into_bytes(self) -> [u8; 12] {
        self.0
    }

    pub fn timestamp(&self) -> u32 {
        u32::from_be_bytes([self.0[0], self.0[1], self.0[2], self.0[3]])
    }

    pub fn generation_time(&self) -> SystemTime {
        UNIX_EPOCH + std::time::Duration::from_secs(self.timestamp() as u64)
    }

    pub fn to_hex(self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(24);
        for b in self.0 {
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
        out
    }
}

impl Default for ObjectId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ObjectId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl fmt::Debug for ObjectId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ObjectId(\"{}\")", self.to_hex())
    }
}

impl std::str::FromStr for ObjectId {
    type Err = crate::Error;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        ObjectId::parse_hex(s).ok_or(crate::Error::Malformed("invalid ObjectId hex string"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_hex() {
        let oid = ObjectId::from_bytes([
            0x64, 0xb7, 0x1a, 0x2b, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
        ]);
        assert_eq!(oid.to_hex(), "64b71a2b0102030405060708");
        assert_eq!(ObjectId::parse_hex(&oid.to_hex()), Some(oid));
        assert_eq!(oid.timestamp(), 0x64b71a2b);
    }

    #[test]
    fn generated_ids_are_unique_and_increasing() {
        let a = ObjectId::new();
        let b = ObjectId::new();
        assert_ne!(a, b);
        assert_eq!(a.timestamp(), b.timestamp());
        assert!(a.bytes() < b.bytes());
    }

    #[test]
    fn invalid_hex_rejected() {
        assert!(ObjectId::parse_hex("zz").is_none());
        assert!(ObjectId::parse_hex("64b71a2b0102030405060708ff").is_none());
    }
}
