//! BSON encoding/decoding errors.

use std::fmt;

/// Errors produced while decoding or encoding BSON.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The input ended before a complete value could be read.
    UnexpectedEof,
    /// A document declared a length that does not match its contents.
    InvalidLength { expected: i64, actual: i64 },
    /// An unknown BSON element type byte was encountered.
    InvalidType(u8),
    /// A string was not valid UTF-8.
    InvalidUtf8,
    /// A string did not have the required trailing NUL byte.
    MissingNullTerminator,
    /// A boolean value was neither 0 nor 1.
    InvalidBoolean(u8),
    /// A document exceeded the configured maximum size.
    DocumentTooLarge { size: usize, max: usize },
    /// Nesting exceeded the recursion limit.
    DepthLimitExceeded { max: usize },
    /// A field name contained an embedded NUL.
    InvalidKey,
    /// A binary value had an inconsistent old-style length prefix.
    InvalidBinary,
    /// Bytes remained after a complete document was decoded.
    TrailingBytes { count: usize },
    /// A document was structurally malformed.
    Malformed(&'static str),
    /// An element appeared outside its parent document.
    InvalidElement,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::UnexpectedEof => write!(f, "unexpected end of BSON input"),
            Error::InvalidLength { expected, actual } => {
                write!(f, "invalid BSON length: expected {expected}, got {actual}")
            }
            Error::InvalidType(t) => write!(f, "invalid BSON element type 0x{t:02x}"),
            Error::InvalidUtf8 => write!(f, "BSON string is not valid UTF-8"),
            Error::MissingNullTerminator => write!(f, "BSON string is missing its NUL terminator"),
            Error::InvalidBoolean(b) => write!(f, "invalid BSON boolean byte {b}"),
            Error::DocumentTooLarge { size, max } => {
                write!(f, "BSON document too large: {size} bytes (max {max})")
            }
            Error::DepthLimitExceeded { max } => {
                write!(f, "BSON nesting depth exceeded the limit of {max}")
            }
            Error::InvalidKey => write!(f, "BSON field name contains an embedded NUL byte"),
            Error::InvalidBinary => write!(f, "invalid old-style BSON binary value"),
            Error::TrailingBytes { count } => {
                write!(f, "{count} trailing bytes after BSON document")
            }
            Error::Malformed(msg) => write!(f, "malformed BSON: {msg}"),
            Error::InvalidElement => write!(f, "BSON element outside of document bounds"),
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;
