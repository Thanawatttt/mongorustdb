//! Wire protocol errors.

use std::fmt;

#[derive(Debug)]
pub enum WireError {
    UnexpectedEof,
    InvalidLength { declared: i32, available: usize },
    TooLarge { size: usize, max: usize },
    InvalidOpcode(i32),
    UnsupportedOpcode(i32),
    Malformed(&'static str),
    Bson(bson::Error),
    Io(std::io::Error),
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WireError::UnexpectedEof => write!(f, "unexpected end of wire message"),
            WireError::InvalidLength { declared, available } => write!(
                f,
                "wire message declared {declared} bytes but only {available} are available"
            ),
            WireError::TooLarge { size, max } => {
                write!(f, "wire message of {size} bytes exceeds the {max} byte limit")
            }
            WireError::InvalidOpcode(op) => write!(f, "invalid wire opcode {op}"),
            WireError::UnsupportedOpcode(op) => write!(f, "unsupported wire opcode {op}"),
            WireError::Malformed(msg) => write!(f, "malformed wire message: {msg}"),
            WireError::Bson(err) => write!(f, "BSON error in wire message: {err}"),
            WireError::Io(err) => write!(f, "wire I/O error: {err}"),
        }
    }
}

impl std::error::Error for WireError {}

impl From<bson::Error> for WireError {
    fn from(value: bson::Error) -> Self {
        WireError::Bson(value)
    }
}

impl From<std::io::Error> for WireError {
    fn from(value: std::io::Error) -> Self {
        WireError::Io(value)
    }
}

pub type Result<T> = std::result::Result<T, WireError>;
