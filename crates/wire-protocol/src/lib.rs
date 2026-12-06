//! MongoDB wire protocol framing and message types.
//!
//! Supports the modern `OP_MSG` protocol (including document sequences), the
//! legacy `OP_QUERY` handshake used by older drivers, and `OP_REPLY` responses.
//! Compression is intentionally not negotiated by the server; incoming
//! `OP_COMPRESSED` messages are rejected with a clear error rather than silently
//! misinterpreted.

pub mod codec;
pub mod error;
pub mod message;

pub use codec::{
    encode_message, frame_length, parse_frame, parse_header, write_message, HEADER_SIZE,
    MAX_MESSAGE_SIZE,
};
pub use error::{Result, WireError};
pub use message::{
    Message, MessageHeader, Msg, OpCode, Query, Reply, Section, OP_MSG_CHECKSUM_PRESENT,
    OP_MSG_EXHAUST_ALLOWED, OP_MSG_MORE_TO_COME,
};
