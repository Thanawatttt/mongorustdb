//! Wire framing: parsing complete frames and encoding outgoing messages.

use crate::error::{Result, WireError};
use crate::message::{
    Message, MessageHeader, Msg, OpCode, Query, Reply, Section, OP_MSG_CHECKSUM_PRESENT,
};
use bson::Document;
use std::io::{Read, Write};

pub const HEADER_SIZE: usize = 16;
pub const MAX_MESSAGE_SIZE: usize = 48_000_000;

pub fn parse_header(bytes: &[u8]) -> Result<MessageHeader> {
    if bytes.len() < HEADER_SIZE {
        return Err(WireError::UnexpectedEof);
    }
    let read_i32 = |o: usize| {
        i32::from_le_bytes([
            bytes[o],
            bytes[o + 1],
            bytes[o + 2],
            bytes[o + 3],
        ])
    };
    Ok(MessageHeader {
        message_length: read_i32(0),
        request_id: read_i32(4),
        response_to: read_i32(8),
        op_code: read_i32(12),
    })
}

/// Validate a header's declared length and return it as a `usize`.
pub fn frame_length(header: &MessageHeader) -> Result<usize> {
    if header.message_length < HEADER_SIZE as i32 {
        return Err(WireError::InvalidLength {
            declared: header.message_length,
            available: HEADER_SIZE,
        });
    }
    let len = header.message_length as usize;
    if len > MAX_MESSAGE_SIZE {
        return Err(WireError::TooLarge {
            size: len,
            max: MAX_MESSAGE_SIZE,
        });
    }
    Ok(len)
}

/// Parse one complete wire frame. `bytes` may contain additional data after the
/// declared frame; only the declared frame is consumed.
pub fn parse_frame(bytes: &[u8]) -> Result<Message> {
    let header = parse_header(bytes)?;
    let len = frame_length(&header)?;
    if bytes.len() < len {
        return Err(WireError::InvalidLength {
            declared: header.message_length,
            available: bytes.len(),
        });
    }
    let payload = &bytes[HEADER_SIZE..len];
    match header.opcode() {
        OpCode::Msg => parse_msg(payload, &bytes[..len]),
        OpCode::Query => parse_query(payload),
        OpCode::Reply => parse_reply(payload),
        OpCode::Compressed => Err(WireError::UnsupportedOpcode(2012)),
        OpCode::Other(op) => Err(WireError::UnsupportedOpcode(op)),
    }
}

/// Read a single message from a blocking reader. Returns `None` on clean EOF at
/// a message boundary.
pub fn read_message<R: Read>(reader: &mut R) -> Result<Option<Message>> {
    let mut header = [0u8; HEADER_SIZE];
    let mut read = 0usize;
    while read < HEADER_SIZE {
        match reader.read(&mut header[read..])? {
            0 if read == 0 => return Ok(None),
            0 => return Err(WireError::UnexpectedEof),
            n => read += n,
        }
    }
    let header = parse_header(&header)?;
    let len = frame_length(&header)?;
    let mut frame = vec![0u8; len];
    frame[..HEADER_SIZE].copy_from_slice(&header_bytes(&header));
    reader.read_exact(&mut frame[HEADER_SIZE..])?;
    parse_frame(&frame).map(Some)
}

fn header_bytes(header: &MessageHeader) -> [u8; HEADER_SIZE] {
    let mut out = [0u8; HEADER_SIZE];
    out[0..4].copy_from_slice(&header.message_length.to_le_bytes());
    out[4..8].copy_from_slice(&header.request_id.to_le_bytes());
    out[8..12].copy_from_slice(&header.response_to.to_le_bytes());
    out[12..16].copy_from_slice(&header.op_code.to_le_bytes());
    out
}

struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Cursor { data, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.pos.checked_add(n).map_or(true, |end| end > self.data.len()) {
            return Err(WireError::UnexpectedEof);
        }
        let out = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn cstring(&mut self) -> Result<String> {
        let start = self.pos;
        while self.pos < self.data.len() {
            if self.data[self.pos] == 0 {
                let s = std::str::from_utf8(&self.data[start..self.pos])
                    .map_err(|_| WireError::Malformed("invalid UTF-8 cstring"))?
                    .to_string();
                self.pos += 1;
                return Ok(s);
            }
            self.pos += 1;
        }
        Err(WireError::UnexpectedEof)
    }

    fn document(&mut self) -> Result<Document> {
        if self.pos >= self.data.len() {
            return Err(WireError::UnexpectedEof);
        }
        let (doc, used) = bson::decode_document(&self.data[self.pos..])?;
        self.pos += used;
        Ok(doc)
    }
}

fn parse_msg(payload: &[u8], full_frame: &[u8]) -> Result<Message> {
    let mut cur = Cursor::new(payload);
    let flags = cur.u32()?;
    let mut end = payload.len();
    let mut checksum = None;
    if flags & OP_MSG_CHECKSUM_PRESENT != 0 {
        if end < 4 {
            return Err(WireError::Malformed("checksum flag set on short message"));
        }
        let idx = end - 4;
        let expected = u32::from_le_bytes(payload[idx..end].try_into().unwrap());
        let actual = crc32c(&full_frame[..full_frame.len() - 4]);
        if expected != actual {
            return Err(WireError::Malformed("OP_MSG checksum mismatch"));
        }
        checksum = Some(expected);
        end -= 4;
    }
    let mut sections = Vec::new();
    let mut body_count = 0usize;
    while cur.pos < end {
        match cur.u8()? {
            0 => {
                if body_count > 0 {
                    return Err(WireError::Malformed("multiple OP_MSG body sections"));
                }
                if cur.pos >= end {
                    return Err(WireError::UnexpectedEof);
                }
                let (doc, used) = bson::decode_document(&payload[cur.pos..end])?;
                if used == 0 {
                    return Err(WireError::Malformed("empty OP_MSG body"));
                }
                cur.pos += used;
                sections.push(Section::Body(doc));
                body_count += 1;
            }
            1 => {
                let size = cur.i32()?;
                if size < 5 {
                    return Err(WireError::Malformed("invalid document sequence size"));
                }
                let section_start = cur.pos - 4;
                let section_end = section_start
                    .checked_add(size as usize)
                    .ok_or(WireError::Malformed("document sequence size overflow"))?;
                if section_end > end {
                    return Err(WireError::Malformed("document sequence exceeds message"));
                }
                let identifier = cur.cstring()?;
                let mut docs = Vec::new();
                while cur.pos < section_end {
                    let (doc, used) = bson::decode_document(&payload[cur.pos..section_end])?;
                    if used == 0 {
                        return Err(WireError::Malformed("empty document in sequence"));
                    }
                    cur.pos += used;
                    docs.push(doc);
                }
                if cur.pos != section_end {
                    return Err(WireError::Malformed("document sequence size mismatch"));
                }
                sections.push(Section::DocumentSequence {
                    identifier,
                    documents: docs,
                });
            }
            kind => {
                return Err(WireError::Malformed(match kind {
                    2 => "unsupported OP_MSG section kind 2",
                    _ => "unknown OP_MSG section kind",
                }))
            }
        }
    }
    if cur.pos != end {
        return Err(WireError::Malformed("OP_MSG sections overran message"));
    }
    if body_count != 1 {
        return Err(WireError::Malformed("OP_MSG requires exactly one body section"));
    }
    Ok(Message::Msg(Msg {
        flags,
        sections,
        checksum,
    }))
}

fn parse_query(payload: &[u8]) -> Result<Message> {
    let mut cur = Cursor::new(payload);
    let flags = cur.u32()?;
    let namespace = cur.cstring()?;
    let number_to_skip = cur.i32()?;
    let number_to_return = cur.i32()?;
    let query = cur.document()?;
    let return_fields = if cur.remaining() > 0 {
        Some(cur.document()?)
    } else {
        None
    };
    if cur.remaining() != 0 {
        return Err(WireError::Malformed("trailing bytes in OP_QUERY"));
    }
    Ok(Message::Query(Query {
        flags,
        namespace,
        number_to_skip,
        number_to_return,
        query,
        return_fields,
    }))
}

fn parse_reply(payload: &[u8]) -> Result<Message> {
    let mut cur = Cursor::new(payload);
    let response_flags = cur.i32()?;
    let cursor_id = cur.i64()?;
    let starting_from = cur.i32()?;
    let number_returned = cur.i32()?;
    if number_returned < 0 {
        return Err(WireError::Malformed("negative OP_REPLY document count"));
    }
    let mut documents = Vec::with_capacity(number_returned as usize);
    for _ in 0..number_returned {
        documents.push(cur.document()?);
    }
    if cur.remaining() != 0 {
        return Err(WireError::Malformed("trailing bytes in OP_REPLY"));
    }
    Ok(Message::Reply(Reply {
        response_flags,
        cursor_id,
        starting_from,
        documents,
    }))
}

/// Encode a message with explicit request/response ids.
pub fn encode_message(msg: &Message, request_id: i32, response_to: i32) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(&[0u8; HEADER_SIZE]);
    match msg {
        Message::Msg(m) => encode_msg(m, &mut out)?,
        Message::Query(q) => encode_query(q, &mut out)?,
        Message::Reply(r) => encode_reply(r, &mut out)?,
    }
    let len = out.len();
    if len > MAX_MESSAGE_SIZE {
        return Err(WireError::TooLarge {
            size: len,
            max: MAX_MESSAGE_SIZE,
        });
    }
    out[0..4].copy_from_slice(&(len as i32).to_le_bytes());
    out[4..8].copy_from_slice(&request_id.to_le_bytes());
    out[8..12].copy_from_slice(&response_to.to_le_bytes());
    out[12..16].copy_from_slice(&msg.opcode().to_i32().to_le_bytes());
    if let Message::Msg(m) = msg {
        if m.checksum.is_some() {
            let idx = out.len() - 4;
            let checksum = crc32c(&out[..idx]);
            out[idx..].copy_from_slice(&checksum.to_le_bytes());
        }
    }
    Ok(out)
}

pub fn write_message<W: Write>(
    writer: &mut W,
    msg: &Message,
    request_id: i32,
    response_to: i32,
) -> Result<()> {
    let bytes = encode_message(msg, request_id, response_to)?;
    writer.write_all(&bytes)?;
    Ok(())
}

fn encode_msg(msg: &Msg, out: &mut Vec<u8>) -> Result<()> {
    let mut flags = msg.flags & !OP_MSG_CHECKSUM_PRESENT;
    if msg.checksum.is_some() {
        flags |= OP_MSG_CHECKSUM_PRESENT;
    }
    out.extend_from_slice(&flags.to_le_bytes());
    for section in &msg.sections {
        match section {
            Section::Body(doc) => {
                out.push(0);
                bson::encode_document(doc, out)?;
            }
            Section::DocumentSequence {
                identifier,
                documents,
            } => {
                out.push(1);
                let start = out.len();
                out.extend_from_slice(&[0u8; 4]);
                write_cstring(identifier, out)?;
                for doc in documents {
                    bson::encode_document(doc, out)?;
                }
                let size = out.len() - start;
                if size > i32::MAX as usize {
                    return Err(WireError::Malformed("document sequence too large"));
                }
                out[start..start + 4].copy_from_slice(&(size as i32).to_le_bytes());
            }
        }
    }
    if msg.checksum.is_some() {
        // Placeholder; `encode_message` fills this in once the header is final.
        out.extend_from_slice(&[0u8; 4]);
    }
    Ok(())
}

fn encode_query(q: &Query, out: &mut Vec<u8>) -> Result<()> {
    out.extend_from_slice(&q.flags.to_le_bytes());
    write_cstring(&q.namespace, out)?;
    out.extend_from_slice(&q.number_to_skip.to_le_bytes());
    out.extend_from_slice(&q.number_to_return.to_le_bytes());
    bson::encode_document(&q.query, out)?;
    if let Some(projection) = &q.return_fields {
        bson::encode_document(projection, out)?;
    }
    Ok(())
}

fn encode_reply(r: &Reply, out: &mut Vec<u8>) -> Result<()> {
    out.extend_from_slice(&r.response_flags.to_le_bytes());
    out.extend_from_slice(&r.cursor_id.to_le_bytes());
    out.extend_from_slice(&r.starting_from.to_le_bytes());
    let count = r.documents.len();
    if count > i32::MAX as usize {
        return Err(WireError::Malformed("too many documents in OP_REPLY"));
    }
    out.extend_from_slice(&(count as i32).to_le_bytes());
    for doc in &r.documents {
        bson::encode_document(doc, out)?;
    }
    Ok(())
}

fn write_cstring(s: &str, out: &mut Vec<u8>) -> Result<()> {
    if s.as_bytes().contains(&0) {
        return Err(WireError::Malformed("embedded NUL in cstring"));
    }
    out.extend_from_slice(s.as_bytes());
    out.push(0);
    Ok(())
}

/// CRC-32C (Castagnoli), used for optional OP_MSG checksums.
fn crc32c(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in data {
        crc ^= byte as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0x82f63b78 & mask);
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::bson;
    use bson::doc;

    fn body() -> Document {
        let mut d = doc! {
            "find" => "widgets",
            "$db" => "shop",
            "filter" => doc! { "n" => bson!({ "$gt" => 3i32 }) },
        };
        d.insert("lsid", doc! { "id" => bson::Binary::uuid(vec![1u8; 16]) });
        d
    }

    #[test]
    fn msg_roundtrip() {
        let msg = Message::Msg(Msg::new(body()));
        let bytes = encode_message(&msg, 7, 0).unwrap();
        let parsed = parse_frame(&bytes).unwrap();
        assert_eq!(parsed, msg);
    }

    #[test]
    fn msg_document_sequence_roundtrip() {
        let msg = Message::Msg(Msg::with_sequence(
            doc! { "insert" => "users", "$db" => "test" },
            "documents",
            vec![doc! { "a" => 1i32 }, doc! { "a" => 2i32 }],
        ));
        let bytes = encode_message(&msg, 1, 0).unwrap();
        let parsed = parse_frame(&bytes).unwrap();
        let m = parsed.as_msg().unwrap();
        assert_eq!(m.sequence("documents").unwrap().len(), 2);
        assert_eq!(parsed, msg);
    }

    #[test]
    fn query_and_reply_roundtrip() {
        let query = Message::Query(Query {
            flags: 0,
            namespace: "admin.$cmd".into(),
            number_to_skip: 0,
            number_to_return: -1,
            query: doc! { "hello" => 1i32 },
            return_fields: None,
        });
        let bytes = encode_message(&query, 12, 0).unwrap();
        assert_eq!(parse_frame(&bytes).unwrap(), query);

        let reply = Message::Reply(Reply {
            response_flags: 8,
            cursor_id: 99,
            starting_from: 0,
            documents: vec![doc! { "ok" => 1.0f64 }],
        });
        let bytes = encode_message(&reply, 12, 11).unwrap();
        let header = parse_header(&bytes).unwrap();
        assert_eq!(header.response_to, 11);
        assert_eq!(header.request_id, 12);
        assert_eq!(header.opcode(), OpCode::Reply);
        assert_eq!(parse_frame(&bytes).unwrap(), reply);
    }

    #[test]
    fn rejects_truncated_and_oversized_frames() {
        let msg = Message::Msg(Msg::new(body()));
        let bytes = encode_message(&msg, 1, 0).unwrap();
        assert!(parse_frame(&bytes[..bytes.len() - 1]).is_err());
        let mut huge = bytes.clone();
        huge[0..4].copy_from_slice(&(MAX_MESSAGE_SIZE as i32 + 1).to_le_bytes());
        assert!(matches!(parse_frame(&huge), Err(WireError::TooLarge { .. })));
    }

    #[test]
    fn rejects_compressed_and_unknown_opcodes() {
        let mut bytes = vec![0u8; 16];
        bytes[0..4].copy_from_slice(&16i32.to_le_bytes());
        bytes[12..16].copy_from_slice(&2012i32.to_le_bytes());
        assert!(matches!(
            parse_frame(&bytes),
            Err(WireError::UnsupportedOpcode(2012))
        ));
        bytes[12..16].copy_from_slice(&2001i32.to_le_bytes());
        assert!(matches!(
            parse_frame(&bytes),
            Err(WireError::UnsupportedOpcode(2001))
        ));
    }

    #[test]
    fn blocking_reader_roundtrip() {
        let msg = Message::Msg(Msg::new(body()));
        let bytes = encode_message(&msg, 3, 0).unwrap();
        let mut cursor = std::io::Cursor::new(bytes);
        let got = read_message(&mut cursor).unwrap().unwrap();
        assert_eq!(got, msg);
        assert!(read_message(&mut cursor).unwrap().is_none());
    }

    #[test]
    fn checksum_roundtrip() {
        let mut m = Msg::new(body());
        m.checksum = Some(0);
        let msg = Message::Msg(m);
        let bytes = encode_message(&msg, 9, 0).unwrap();
        assert_eq!(&bytes[bytes.len() - 4..], &crc32c(&bytes[..bytes.len() - 4]).to_le_bytes());
        let parsed = parse_frame(&bytes).unwrap();
        assert!(matches!(parsed, Message::Msg(m) if m.checksum.is_some()));
    }
}
