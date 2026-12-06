//! Wire message structures.

use bson::Document;

pub const OP_MSG_CHECKSUM_PRESENT: u32 = 1 << 0;
pub const OP_MSG_MORE_TO_COME: u32 = 1 << 1;
pub const OP_MSG_EXHAUST_ALLOWED: u32 = 1 << 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpCode {
    Reply,
    Query,
    Compressed,
    Msg,
    Other(i32),
}

impl OpCode {
    pub fn from_i32(v: i32) -> Self {
        match v {
            1 => OpCode::Reply,
            2004 => OpCode::Query,
            2012 => OpCode::Compressed,
            2013 => OpCode::Msg,
            other => OpCode::Other(other),
        }
    }

    pub fn to_i32(self) -> i32 {
        match self {
            OpCode::Reply => 1,
            OpCode::Query => 2004,
            OpCode::Compressed => 2012,
            OpCode::Msg => 2013,
            OpCode::Other(v) => v,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MessageHeader {
    pub message_length: i32,
    pub request_id: i32,
    pub response_to: i32,
    pub op_code: i32,
}

impl MessageHeader {
    pub fn new(message_length: i32, request_id: i32, response_to: i32, op_code: i32) -> Self {
        MessageHeader {
            message_length,
            request_id,
            response_to,
            op_code,
        }
    }

    pub fn opcode(&self) -> OpCode {
        OpCode::from_i32(self.op_code)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Section {
    Body(Document),
    DocumentSequence {
        identifier: String,
        documents: Vec<Document>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Msg {
    pub flags: u32,
    pub sections: Vec<Section>,
    pub checksum: Option<u32>,
}

impl Msg {
    pub fn new(body: Document) -> Self {
        Msg {
            flags: 0,
            sections: vec![Section::Body(body)],
            checksum: None,
        }
    }

    pub fn with_sequence(body: Document, identifier: impl Into<String>, documents: Vec<Document>) -> Self {
        Msg {
            flags: 0,
            sections: vec![
                Section::Body(body),
                Section::DocumentSequence {
                    identifier: identifier.into(),
                    documents,
                },
            ],
            checksum: None,
        }
    }

    pub fn body(&self) -> Option<&Document> {
        self.sections.iter().find_map(|s| match s {
            Section::Body(d) => Some(d),
            _ => None,
        })
    }

    pub fn body_mut(&mut self) -> Option<&mut Document> {
        self.sections.iter_mut().find_map(|s| match s {
            Section::Body(d) => Some(d),
            _ => None,
        })
    }

    pub fn sequence(&self, identifier: &str) -> Option<&[Document]> {
        self.sections.iter().find_map(|s| match s {
            Section::DocumentSequence {
                identifier: id,
                documents,
            } if id == identifier => Some(documents.as_slice()),
            _ => None,
        })
    }

    pub fn more_to_come(&self) -> bool {
        self.flags & OP_MSG_MORE_TO_COME != 0
    }

    pub fn exhaust_allowed(&self) -> bool {
        self.flags & OP_MSG_EXHAUST_ALLOWED != 0
    }

    /// The command name, i.e. the first field of the body (excluding `$db`).
    pub fn command_name(&self) -> Option<&str> {
        self.body()
            .and_then(|body| body.iter().next().map(|(k, _)| k))
    }

    /// The database targeted by this command (`$db`).
    pub fn db(&self) -> Option<&str> {
        self.body()
            .and_then(|body| body.get("$db"))
            .and_then(|v| v.as_str())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    pub flags: u32,
    pub namespace: String,
    pub number_to_skip: i32,
    pub number_to_return: i32,
    pub query: Document,
    pub return_fields: Option<Document>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Reply {
    pub response_flags: i32,
    pub cursor_id: i64,
    pub starting_from: i32,
    pub documents: Vec<Document>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Message {
    Msg(Msg),
    Query(Query),
    Reply(Reply),
}

impl Message {
    pub fn opcode(&self) -> OpCode {
        match self {
            Message::Msg(_) => OpCode::Msg,
            Message::Query(_) => OpCode::Query,
            Message::Reply(_) => OpCode::Reply,
        }
    }

    pub fn as_msg(&self) -> Option<&Msg> {
        match self {
            Message::Msg(m) => Some(m),
            _ => None,
        }
    }

    pub fn as_query(&self) -> Option<&Query> {
        match self {
            Message::Query(q) => Some(q),
            _ => None,
        }
    }
}
