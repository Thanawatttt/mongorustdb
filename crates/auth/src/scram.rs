//! SCRAM-SHA-1 and SCRAM-SHA-256 server implementation.
//!
//! The server never sees a plaintext password after user creation; it stores
//! salted, iterated SCRAM verifiers and validates the client proof.

use crate::error::AuthError;
use crate::user::{Credential, UserStore};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use hmac::{Hmac, Mac};
use parking_lot::Mutex;
use rand::RngCore;
use sha1::Sha1;
use sha2::Sha256;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};

type HmacSha1 = Hmac<Sha1>;
type HmacSha256 = Hmac<Sha256>;

const MAX_CONVERSATIONS: usize = 4_096;

/// Supported SASL mechanisms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mechanism {
    ScramSha1,
    ScramSha256,
}

impl Mechanism {
    pub fn name(self) -> &'static str {
        match self {
            Mechanism::ScramSha1 => "SCRAM-SHA-1",
            Mechanism::ScramSha256 => "SCRAM-SHA-256",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "SCRAM-SHA-1" => Some(Mechanism::ScramSha1),
            "SCRAM-SHA-256" => Some(Mechanism::ScramSha256),
            _ => None,
        }
    }
}

/// Verifier material derived from a password.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedCredentials {
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
}

fn hash(mechanism: Mechanism, data: &[u8]) -> Vec<u8> {
    use sha2::Digest;
    match mechanism {
        Mechanism::ScramSha1 => Sha1::digest(data).to_vec(),
        Mechanism::ScramSha256 => Sha256::digest(data).to_vec(),
    }
}

fn hmac(mechanism: Mechanism, key: &[u8], data: &[u8]) -> Vec<u8> {
    match mechanism {
        Mechanism::ScramSha1 => {
            let mut mac = HmacSha1::new_from_slice(key).expect("HMAC accepts any key length");
            mac.update(data);
            mac.finalize().into_bytes().to_vec()
        }
        Mechanism::ScramSha256 => {
            let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
            mac.update(data);
            mac.finalize().into_bytes().to_vec()
        }
    }
}

fn salted_password(mechanism: Mechanism, password: &[u8], salt: &[u8], iterations: u32) -> Vec<u8> {
    match mechanism {
        Mechanism::ScramSha1 => {
            let mut output = [0u8; 20];
            pbkdf2::pbkdf2_hmac::<Sha1>(password, salt, iterations, &mut output);
            output.to_vec()
        }
        Mechanism::ScramSha256 => {
            let mut output = [0u8; 32];
            pbkdf2::pbkdf2_hmac::<Sha256>(password, salt, iterations, &mut output);
            output.to_vec()
        }
    }
}

/// Derive the stored/server keys from already-prepared password bytes.
///
/// SCRAM-SHA-1 callers must pass the MD5 hex digest of
/// `"<user>:mongo:<password>"`; SCRAM-SHA-256 callers pass the password bytes.
pub fn derive_credentials(
    mechanism: Mechanism,
    password: Vec<u8>,
    salt: &[u8],
    iterations: u32,
) -> DerivedCredentials {
    let salted = salted_password(mechanism, &password, salt, iterations);
    let client_key = hmac(mechanism, &salted, b"Client Key");
    let stored_key = hash(mechanism, &client_key);
    let server_key = hmac(mechanism, &salted, b"Server Key");
    DerivedCredentials {
        stored_key,
        server_key,
    }
}

/// Compute the client proof for tests and native clients.
pub fn client_proof(
    mechanism: Mechanism,
    password: Vec<u8>,
    salt: &[u8],
    iterations: u32,
    auth_message: &[u8],
) -> Vec<u8> {
    let salted = salted_password(mechanism, &password, salt, iterations);
    let client_key = hmac(mechanism, &salted, b"Client Key");
    let client_signature = hmac(mechanism, &hash(mechanism, &client_key), auth_message);
    client_key
        .iter()
        .zip(client_signature.iter())
        .map(|(a, b)| a ^ b)
        .collect()
}

/// Compute the server signature for tests and native clients.
pub fn server_signature(
    mechanism: Mechanism,
    password: Vec<u8>,
    salt: &[u8],
    iterations: u32,
    auth_message: &[u8],
) -> Vec<u8> {
    let salted = salted_password(mechanism, &password, salt, iterations);
    let server_key = hmac(mechanism, &salted, b"Server Key");
    hmac(mechanism, &server_key, auth_message)
}

fn generate_nonce() -> String {
    let mut bytes = [0u8; 18];
    rand::thread_rng().fill_bytes(&mut bytes);
    BASE64.encode(bytes)
}

/// Reply to one SASL command step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SaslReply {
    pub conversation_id: i32,
    pub payload: Vec<u8>,
    pub done: bool,
    pub user: Option<String>,
    pub db: Option<String>,
}

#[derive(Debug)]
struct Conversation {
    mechanism: Mechanism,
    db: String,
    user: String,
    client_first_bare: String,
    server_first: String,
    combined_nonce: String,
    credential: Credential,
}

/// Server-side SCRAM conversation manager.
#[derive(Debug)]
pub struct Authenticator {
    users: UserStore,
    conversations: Mutex<HashMap<u32, Conversation>>,
    next_id: AtomicU32,
}

impl Authenticator {
    pub fn new(users: UserStore) -> Self {
        Self {
            users,
            conversations: Mutex::new(HashMap::new()),
            next_id: AtomicU32::new(1),
        }
    }

    pub fn users(&self) -> &UserStore {
        &self.users
    }

    pub fn sasl_start(
        &self,
        db: &str,
        mechanism_name: &str,
        payload: &[u8],
    ) -> Result<SaslReply, AuthError> {
        let mechanism = Mechanism::from_name(mechanism_name)
            .ok_or_else(|| AuthError::UnsupportedMechanism(mechanism_name.to_string()))?;
        let message = std::str::from_utf8(payload)
            .map_err(|_| AuthError::Protocol("payload is not UTF-8".into()))?;
        let bare = parse_gs2_header(message)?;
        let attributes = parse_attributes(bare)?;
        if attributes.contains_key(&'m') {
            return Err(AuthError::Protocol(
                "unsupported mandatory extension".into(),
            ));
        }
        let username = unescape_username(
            attributes
                .get(&'n')
                .ok_or_else(|| AuthError::Protocol("missing username".into()))?,
        )?;
        let client_nonce = attributes
            .get(&'r')
            .ok_or_else(|| AuthError::Protocol("missing client nonce".into()))?
            .clone();
        validate_nonce(&client_nonce)?;

        let user = self
            .users
            .lookup(db, &username)
            .ok_or(AuthError::AuthenticationFailed)?;
        let credential = user
            .credential(mechanism)
            .cloned()
            .ok_or(AuthError::AuthenticationFailed)?;

        let combined_nonce = format!("{client_nonce}{}", generate_nonce());
        let server_first = format!(
            "r={combined_nonce},s={},i={}",
            BASE64.encode(&credential.salt),
            credential.iterations
        );

        let id = self.allocate_conversation_id()?;
        self.conversations.lock().insert(
            id,
            Conversation {
                mechanism,
                db: db.to_string(),
                user: username,
                client_first_bare: bare.to_string(),
                server_first: server_first.clone(),
                combined_nonce,
                credential,
            },
        );

        Ok(SaslReply {
            conversation_id: id as i32,
            payload: server_first.into_bytes(),
            done: false,
            user: None,
            db: None,
        })
    }

    pub fn sasl_continue(
        &self,
        conversation_id: i32,
        payload: &[u8],
    ) -> Result<SaslReply, AuthError> {
        let conversation = self
            .conversations
            .lock()
            .remove(&(conversation_id as u32))
            .ok_or(AuthError::ConversationNotFound)?;
        let message = std::str::from_utf8(payload)
            .map_err(|_| AuthError::Protocol("payload is not UTF-8".into()))?;
        let proof_marker = message
            .rfind(",p=")
            .ok_or_else(|| AuthError::Protocol("missing client proof".into()))?;
        let client_final_without_proof = &message[..proof_marker];
        let proof_b64 = &message[proof_marker + 3..];
        let attributes = parse_attributes(client_final_without_proof)?;
        let channel_binding = attributes
            .get(&'c')
            .ok_or_else(|| AuthError::Protocol("missing channel binding".into()))?;
        if channel_binding != "biws" {
            return Err(AuthError::Protocol(
                "only 'n,,' channel binding is supported".into(),
            ));
        }
        let nonce = attributes
            .get(&'r')
            .ok_or_else(|| AuthError::Protocol("missing nonce".into()))?;
        if nonce != &conversation.combined_nonce {
            return Err(AuthError::AuthenticationFailed);
        }
        let proof = BASE64
            .decode(proof_b64)
            .map_err(|_| AuthError::Protocol("proof is not valid base64".into()))?;

        let auth_message = format!(
            "{},{},{}",
            conversation.client_first_bare, conversation.server_first, client_final_without_proof
        );
        let client_signature = hmac(
            conversation.mechanism,
            &conversation.credential.stored_key,
            auth_message.as_bytes(),
        );
        if proof.len() != client_signature.len() {
            return Err(AuthError::AuthenticationFailed);
        }
        let recovered_client_key: Vec<u8> = proof
            .iter()
            .zip(client_signature.iter())
            .map(|(a, b)| a ^ b)
            .collect();
        if !constant_time_eq(
            &hash(conversation.mechanism, &recovered_client_key),
            &conversation.credential.stored_key,
        ) {
            return Err(AuthError::AuthenticationFailed);
        }
        let signature = hmac(
            conversation.mechanism,
            &conversation.credential.server_key,
            auth_message.as_bytes(),
        );
        let final_payload = format!("v={}", BASE64.encode(signature)).into_bytes();
        Ok(SaslReply {
            conversation_id,
            payload: final_payload,
            done: true,
            user: Some(conversation.user),
            db: Some(conversation.db),
        })
    }

    fn allocate_conversation_id(&self) -> Result<u32, AuthError> {
        let conversations = self.conversations.lock();
        if conversations.len() >= MAX_CONVERSATIONS {
            return Err(AuthError::Protocol(
                "too many concurrent authentication conversations".into(),
            ));
        }
        loop {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 && !conversations.contains_key(&id) {
                return Ok(id);
            }
        }
    }
}

fn parse_gs2_header(message: &str) -> Result<&str, AuthError> {
    let mut parts = message.splitn(3, ',');
    let flag = parts.next().unwrap_or_default();
    let authzid = parts.next().unwrap_or_default();
    let bare = parts
        .next()
        .ok_or_else(|| AuthError::Protocol("malformed GS2 header".into()))?;
    if flag != "n" && flag != "y" {
        return Err(AuthError::Protocol(
            "unsupported channel binding flag".into(),
        ));
    }
    if !authzid.is_empty() {
        return Err(AuthError::Protocol(
            "authorization identity is not supported".into(),
        ));
    }
    Ok(bare)
}

fn parse_attributes(message: &str) -> Result<HashMap<char, String>, AuthError> {
    let mut attributes = HashMap::new();
    for part in message.split(',') {
        let mut chars = part.chars();
        let key = chars
            .next()
            .ok_or_else(|| AuthError::Protocol("empty attribute".into()))?;
        if chars.next() != Some('=') {
            return Err(AuthError::Protocol("malformed attribute".into()));
        }
        attributes.insert(key, chars.as_str().to_string());
    }
    Ok(attributes)
}

fn unescape_username(value: &str) -> Result<String, AuthError> {
    let mut output = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(character) = chars.next() {
        if character != '=' {
            output.push(character);
            continue;
        }
        match (chars.next(), chars.next()) {
            (Some('2'), Some('C')) => output.push(','),
            (Some('3'), Some('D')) => output.push('='),
            _ => return Err(AuthError::Protocol("invalid username escape".into())),
        }
    }
    Ok(output)
}

fn validate_nonce(nonce: &str) -> Result<(), AuthError> {
    if nonce.is_empty() {
        return Err(AuthError::Protocol("nonce is empty".into()));
    }
    if !nonce
        .bytes()
        .all(|byte| (0x21..=0x7e).contains(&byte) && byte != b',')
    {
        return Err(AuthError::Protocol("nonce contains invalid bytes".into()));
    }
    Ok(())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in left.iter().zip(right) {
        difference |= a ^ b;
    }
    difference == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::user::{user_password_bytes, Role, UserStore};

    fn run_handshake(mechanism: Mechanism, password: &str) -> Result<SaslReply, AuthError> {
        let store = UserStore::new();
        store
            .create_user(
                "app",
                "alice",
                "correct horse",
                vec![Role::new("readWrite", "app")],
                None,
                &[mechanism],
            )
            .unwrap();
        let authenticator = Authenticator::new(store);
        let client_nonce = "clientNonce123";
        let client_first_bare = format!("n=alice,r={client_nonce}");
        let first = format!("n,,{client_first_bare}");
        let start = authenticator
            .sasl_start("app", mechanism.name(), first.as_bytes())?;
        let server_first = String::from_utf8(start.payload.clone()).unwrap();
        let attributes = parse_attributes(&server_first).unwrap();
        let combined = attributes.get(&'r').unwrap();
        let salt = BASE64.decode(attributes.get(&'s').unwrap()).unwrap();
        let iterations: u32 = attributes.get(&'i').unwrap().parse().unwrap();
        let client_final = format!("c=biws,r={combined}");
        let auth_message = format!("{client_first_bare},{server_first},{client_final}");
        let password_bytes = user_password_bytes(mechanism, "alice", password);
        let proof = client_proof(mechanism, password_bytes.clone(), &salt, iterations, auth_message.as_bytes());
        let final_message = format!("{client_final},p={}", BASE64.encode(proof));
        let reply = authenticator.sasl_continue(start.conversation_id, final_message.as_bytes())?;
        assert!(reply.done);
        assert_eq!(reply.user.as_deref(), Some("alice"));
        let expected = server_signature(mechanism, password_bytes, &salt, iterations, auth_message.as_bytes());
        assert_eq!(
            String::from_utf8(reply.payload.clone()).unwrap(),
            format!("v={}", BASE64.encode(expected))
        );
        Ok(reply)
    }

    #[test]
    fn completes_scram_sha_1_and_sha_256() {
        run_handshake(Mechanism::ScramSha1, "correct horse").unwrap();
        run_handshake(Mechanism::ScramSha256, "correct horse").unwrap();
    }

    #[test]
    fn wrong_password_fails_and_destroys_the_conversation() {
        assert_eq!(
            run_handshake(Mechanism::ScramSha256, "wrong horse"),
            Err(AuthError::AuthenticationFailed)
        );
    }

    #[test]
    fn unknown_user_and_unknown_conversation_fail() {
        let authenticator = Authenticator::new(UserStore::new());
        let first = "n,,n=ghost,r=abc";
        assert_eq!(
            authenticator.sasl_start("app", "SCRAM-SHA-256", first.as_bytes()),
            Err(AuthError::AuthenticationFailed)
        );
        assert_eq!(
            authenticator.sasl_continue(99, b"c=biws,r=x,p=eA=="),
            Err(AuthError::ConversationNotFound)
        );
        assert_eq!(
            authenticator.sasl_start("app", "MONGODB-CR", first.as_bytes()),
            Err(AuthError::UnsupportedMechanism("MONGODB-CR".into()))
        );
    }

    #[test]
    fn escaped_usernames_and_malformed_messages_are_handled() {
        let authenticator = Authenticator::new(UserStore::new());
        let first = "n,,n=a=2Cb,r=abc";
        // No such user, but parsing must reach authentication rather than fail.
        assert_eq!(
            authenticator.sasl_start("app", "SCRAM-SHA-256", first.as_bytes()),
            Err(AuthError::AuthenticationFailed)
        );
        assert!(matches!(
            authenticator.sasl_start("app", "SCRAM-SHA-256", b"badheader"),
            Err(AuthError::Protocol(_))
        ));
    }
}
