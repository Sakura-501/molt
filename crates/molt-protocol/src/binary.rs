//! memcached binary protocol.
//!
//! A binary frame is a 24-byte header followed by extras, key and value. This
//! module parses requests incrementally and renders responses; command
//! semantics live in `molt-server`.

use bytes::{Bytes, BytesMut};

pub const REQUEST_MAGIC: u8 = 0x80;
pub const RESPONSE_MAGIC: u8 = 0x81;
pub const HEADER_LEN: usize = 24;

/// Binary protocol opcodes.
pub mod opcode {
    pub const GET: u8 = 0x00;
    pub const SET: u8 = 0x01;
    pub const ADD: u8 = 0x02;
    pub const REPLACE: u8 = 0x03;
    pub const DELETE: u8 = 0x04;
    pub const INCREMENT: u8 = 0x05;
    pub const DECREMENT: u8 = 0x06;
    pub const QUIT: u8 = 0x07;
    pub const FLUSH: u8 = 0x08;
    pub const GETQ: u8 = 0x09;
    pub const NOOP: u8 = 0x0a;
    pub const VERSION: u8 = 0x0b;
    pub const GETK: u8 = 0x0c;
    pub const GETKQ: u8 = 0x0d;
    pub const APPEND: u8 = 0x0e;
    pub const PREPEND: u8 = 0x0f;
    pub const STAT: u8 = 0x10;
    pub const SETQ: u8 = 0x11;
    pub const ADDQ: u8 = 0x12;
    pub const REPLACEQ: u8 = 0x13;
    pub const DELETEQ: u8 = 0x14;
    pub const INCREMENTQ: u8 = 0x15;
    pub const DECREMENTQ: u8 = 0x16;
    pub const QUITQ: u8 = 0x17;
    pub const FLUSHQ: u8 = 0x18;
    pub const APPENDQ: u8 = 0x19;
    pub const PREPENDQ: u8 = 0x1a;
    pub const TOUCH: u8 = 0x1c;
    pub const GAT: u8 = 0x1d;
    pub const GATQ: u8 = 0x1e;
}

/// Binary protocol response status codes.
pub mod status {
    pub const NO_ERROR: u16 = 0x0000;
    pub const KEY_NOT_FOUND: u16 = 0x0001;
    pub const KEY_EXISTS: u16 = 0x0002;
    pub const VALUE_TOO_LARGE: u16 = 0x0003;
    pub const INVALID_ARGUMENTS: u16 = 0x0004;
    pub const ITEM_NOT_STORED: u16 = 0x0005;
    pub const NON_NUMERIC: u16 = 0x0006;
    pub const UNKNOWN_COMMAND: u16 = 0x0081;
    pub const OUT_OF_MEMORY: u16 = 0x0082;
}

/// A parsed binary request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinaryRequest {
    pub opcode: u8,
    pub extras: Bytes,
    pub key: Bytes,
    pub value: Bytes,
    pub opaque: u32,
    pub cas: u64,
}

/// Errors that make the rest of the stream unparseable.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BinaryError {
    #[error("invalid request magic")]
    InvalidMagic,
    #[error("invalid body length")]
    InvalidBody,
}

/// Incremental binary request parser.
#[derive(Debug, Default)]
pub struct BinaryParser {
    buf: BytesMut,
}

impl BinaryParser {
    pub fn new() -> Self {
        Self {
            buf: BytesMut::new(),
        }
    }

    pub fn feed(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    pub fn buffered(&self) -> usize {
        self.buf.len()
    }

    pub fn next_request(&mut self) -> Result<Option<BinaryRequest>, BinaryError> {
        if self.buf.is_empty() {
            return Ok(None);
        }
        if self.buf[0] != REQUEST_MAGIC {
            self.buf.clear();
            return Err(BinaryError::InvalidMagic);
        }
        if self.buf.len() < HEADER_LEN {
            return Ok(None);
        }

        let key_len = usize::from(u16::from_be_bytes([self.buf[2], self.buf[3]]));
        let extras_len = usize::from(self.buf[4]);
        let body_len =
            u32::from_be_bytes([self.buf[8], self.buf[9], self.buf[10], self.buf[11]]) as usize;

        if body_len < extras_len + key_len {
            self.buf.clear();
            return Err(BinaryError::InvalidBody);
        }
        let total = HEADER_LEN + body_len;
        if self.buf.len() < total {
            return Ok(None);
        }

        let mut frame = self.buf.split_to(total);
        let header = frame.split_to(HEADER_LEN);
        let opcode = header[1];
        let opaque = u32::from_be_bytes([header[12], header[13], header[14], header[15]]);
        let cas = u64::from_be_bytes([
            header[16], header[17], header[18], header[19], header[20], header[21], header[22],
            header[23],
        ]);

        let extras = frame.split_to(extras_len).freeze();
        let key = frame.split_to(key_len).freeze();
        let value = frame.freeze();

        Ok(Some(BinaryRequest {
            opcode,
            extras,
            key,
            value,
            opaque,
            cas,
        }))
    }
}

/// A binary response ready to be written to the socket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinaryResponse {
    pub opcode: u8,
    pub status: u16,
    pub opaque: u32,
    pub cas: u64,
    pub extras: Bytes,
    pub key: Bytes,
    pub value: Bytes,
}

impl BinaryResponse {
    pub fn new(opcode: u8, opaque: u32) -> Self {
        Self {
            opcode,
            status: status::NO_ERROR,
            opaque,
            cas: 0,
            extras: Bytes::new(),
            key: Bytes::new(),
            value: Bytes::new(),
        }
    }

    pub fn error(opcode: u8, opaque: u32, status: u16) -> Self {
        Self {
            status,
            ..Self::new(opcode, opaque)
        }
    }

    pub fn with_cas(mut self, cas: u64) -> Self {
        self.cas = cas;
        self
    }

    pub fn with_extras(mut self, extras: Bytes) -> Self {
        self.extras = extras;
        self
    }

    pub fn with_key(mut self, key: Bytes) -> Self {
        self.key = key;
        self
    }

    pub fn with_value(mut self, value: Bytes) -> Self {
        self.value = value;
        self
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let body_len = self.extras.len() + self.key.len() + self.value.len();
        let mut out = Vec::with_capacity(HEADER_LEN + body_len);
        out.push(RESPONSE_MAGIC);
        out.push(self.opcode);
        out.extend_from_slice(&(self.key.len() as u16).to_be_bytes());
        out.push(self.extras.len() as u8);
        out.push(0); // data type
        out.extend_from_slice(&self.status.to_be_bytes());
        out.extend_from_slice(&(body_len as u32).to_be_bytes());
        out.extend_from_slice(&self.opaque.to_be_bytes());
        out.extend_from_slice(&self.cas.to_be_bytes());
        out.extend_from_slice(&self.extras);
        out.extend_from_slice(&self.key);
        out.extend_from_slice(&self.value);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(
        opcode: u8,
        extras: &[u8],
        key: &[u8],
        value: &[u8],
        opaque: u32,
        cas: u64,
    ) -> Vec<u8> {
        let body_len = extras.len() + key.len() + value.len();
        let mut out = vec![REQUEST_MAGIC, opcode];
        out.extend_from_slice(&(key.len() as u16).to_be_bytes());
        out.push(extras.len() as u8);
        out.push(0);
        out.extend_from_slice(&0_u16.to_be_bytes());
        out.extend_from_slice(&(body_len as u32).to_be_bytes());
        out.extend_from_slice(&opaque.to_be_bytes());
        out.extend_from_slice(&cas.to_be_bytes());
        out.extend_from_slice(extras);
        out.extend_from_slice(key);
        out.extend_from_slice(value);
        out
    }

    #[test]
    fn parses_a_request() {
        let mut parser = BinaryParser::new();
        parser.feed(&frame(
            opcode::SET,
            &[0, 0, 0, 1, 0, 0, 0, 0],
            b"key",
            b"value",
            42,
            7,
        ));
        let request = parser.next_request().unwrap().unwrap();
        assert_eq!(request.opcode, opcode::SET);
        assert_eq!(request.key, Bytes::from_static(b"key"));
        assert_eq!(request.value, Bytes::from_static(b"value"));
        assert_eq!(request.extras.len(), 8);
        assert_eq!(request.opaque, 42);
        assert_eq!(request.cas, 7);
        assert!(parser.next_request().unwrap().is_none());
    }

    #[test]
    fn waits_for_the_full_frame() {
        let bytes = frame(opcode::GET, &[], b"key", &[], 1, 0);
        let mut parser = BinaryParser::new();
        parser.feed(&bytes[..20]);
        assert!(parser.next_request().unwrap().is_none());
        parser.feed(&bytes[20..]);
        assert!(parser.next_request().unwrap().is_some());
    }

    #[test]
    fn parses_pipelined_frames() {
        let mut bytes = frame(opcode::GET, &[], b"a", &[], 1, 0);
        bytes.extend(frame(opcode::GET, &[], b"b", &[], 2, 0));
        let mut parser = BinaryParser::new();
        parser.feed(&bytes);
        assert_eq!(parser.next_request().unwrap().unwrap().opaque, 1);
        assert_eq!(parser.next_request().unwrap().unwrap().opaque, 2);
        assert!(parser.next_request().unwrap().is_none());
    }

    #[test]
    fn rejects_invalid_magic() {
        let mut parser = BinaryParser::new();
        parser.feed(b"get foo\r\n");
        assert_eq!(parser.next_request(), Err(BinaryError::InvalidMagic));
    }

    #[test]
    fn rejects_impossible_body_length() {
        let mut bytes = frame(opcode::GET, &[], b"key", &[], 1, 0);
        bytes[4] = 10; // extras length larger than the body
        let mut parser = BinaryParser::new();
        parser.feed(&bytes);
        assert_eq!(parser.next_request(), Err(BinaryError::InvalidBody));
    }

    #[test]
    fn renders_responses() {
        let response = BinaryResponse::new(opcode::GET, 9)
            .with_cas(3)
            .with_extras(Bytes::from_static(&[0, 0, 0, 1]))
            .with_value(Bytes::from_static(b"v"));
        let bytes = response.to_bytes();
        assert_eq!(bytes[0], RESPONSE_MAGIC);
        assert_eq!(bytes[1], opcode::GET);
        assert_eq!(u16::from_be_bytes([bytes[2], bytes[3]]), 0);
        assert_eq!(bytes[4], 4);
        assert_eq!(u16::from_be_bytes([bytes[6], bytes[7]]), status::NO_ERROR);
        assert_eq!(
            u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize,
            bytes.len() - HEADER_LEN
        );
        assert_eq!(
            u32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]),
            9
        );
        assert_eq!(u64::from_be_bytes(bytes[16..24].try_into().unwrap()), 3);
        assert_eq!(&bytes[28..], b"v");
    }
}
