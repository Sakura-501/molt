//! Incremental wire-protocol parsing for Molt.
//!
//! The parser accepts bytes in arbitrary chunks and yields one [`Request`] at
//! a time, which makes it suitable for pipelined TCP connections. The
//! Both the memcached text protocol and the binary protocol are supported
//! (see `docs/COMPATIBILITY.md`).
//!
//! Values are handed out as [`bytes::Bytes`], so the data block is sliced out
//! of the read buffer instead of being copied.

#![forbid(unsafe_code)]

pub mod binary;

use bytes::{Bytes, BytesMut};

/// Maximum key length accepted by memcached.
pub const MAX_KEY_LEN: usize = 250;

/// Default maximum value size (memcached's default `-I` is 1 MiB).
pub const DEFAULT_MAX_VALUE_LEN: usize = 1024 * 1024;

/// Maximum length of a command line.
const MAX_LINE_LEN: usize = 8 * 1024;

/// Upper bound for data blocks we are willing to read and discard after a
/// recoverable error (for example an oversized value). Bounds memory use.
const MAX_DISCARD_LEN: usize = 64 * 1024 * 1024;

/// Storage commands share one wire shape: `cmd key flags exptime bytes [noreply]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageOp {
    Set,
    Add,
    Replace,
    Append,
    Prepend,
}

/// A parsed memcached command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Get {
        keys: Vec<Bytes>,
    },
    Gets {
        keys: Vec<Bytes>,
    },
    Storage {
        op: StorageOp,
        key: Bytes,
        flags: u32,
        exptime: u32,
        value: Bytes,
    },
    Cas {
        key: Bytes,
        flags: u32,
        exptime: u32,
        value: Bytes,
        cas: u64,
    },
    Delete {
        key: Bytes,
    },
    Incr {
        key: Bytes,
        delta: u64,
    },
    Decr {
        key: Bytes,
        delta: u64,
    },
    Touch {
        key: Bytes,
        exptime: u32,
    },
    Verbosity {
        level: u32,
    },
    Stats {
        arg: Option<Bytes>,
    },
    Version,
    Quit,
    FlushAll {
        delay: Option<u32>,
    },
}

/// A command plus the `noreply` hint carried by the text protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub command: Command,
    pub noreply: bool,
}

/// Errors that can be recovered from on the same connection.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProtocolError {
    #[error("bad command line format")]
    BadCommandLine,
    #[error("bad data chunk")]
    BadDataChunk,
    #[error("key too long")]
    KeyTooLong,
    #[error("object too large for cache")]
    ValueTooLarge,
    #[error("unknown command")]
    UnknownCommand,
}

#[derive(Debug)]
enum PendingKind {
    Storage(StorageOp),
    Cas(u64),
}

#[derive(Debug)]
struct PendingStorage {
    kind: PendingKind,
    key: Bytes,
    flags: u32,
    exptime: u32,
    value_len: usize,
    noreply: bool,
    /// Deferred error: the data block still has to be consumed first so the
    /// stream stays in sync.
    error: Option<ProtocolError>,
}

/// Incremental parser for the memcached text protocol.
#[derive(Debug)]
pub struct TextParser {
    buf: BytesMut,
    max_value_len: usize,
    pending: Option<PendingStorage>,
}

impl Default for TextParser {
    fn default() -> Self {
        Self::new()
    }
}

impl TextParser {
    pub fn new() -> Self {
        Self::with_max_value_len(DEFAULT_MAX_VALUE_LEN)
    }

    pub fn with_max_value_len(max_value_len: usize) -> Self {
        Self {
            buf: BytesMut::new(),
            max_value_len,
            pending: None,
        }
    }

    /// Feed bytes read from the socket.
    pub fn feed(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    /// Number of bytes buffered but not yet parsed.
    pub fn buffered(&self) -> usize {
        self.buf.len()
    }

    /// Parse the next complete request.
    ///
    /// Returns `Ok(None)` when more bytes are needed. After an `Err`, the
    /// parser is positioned at the next command whenever recovery is possible.
    pub fn next_request(&mut self) -> Result<Option<Request>, ProtocolError> {
        if let Some(pending) = self.pending.take() {
            return self.finish_storage(pending);
        }

        if self.buf.len() > MAX_LINE_LEN {
            self.buf.clear();
            return Err(ProtocolError::BadCommandLine);
        }

        let Some(line_end) = find_crlf(&self.buf) else {
            return Ok(None);
        };
        let line = self.buf.split_to(line_end + 2);
        self.parse_line(&line[..line_end])
    }

    fn finish_storage(
        &mut self,
        pending: PendingStorage,
    ) -> Result<Option<Request>, ProtocolError> {
        let needed = pending.value_len + 2;
        if self.buf.len() < needed {
            self.pending = Some(pending);
            return Ok(None);
        }

        let crlf: &[u8] = b"\r\n";
        if &self.buf[pending.value_len..needed] != crlf {
            let drop = find_crlf(&self.buf).map_or(self.buf.len(), |pos| pos + 2);
            let _ = self.buf.split_to(drop);
            return Err(ProtocolError::BadDataChunk);
        }

        let value = self.buf.split_to(pending.value_len).freeze();
        let _ = self.buf.split_to(2);

        if let Some(error) = pending.error {
            return Err(error);
        }

        let command = match pending.kind {
            PendingKind::Storage(op) => Command::Storage {
                op,
                key: pending.key,
                flags: pending.flags,
                exptime: pending.exptime,
                value,
            },
            PendingKind::Cas(cas) => Command::Cas {
                key: pending.key,
                flags: pending.flags,
                exptime: pending.exptime,
                value,
                cas,
            },
        };
        Ok(Some(Request {
            command,
            noreply: pending.noreply,
        }))
    }

    fn parse_line(&mut self, line: &[u8]) -> Result<Option<Request>, ProtocolError> {
        let mut tokens = line
            .split(|byte| *byte == b' ')
            .filter(|token| !token.is_empty());
        let Some(command) = tokens.next() else {
            return Err(ProtocolError::BadCommandLine);
        };

        if command == b"get" || command == b"gets" {
            let keys: Vec<Bytes> = tokens.map(Bytes::copy_from_slice).collect();
            if keys.is_empty() {
                return Err(ProtocolError::BadCommandLine);
            }
            for key in &keys {
                validate_key(key)?;
            }
            let command = if command == b"get" {
                Command::Get { keys }
            } else {
                Command::Gets { keys }
            };
            return Ok(Some(Request {
                command,
                noreply: false,
            }));
        }

        if command == b"set"
            || command == b"add"
            || command == b"replace"
            || command == b"append"
            || command == b"prepend"
            || command == b"cas"
        {
            let key = tokens.next().ok_or(ProtocolError::BadCommandLine)?;
            let flags = parse_u32(tokens.next())?;
            let exptime = parse_u32(tokens.next())?;
            let value_len = parse_usize(tokens.next())?;
            let kind = if command == b"cas" {
                PendingKind::Cas(parse_u64(tokens.next())?)
            } else if command == b"set" {
                PendingKind::Storage(StorageOp::Set)
            } else if command == b"add" {
                PendingKind::Storage(StorageOp::Add)
            } else if command == b"replace" {
                PendingKind::Storage(StorageOp::Replace)
            } else if command == b"append" {
                PendingKind::Storage(StorageOp::Append)
            } else {
                PendingKind::Storage(StorageOp::Prepend)
            };
            let noreply = parse_noreply(&mut tokens)?;

            let mut error = validate_key(key).err();
            if error.is_none() && value_len > self.max_value_len {
                error = Some(ProtocolError::ValueTooLarge);
            }
            if value_len > MAX_DISCARD_LEN {
                self.buf.clear();
                return Err(ProtocolError::ValueTooLarge);
            }

            self.pending = Some(PendingStorage {
                kind,
                key: Bytes::copy_from_slice(key),
                flags,
                exptime,
                value_len,
                noreply,
                error,
            });
            return self.next_request();
        }

        if command == b"delete" {
            let key = tokens.next().ok_or(ProtocolError::BadCommandLine)?;
            validate_key(key)?;
            let noreply = parse_noreply(&mut tokens)?;
            return Ok(Some(Request {
                command: Command::Delete {
                    key: Bytes::copy_from_slice(key),
                },
                noreply,
            }));
        }

        if command == b"incr" || command == b"decr" {
            let key = tokens.next().ok_or(ProtocolError::BadCommandLine)?;
            validate_key(key)?;
            let delta = parse_u64(tokens.next())?;
            let noreply = parse_noreply(&mut tokens)?;
            let key = Bytes::copy_from_slice(key);
            let command = if command == b"incr" {
                Command::Incr { key, delta }
            } else {
                Command::Decr { key, delta }
            };
            return Ok(Some(Request { command, noreply }));
        }

        if command == b"touch" {
            let key = tokens.next().ok_or(ProtocolError::BadCommandLine)?;
            validate_key(key)?;
            let exptime = parse_u32(tokens.next())?;
            let noreply = parse_noreply(&mut tokens)?;
            return Ok(Some(Request {
                command: Command::Touch {
                    key: Bytes::copy_from_slice(key),
                    exptime,
                },
                noreply,
            }));
        }

        if command == b"verbosity" {
            let level = parse_u32(tokens.next())?;
            let noreply = parse_noreply(&mut tokens)?;
            return Ok(Some(Request {
                command: Command::Verbosity { level },
                noreply,
            }));
        }

        if command == b"stats" {
            let arg = tokens.next().map(Bytes::copy_from_slice);
            if tokens.next().is_some() {
                return Err(ProtocolError::BadCommandLine);
            }
            return Ok(Some(Request {
                command: Command::Stats { arg },
                noreply: false,
            }));
        }

        if command == b"version" {
            return expect_end(tokens, Command::Version);
        }

        if command == b"quit" {
            return expect_end(tokens, Command::Quit);
        }

        if command == b"flush_all" {
            let mut delay = None;
            let mut noreply = false;
            match tokens.next() {
                None => {}
                Some(token) if token == b"noreply" => noreply = true,
                Some(token) => {
                    delay = Some(parse_u32(Some(token))?);
                    match tokens.next() {
                        None => {}
                        Some(token) if token == b"noreply" => noreply = true,
                        Some(_) => return Err(ProtocolError::BadCommandLine),
                    }
                }
            }
            return Ok(Some(Request {
                command: Command::FlushAll { delay },
                noreply,
            }));
        }

        Err(ProtocolError::UnknownCommand)
    }
}

fn expect_end<'a>(
    mut tokens: impl Iterator<Item = &'a [u8]>,
    command: Command,
) -> Result<Option<Request>, ProtocolError> {
    if tokens.next().is_some() {
        return Err(ProtocolError::BadCommandLine);
    }
    Ok(Some(Request {
        command,
        noreply: false,
    }))
}

fn validate_key(key: &[u8]) -> Result<(), ProtocolError> {
    if key.len() > MAX_KEY_LEN {
        return Err(ProtocolError::KeyTooLong);
    }
    if key.iter().any(|byte| *byte <= b' ' || *byte == 0x7f) {
        return Err(ProtocolError::BadCommandLine);
    }
    Ok(())
}

fn parse_noreply<'a>(tokens: &mut impl Iterator<Item = &'a [u8]>) -> Result<bool, ProtocolError> {
    match tokens.next() {
        None => Ok(false),
        Some(token) if token == b"noreply" => {
            if tokens.next().is_some() {
                Err(ProtocolError::BadCommandLine)
            } else {
                Ok(true)
            }
        }
        Some(_) => Err(ProtocolError::BadCommandLine),
    }
}

fn parse_u32(token: Option<&[u8]>) -> Result<u32, ProtocolError> {
    let token = token.ok_or(ProtocolError::BadCommandLine)?;
    std::str::from_utf8(token)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or(ProtocolError::BadCommandLine)
}

fn parse_u64(token: Option<&[u8]>) -> Result<u64, ProtocolError> {
    let token = token.ok_or(ProtocolError::BadCommandLine)?;
    std::str::from_utf8(token)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or(ProtocolError::BadCommandLine)
}

fn parse_usize(token: Option<&[u8]>) -> Result<usize, ProtocolError> {
    let token = token.ok_or(ProtocolError::BadCommandLine)?;
    std::str::from_utf8(token)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or(ProtocolError::BadCommandLine)
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|window| window == b"\r\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn requests(input: &[u8]) -> Vec<Request> {
        let mut parser = TextParser::new();
        parser.feed(input);
        let mut out = Vec::new();
        loop {
            match parser.next_request() {
                Ok(Some(request)) => out.push(request),
                Ok(None) => break,
                Err(error) => panic!("unexpected protocol error: {error}"),
            }
        }
        out
    }

    #[test]
    fn parses_get_with_multiple_keys() {
        let requests = requests(b"get foo bar\r\n");
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].command,
            Command::Get {
                keys: vec![Bytes::from_static(b"foo"), Bytes::from_static(b"bar")]
            }
        );
        assert!(!requests[0].noreply);
    }

    #[test]
    fn parses_set_then_get_pipelined() {
        let requests = requests(b"set foo 7 0 3\r\nbar\r\nget foo\r\n");
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].command,
            Command::Storage {
                op: StorageOp::Set,
                key: Bytes::from_static(b"foo"),
                flags: 7,
                exptime: 0,
                value: Bytes::from_static(b"bar"),
            }
        );
        assert_eq!(
            requests[1].command,
            Command::Get {
                keys: vec![Bytes::from_static(b"foo")]
            }
        );
    }

    #[test]
    fn waits_for_the_full_data_block() {
        let mut parser = TextParser::new();
        parser.feed(b"set foo 0 0 5\r\nhel");
        assert_eq!(parser.next_request().unwrap(), None);
        parser.feed(b"lo\r\n");
        let request = parser.next_request().unwrap().unwrap();
        match request.command {
            Command::Storage { value, .. } => assert_eq!(value, Bytes::from_static(b"hello")),
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn captures_noreply() {
        let requests = requests(b"set foo 0 0 1 noreply\r\nx\r\n");
        assert!(requests[0].noreply);
    }

    #[test]
    fn reports_bad_data_chunk_and_recovers() {
        let mut parser = TextParser::new();
        parser.feed(b"set foo 0 0 3\r\nbarX\r\nget foo\r\n");
        assert_eq!(parser.next_request(), Err(ProtocolError::BadDataChunk));
        let request = parser.next_request().unwrap().unwrap();
        assert!(matches!(request.command, Command::Get { .. }));
    }

    #[test]
    fn key_too_long_discards_the_value() {
        let mut input = b"set ".to_vec();
        input.extend(std::iter::repeat_n(b'k', MAX_KEY_LEN + 1));
        input.extend(b" 0 0 3\r\nabc\r\nget ok\r\n");

        let mut parser = TextParser::new();
        parser.feed(&input);
        assert_eq!(parser.next_request(), Err(ProtocolError::KeyTooLong));
        let request = parser.next_request().unwrap().unwrap();
        assert!(matches!(request.command, Command::Get { .. }));
    }

    #[test]
    fn oversized_value_is_discarded() {
        let mut parser = TextParser::with_max_value_len(4);
        parser.feed(b"set k 0 0 5\r\nhello\r\nversion\r\n");
        assert_eq!(parser.next_request(), Err(ProtocolError::ValueTooLarge));
        let request = parser.next_request().unwrap().unwrap();
        assert_eq!(request.command, Command::Version);
    }

    #[test]
    fn rejects_unknown_commands() {
        let mut parser = TextParser::new();
        parser.feed(b"bogus\r\n");
        assert_eq!(parser.next_request(), Err(ProtocolError::UnknownCommand));
    }

    #[test]
    fn rejects_get_without_keys() {
        let mut parser = TextParser::new();
        parser.feed(b"get\r\n");
        assert_eq!(parser.next_request(), Err(ProtocolError::BadCommandLine));
    }

    #[test]
    fn keys_are_opaque_bytes() {
        let requests = requests(b"get \xff\r\n");
        match &requests[0].command {
            Command::Get { keys } => assert_eq!(keys[0], Bytes::from_static(&[0xff])),
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parses_control_commands() {
        let requests = requests(
            b"delete foo noreply\r\nincr n 2\r\ndecr n 1\r\ntouch foo 10\r\n\
              flush_all\r\nflush_all 5\r\nversion\r\nquit\r\nstats\r\nstats items\r\n",
        );
        assert_eq!(requests.len(), 10);
        assert!(requests[0].noreply);
        assert_eq!(
            requests[1].command,
            Command::Incr {
                key: Bytes::from_static(b"n"),
                delta: 2
            }
        );
        assert_eq!(
            requests[3].command,
            Command::Touch {
                key: Bytes::from_static(b"foo"),
                exptime: 10
            }
        );
        assert_eq!(requests[4].command, Command::FlushAll { delay: None });
        assert_eq!(requests[5].command, Command::FlushAll { delay: Some(5) });
        assert_eq!(requests[6].command, Command::Version);
        assert_eq!(requests[7].command, Command::Quit);
        assert_eq!(requests[8].command, Command::Stats { arg: None });
        assert_eq!(
            requests[9].command,
            Command::Stats {
                arg: Some(Bytes::from_static(b"items"))
            }
        );
    }

    #[test]
    fn parses_cas_with_its_data_block() {
        let requests = requests(b"cas k 3 0 2 42\r\nhi\r\n");
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].command,
            Command::Cas {
                key: Bytes::from_static(b"k"),
                flags: 3,
                exptime: 0,
                value: Bytes::from_static(b"hi"),
                cas: 42,
            }
        );
    }

    #[test]
    fn parses_verbosity() {
        let requests = requests(b"verbosity 2 noreply\r\n");
        assert_eq!(requests[0].command, Command::Verbosity { level: 2 });
        assert!(requests[0].noreply);
    }
}

#[cfg(test)]
mod property_tests {
    use super::*;
    use proptest::prelude::*;

    fn drain(parser: &mut TextParser) -> Vec<Result<Option<Command>, ProtocolError>> {
        let mut out = Vec::new();
        for _ in 0..10_000 {
            match parser.next_request() {
                Ok(Some(request)) => out.push(Ok(Some(request.command))),
                Ok(None) => break,
                Err(error) => out.push(Err(error)),
            }
        }
        out
    }

    proptest! {
        #[test]
        fn arbitrary_bytes_never_panic(data in proptest::collection::vec(any::<u8>(), 0..2048)) {
            let mut parser = TextParser::new();
            parser.feed(&data);
            let _ = drain(&mut parser);
        }

        #[test]
        fn chunking_does_not_change_the_parsed_commands(
            data in proptest::collection::vec(any::<u8>(), 0..1024),
            chunks in proptest::collection::vec(1_usize..64, 1..16),
        ) {
            let mut whole = TextParser::new();
            whole.feed(&data);
            let expected = drain(&mut whole);

            let mut chunked = TextParser::new();
            let mut offset = 0;
            let mut index = 0;
            while offset < data.len() {
                let size = chunks[index % chunks.len()].min(data.len() - offset);
                chunked.feed(&data[offset..offset + size]);
                offset += size;
                index += 1;
            }
            let actual = drain(&mut chunked);
            prop_assert_eq!(actual, expected);
        }
    }
}
