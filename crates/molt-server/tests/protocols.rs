use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use molt_protocol::binary::{opcode, status};
use molt_protocol::{Command, Request, StorageOp};
use molt_server::{Config, Server, VERSION, handle_connection};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn test_server() -> Arc<Server> {
    Arc::new(Server::new(Config {
        max_bytes: 1024 * 1024,
        shards: 4,
        ..Config::default()
    }))
}

async fn roundtrip_on(server: Arc<Server>, input: &[u8]) -> Vec<u8> {
    let (mut client, server_side) = tokio::io::duplex(256 * 1024);
    let handle = tokio::spawn(handle_connection(server_side, server));

    client.write_all(input).await.unwrap();
    client.shutdown().await.unwrap();

    let mut output = Vec::new();
    client.read_to_end(&mut output).await.unwrap();
    handle.await.unwrap().unwrap();
    output
}

async fn roundtrip(input: &[u8]) -> Vec<u8> {
    roundtrip_on(test_server(), input).await
}

async fn roundtrip_text(input: &[u8]) -> String {
    String::from_utf8(roundtrip(input).await).unwrap()
}

async fn roundtrip_text_on(server: Arc<Server>, input: &[u8]) -> String {
    String::from_utf8(roundtrip_on(server, input).await).unwrap()
}

// --------------------------------------------------------------------------
// text protocol
// --------------------------------------------------------------------------

#[tokio::test]
async fn set_and_get() {
    let output = roundtrip_text(b"set foo 7 0 3\r\nbar\r\nget foo\r\n").await;
    assert_eq!(output, "STORED\r\nVALUE foo 7 3\r\nbar\r\nEND\r\n");
}

#[tokio::test]
async fn gets_returns_cas() {
    let output = roundtrip_text(b"set k 0 0 1\r\nv\r\ngets k\r\n").await;
    assert_eq!(output, "STORED\r\nVALUE k 0 1 1\r\nv\r\nEND\r\n");
}

#[tokio::test]
async fn cas_uses_the_returned_version() {
    let server = test_server();
    let output = roundtrip_text_on(Arc::clone(&server), b"set k 0 0 1\r\nv\r\ngets k\r\n").await;
    let cas = output
        .lines()
        .find(|line| line.starts_with("VALUE "))
        .unwrap()
        .split(' ')
        .nth(4)
        .unwrap()
        .to_owned();

    let input = format!(
        "cas k 0 0 1 {cas}\r\nw\r\n\
         cas k 0 0 1 999999\r\nx\r\n\
         cas missing 0 0 1 {cas}\r\ny\r\n\
         get k\r\n"
    );
    let output = roundtrip_text_on(server, input.as_bytes()).await;
    assert_eq!(
        output,
        "STORED\r\nEXISTS\r\nNOT_FOUND\r\nVALUE k 0 1\r\nw\r\nEND\r\n"
    );
}

#[tokio::test]
async fn noreply_suppresses_response() {
    let output = roundtrip_text(b"set foo 0 0 3 noreply\r\nbar\r\nget foo\r\n").await;
    assert_eq!(output, "VALUE foo 0 3\r\nbar\r\nEND\r\n");
}

#[tokio::test]
async fn delete_and_arithmetic() {
    let output =
        roundtrip_text(b"set n 0 0 2\r\n10\r\nincr n 5\r\ndecr n 3\r\ndelete n\r\nget n\r\n").await;
    assert_eq!(output, "STORED\r\n15\r\n12\r\nDELETED\r\nEND\r\n");
}

#[tokio::test]
async fn add_replace_semantics() {
    let output = roundtrip_text(
        b"add k 0 0 1\r\na\r\nadd k 0 0 1\r\nb\r\nreplace k 0 0 1\r\nc\r\nget k\r\n",
    )
    .await;
    assert_eq!(
        output,
        "STORED\r\nNOT_STORED\r\nSTORED\r\nVALUE k 0 1\r\nc\r\nEND\r\n"
    );
}

#[tokio::test]
async fn multi_get_across_shards_preserves_order() {
    let mut input = String::new();
    for index in 0..20 {
        input.push_str(&format!("set key{index} 0 0 2\r\n{index:02}\r\n"));
    }
    input.push_str("get");
    for index in 0..20 {
        input.push_str(&format!(" key{index}"));
    }
    input.push_str("\r\n");

    let output = roundtrip_text(input.as_bytes()).await;
    let mut expected = String::new();
    for _ in 0..20 {
        expected.push_str("STORED\r\n");
    }
    for index in 0..20 {
        expected.push_str(&format!("VALUE key{index} 0 2\r\n{index:02}\r\n"));
    }
    expected.push_str("END\r\n");
    assert_eq!(output, expected);
}

#[tokio::test]
async fn verbosity_is_accepted() {
    assert_eq!(roundtrip_text(b"verbosity 1\r\n").await, "OK\r\n");
}

#[tokio::test]
async fn unknown_command_returns_error() {
    assert_eq!(roundtrip_text(b"bogus\r\n").await, "ERROR\r\n");
}

#[tokio::test]
async fn bad_data_chunk_is_reported() {
    let output = roundtrip_text(b"set k 0 0 3\r\nabcd\r\n").await;
    assert_eq!(output, "CLIENT_ERROR bad data chunk\r\n");
}

#[tokio::test]
async fn version_and_quit() {
    let output = roundtrip_text(b"version\r\nquit\r\nget foo\r\n").await;
    assert_eq!(output, format!("VERSION {VERSION}\r\n"));
}

#[tokio::test]
async fn stats_reports_the_basics() {
    let output = roundtrip_text(b"stats\r\n").await;
    assert!(output.contains("STAT version "));
    assert!(output.contains("STAT limit_maxbytes "));
    assert!(output.ends_with("END\r\n"));

    let settings = roundtrip_text(b"stats settings\r\n").await;
    assert!(settings.contains("STAT maxbytes "));
    assert!(settings.contains("STAT shards 4"));
    assert!(settings.ends_with("END\r\n"));
}

#[tokio::test]
async fn delayed_flush_clears_after_the_delay() {
    let server = Server::new(Config::default());
    let stored = server.execute_text(Request {
        command: Command::Storage {
            op: StorageOp::Set,
            key: Bytes::from_static(b"k"),
            flags: 0,
            exptime: 0,
            value: Bytes::from_static(b"v"),
        },
        noreply: false,
    });
    assert_eq!(stored.bytes, b"STORED\r\n");

    let flushed = server.execute_text(Request {
        command: Command::FlushAll { delay: Some(1) },
        noreply: false,
    });
    assert_eq!(flushed.bytes, b"OK\r\n");
    assert!(server.store().get(b"k").is_some());

    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(server.store().get(b"k").is_none());
}

// --------------------------------------------------------------------------
// binary protocol
// --------------------------------------------------------------------------

#[derive(Debug)]
struct Frame {
    opcode: u8,
    status: u16,
    opaque: u32,
    cas: u64,
    extras: Vec<u8>,
    key: Vec<u8>,
    value: Vec<u8>,
}

fn binary_request(
    opcode: u8,
    extras: &[u8],
    key: &[u8],
    value: &[u8],
    opaque: u32,
    cas: u64,
) -> Vec<u8> {
    let body_len = extras.len() + key.len() + value.len();
    let mut out = vec![0x80, opcode];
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

fn parse_frames(bytes: &[u8]) -> Vec<Frame> {
    let mut frames = Vec::new();
    let mut offset = 0;
    while offset + 24 <= bytes.len() {
        let header = &bytes[offset..offset + 24];
        assert_eq!(header[0], 0x81, "response magic");
        let key_len = usize::from(u16::from_be_bytes([header[2], header[3]]));
        let extras_len = usize::from(header[4]);
        let status = u16::from_be_bytes([header[6], header[7]]);
        let body_len = u32::from_be_bytes([header[8], header[9], header[10], header[11]]) as usize;
        let opaque = u32::from_be_bytes([header[12], header[13], header[14], header[15]]);
        let cas = u64::from_be_bytes(header[16..24].try_into().unwrap());
        let body = &bytes[offset + 24..offset + 24 + body_len];
        frames.push(Frame {
            opcode: header[1],
            status,
            opaque,
            cas,
            extras: body[..extras_len].to_vec(),
            key: body[extras_len..extras_len + key_len].to_vec(),
            value: body[extras_len + key_len..].to_vec(),
        });
        offset += 24 + body_len;
    }
    assert_eq!(offset, bytes.len(), "trailing bytes");
    frames
}

#[tokio::test]
async fn binary_set_and_get() {
    let mut input = binary_request(opcode::SET, &[0, 0, 0, 7, 0, 0, 0, 0], b"foo", b"bar", 1, 0);
    input.extend(binary_request(opcode::GET, &[], b"foo", &[], 2, 0));

    let frames = parse_frames(&roundtrip(&input).await);
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].status, status::NO_ERROR);
    assert_eq!(frames[0].opaque, 1);
    assert!(frames[0].cas > 0);
    assert_eq!(frames[1].status, status::NO_ERROR);
    assert_eq!(frames[1].opaque, 2);
    assert_eq!(frames[1].extras, vec![0, 0, 0, 7]);
    assert_eq!(frames[1].value, b"bar".to_vec());
}

#[tokio::test]
async fn binary_get_miss() {
    let frames =
        parse_frames(&roundtrip(&binary_request(opcode::GET, &[], b"missing", &[], 3, 0)).await);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].status, status::KEY_NOT_FOUND);
}

#[tokio::test]
async fn binary_quiet_get_miss_is_silent_until_noop() {
    let mut input = binary_request(opcode::GETQ, &[], b"missing", &[], 4, 0);
    input.extend(binary_request(opcode::NOOP, &[], &[], &[], 5, 0));
    let frames = parse_frames(&roundtrip(&input).await);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].opcode, opcode::NOOP);
    assert_eq!(frames[0].opaque, 5);
}

#[tokio::test]
async fn binary_increment_creates_the_initial_value() {
    let extras = [
        0, 0, 0, 0, 0, 0, 0, 1, // delta = 1
        0, 0, 0, 0, 0, 0, 0, 5, // initial = 5
        0, 0, 0, 0, // expiration = 0
    ];
    let mut input = binary_request(opcode::INCREMENT, &extras, b"counter", &[], 6, 0);
    input.extend(binary_request(opcode::GET, &[], b"counter", &[], 7, 0));

    let frames = parse_frames(&roundtrip(&input).await);
    assert_eq!(frames[0].value, 5_u64.to_be_bytes().to_vec());
    assert_eq!(frames[1].value, b"5".to_vec());
}

#[tokio::test]
async fn binary_cas_conflict() {
    let mut input = binary_request(opcode::SET, &[0, 0, 0, 0, 0, 0, 0, 0], b"k", b"v", 1, 0);
    input.extend(binary_request(
        opcode::SET,
        &[0, 0, 0, 0, 0, 0, 0, 0],
        b"k",
        b"v2",
        2,
        999,
    ));
    let frames = parse_frames(&roundtrip(&input).await);
    assert_eq!(frames[0].status, status::NO_ERROR);
    assert_eq!(frames[1].status, status::KEY_EXISTS);
}

#[tokio::test]
async fn binary_append_prepend() {
    let mut input = binary_request(opcode::SET, &[0, 0, 0, 0, 0, 0, 0, 0], b"k", b"mid", 1, 0);
    input.extend(binary_request(opcode::APPEND, &[], b"k", b"-x", 2, 0));
    input.extend(binary_request(opcode::PREPEND, &[], b"k", b"a-", 3, 0));
    input.extend(binary_request(opcode::GET, &[], b"k", &[], 4, 0));
    let frames = parse_frames(&roundtrip(&input).await);
    assert_eq!(frames[3].value, b"a-mid-x".to_vec());
}

#[tokio::test]
async fn binary_touch_and_gat() {
    let mut input = binary_request(opcode::SET, &[0, 0, 0, 0, 0, 0, 0, 0], b"k", b"v", 1, 0);
    input.extend(binary_request(
        opcode::TOUCH,
        &[0, 0, 0, 30],
        b"k",
        &[],
        2,
        0,
    ));
    input.extend(binary_request(opcode::GAT, &[0, 0, 0, 30], b"k", &[], 3, 0));
    input.extend(binary_request(
        opcode::TOUCH,
        &[0, 0, 0, 30],
        b"missing",
        &[],
        4,
        0,
    ));
    let frames = parse_frames(&roundtrip(&input).await);
    assert_eq!(frames[1].status, status::NO_ERROR);
    assert_eq!(frames[2].value, b"v".to_vec());
    assert_eq!(frames[3].status, status::KEY_NOT_FOUND);
}

#[tokio::test]
async fn binary_version() {
    let frames =
        parse_frames(&roundtrip(&binary_request(opcode::VERSION, &[], &[], &[], 8, 0)).await);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].value, VERSION.as_bytes().to_vec());
}

#[tokio::test]
async fn binary_stats_ends_with_a_terminator() {
    let frames = parse_frames(&roundtrip(&binary_request(opcode::STAT, &[], &[], &[], 9, 0)).await);
    assert!(frames.len() > 5);
    assert!(frames.iter().any(|frame| frame.key == b"version".to_vec()));
    let last = frames.last().unwrap();
    assert!(last.key.is_empty());
    assert!(last.value.is_empty());
}
