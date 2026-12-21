use std::sync::Arc;

use molt_server::{Server, VERSION, handle_connection};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn roundtrip(input: &[u8]) -> String {
    let (mut client, server_side) = tokio::io::duplex(64 * 1024);
    let server = Arc::new(Server::new(1024 * 1024));
    let handle = tokio::spawn(handle_connection(server_side, server));

    client.write_all(input).await.unwrap();
    client.shutdown().await.unwrap();

    let mut output = Vec::new();
    client.read_to_end(&mut output).await.unwrap();
    handle.await.unwrap().unwrap();

    String::from_utf8(output).unwrap()
}

#[tokio::test]
async fn set_and_get() {
    let output = roundtrip(b"set foo 7 0 3\r\nbar\r\nget foo\r\n").await;
    assert_eq!(output, "STORED\r\nVALUE foo 7 3\r\nbar\r\nEND\r\n");
}

#[tokio::test]
async fn gets_returns_cas() {
    let output = roundtrip(b"set k 0 0 1\r\nv\r\ngets k\r\n").await;
    assert_eq!(output, "STORED\r\nVALUE k 0 1 1\r\nv\r\nEND\r\n");
}

#[tokio::test]
async fn noreply_suppresses_response() {
    let output = roundtrip(b"set foo 0 0 3 noreply\r\nbar\r\nget foo\r\n").await;
    assert_eq!(output, "VALUE foo 0 3\r\nbar\r\nEND\r\n");
}

#[tokio::test]
async fn delete_and_arithmetic() {
    let output =
        roundtrip(b"set n 0 0 2\r\n10\r\nincr n 5\r\ndecr n 3\r\ndelete n\r\nget n\r\n").await;
    assert_eq!(output, "STORED\r\n15\r\n12\r\nDELETED\r\nEND\r\n");
}

#[tokio::test]
async fn add_replace_semantics() {
    let output =
        roundtrip(b"add k 0 0 1\r\na\r\nadd k 0 0 1\r\nb\r\nreplace k 0 0 1\r\nc\r\nget k\r\n")
            .await;
    assert_eq!(
        output,
        "STORED\r\nNOT_STORED\r\nSTORED\r\nVALUE k 0 1\r\nc\r\nEND\r\n"
    );
}

#[tokio::test]
async fn unknown_command_returns_error() {
    let output = roundtrip(b"bogus\r\n").await;
    assert_eq!(output, "ERROR\r\n");
}

#[tokio::test]
async fn bad_data_chunk_is_reported() {
    let output = roundtrip(b"set k 0 0 3\r\nabcd\r\n").await;
    assert_eq!(output, "CLIENT_ERROR bad data chunk\r\n");
}

#[tokio::test]
async fn version_and_quit() {
    let output = roundtrip(b"version\r\nquit\r\nget foo\r\n").await;
    assert_eq!(output, format!("VERSION {VERSION}\r\n"));
}

#[tokio::test]
async fn stats_reports_the_basics() {
    let output = roundtrip(b"stats\r\n").await;
    assert!(output.contains("STAT version "));
    assert!(output.ends_with("END\r\n"));
}
