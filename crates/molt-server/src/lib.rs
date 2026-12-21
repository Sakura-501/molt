//! TCP front end for Molt.
//!
//! The server owns a [`Store`] behind a mutex (sharding arrives with the
//! concurrency milestone), parses requests with [`TextParser`] and renders
//! memcached text-protocol responses.

#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use molt_core::{ArithmeticError, Store};
use molt_protocol::{Command, ProtocolError, Request, StorageOp, TextParser};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// memcached treats exptime values above 30 days as absolute UNIX timestamps.
const THIRTY_DAYS: u32 = 60 * 60 * 24 * 30;

#[derive(Debug, Default)]
struct Counters {
    cmd_get: AtomicU64,
    cmd_set: AtomicU64,
    cmd_touch: AtomicU64,
    connections: AtomicU64,
}

/// Shared server state.
#[derive(Debug)]
pub struct Server {
    store: Mutex<Store>,
    counters: Counters,
}

impl Server {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            store: Mutex::new(Store::new(max_bytes)),
            counters: Counters::default(),
        }
    }

    pub fn connections(&self) -> u64 {
        self.counters.connections.load(Ordering::Relaxed)
    }

    /// Execute one request and render the response.
    pub fn execute(&self, request: Request) -> Response {
        let Request { command, noreply } = request;
        let mut out = Vec::new();
        let mut close = false;

        match command {
            Command::Get { keys } => {
                self.counters.cmd_get.fetch_add(1, Ordering::Relaxed);
                let mut store = self.lock();
                for key in keys {
                    if let Some(item) = store.get(&key) {
                        write_value_header(&mut out, &key, item.flags, item.value.len(), None);
                        out.extend_from_slice(&item.value);
                        out.extend_from_slice(b"\r\n");
                    }
                }
                out.extend_from_slice(b"END\r\n");
            }
            Command::Gets { keys } => {
                self.counters.cmd_get.fetch_add(1, Ordering::Relaxed);
                let mut store = self.lock();
                for key in keys {
                    if let Some(item) = store.get(&key) {
                        write_value_header(
                            &mut out,
                            &key,
                            item.flags,
                            item.value.len(),
                            Some(item.cas),
                        );
                        out.extend_from_slice(&item.value);
                        out.extend_from_slice(b"\r\n");
                    }
                }
                out.extend_from_slice(b"END\r\n");
            }
            Command::Storage {
                op,
                key,
                flags,
                exptime,
                value,
            } => {
                self.counters.cmd_set.fetch_add(1, Ordering::Relaxed);
                let ttl = deadline_from_exptime(exptime);
                let stored = {
                    let mut store = self.lock();
                    match op {
                        StorageOp::Set => store.set(&key, value, flags, ttl),
                        StorageOp::Add => store.add(&key, value, flags, ttl),
                        StorageOp::Replace => store.replace(&key, value, flags, ttl),
                        StorageOp::Append => store.append(&key, &value),
                        StorageOp::Prepend => store.prepend(&key, &value),
                    }
                };
                out.extend_from_slice(if stored {
                    b"STORED\r\n"
                } else {
                    b"NOT_STORED\r\n"
                });
            }
            Command::Delete { key } => {
                let deleted = self.lock().delete(&key);
                out.extend_from_slice(if deleted {
                    b"DELETED\r\n"
                } else {
                    b"NOT_FOUND\r\n"
                });
            }
            Command::Incr { key, delta } => {
                self.arithmetic_response(&key, delta, true, &mut out);
            }
            Command::Decr { key, delta } => {
                self.arithmetic_response(&key, delta, false, &mut out);
            }
            Command::Touch { key, exptime } => {
                self.counters.cmd_touch.fetch_add(1, Ordering::Relaxed);
                let touched = self.lock().touch(&key, deadline_from_exptime(exptime));
                out.extend_from_slice(if touched {
                    b"TOUCHED\r\n"
                } else {
                    b"NOT_FOUND\r\n"
                });
            }
            Command::Stats { arg: _ } => {
                self.write_stats(&mut out);
            }
            Command::Version => {
                out.extend_from_slice(format!("VERSION {VERSION}\r\n").as_bytes());
            }
            Command::Quit => close = true,
            Command::FlushAll { delay } => {
                if delay.is_some() {
                    out.extend_from_slice(
                        b"CLIENT_ERROR delayed flush_all is not implemented yet\r\n",
                    );
                } else {
                    self.lock().flush_all();
                    out.extend_from_slice(b"OK\r\n");
                }
            }
        }

        if noreply {
            out.clear();
        }
        Response { bytes: out, close }
    }

    fn arithmetic_response(&self, key: &[u8], delta: u64, increment: bool, out: &mut Vec<u8>) {
        let result = if increment {
            self.lock().incr(key, delta)
        } else {
            self.lock().decr(key, delta)
        };
        match result {
            Ok(Some(value)) => out.extend_from_slice(format!("{value}\r\n").as_bytes()),
            Ok(None) => out.extend_from_slice(b"NOT_FOUND\r\n"),
            Err(ArithmeticError::NonNumeric) => out.extend_from_slice(
                b"CLIENT_ERROR cannot increment or decrement non-numeric value\r\n",
            ),
        }
    }

    fn write_stats(&self, out: &mut Vec<u8>) {
        let stats = self.lock().stats();
        let mut text = String::new();
        text.push_str(&format!("STAT pid {}\r\n", std::process::id()));
        text.push_str(&format!("STAT version {VERSION}\r\n"));
        text.push_str(&format!("STAT curr_items {}\r\n", stats.curr_items));
        text.push_str(&format!("STAT total_items {}\r\n", stats.total_items));
        text.push_str(&format!("STAT bytes {}\r\n", stats.bytes));
        text.push_str(&format!("STAT get_hits {}\r\n", stats.get_hits));
        text.push_str(&format!("STAT get_misses {}\r\n", stats.get_misses));
        text.push_str(&format!("STAT evictions {}\r\n", stats.evictions));
        text.push_str(&format!("STAT expired {}\r\n", stats.expired));
        text.push_str(&format!(
            "STAT cmd_get {}\r\n",
            self.counters.cmd_get.load(Ordering::Relaxed)
        ));
        text.push_str(&format!(
            "STAT cmd_set {}\r\n",
            self.counters.cmd_set.load(Ordering::Relaxed)
        ));
        text.push_str(&format!(
            "STAT cmd_touch {}\r\n",
            self.counters.cmd_touch.load(Ordering::Relaxed)
        ));
        text.push_str(&format!(
            "STAT curr_connections {}\r\n",
            self.counters.connections.load(Ordering::Relaxed)
        ));
        text.push_str(&format!(
            "STAT threads {}\r\n",
            std::thread::available_parallelism()
                .map(|count| count.get())
                .unwrap_or(1)
        ));
        text.push_str("END\r\n");
        out.extend_from_slice(text.as_bytes());
    }

    fn lock(&self) -> MutexGuard<'_, Store> {
        self.store.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The rendered response for one request.
#[derive(Debug, Default)]
pub struct Response {
    pub bytes: Vec<u8>,
    pub close: bool,
}

/// Accept connections forever.
pub async fn run(addr: SocketAddr, max_bytes: usize) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    let server = Arc::new(Server::new(max_bytes));
    tracing::info!(%addr, max_bytes, "molt listening");

    loop {
        let (socket, peer) = listener.accept().await?;
        server.counters.connections.fetch_add(1, Ordering::Relaxed);
        let server = Arc::clone(&server);
        tokio::spawn(async move {
            if let Err(error) = handle_connection(socket, server).await {
                tracing::debug!(%peer, %error, "connection closed with error");
            }
        });
    }
}

/// Serve one connection until the peer disconnects or sends `quit`.
pub async fn handle_connection<S>(stream: S, server: Arc<Server>) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let mut parser = TextParser::new();
    let mut buffer = [0_u8; 8 * 1024];

    loop {
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            return Ok(());
        }
        parser.feed(&buffer[..read]);

        loop {
            match parser.next_request() {
                Ok(Some(request)) => {
                    let response = server.execute(request);
                    if !response.bytes.is_empty() {
                        writer.write_all(&response.bytes).await?;
                    }
                    if response.close {
                        return Ok(());
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    writer.write_all(&error_response(&error)).await?;
                }
            }
        }
    }
}

fn error_response(error: &ProtocolError) -> Vec<u8> {
    match error {
        ProtocolError::UnknownCommand => b"ERROR\r\n".to_vec(),
        ProtocolError::ValueTooLarge => format!("SERVER_ERROR {error}\r\n").into_bytes(),
        _ => format!("CLIENT_ERROR {error}\r\n").into_bytes(),
    }
}

fn write_value_header(out: &mut Vec<u8>, key: &[u8], flags: u32, len: usize, cas: Option<u64>) {
    out.extend_from_slice(b"VALUE ");
    out.extend_from_slice(key);
    out.extend_from_slice(format!(" {flags} {len}").as_bytes());
    if let Some(cas) = cas {
        out.extend_from_slice(format!(" {cas}").as_bytes());
    }
    out.extend_from_slice(b"\r\n");
}

/// Translate memcached's `exptime` semantics into a relative TTL.
///
/// `0` means "never expire"; values up to 30 days are relative seconds;
/// larger values are absolute UNIX timestamps. A timestamp in the past maps
/// to a zero TTL, i.e. the item expires immediately.
fn deadline_from_exptime(exptime: u32) -> Option<Duration> {
    if exptime == 0 {
        return None;
    }
    if exptime <= THIRTY_DAYS {
        return Some(Duration::from_secs(u64::from(exptime)));
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    Some(Duration::from_secs(u64::from(exptime).saturating_sub(now)))
}
