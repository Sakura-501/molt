//! TCP front end for Molt.
//!
//! One connection speaks either the text or the binary memcached protocol,
//! detected from the first byte. Requests are parsed incrementally, executed
//! against a [`ShardedStore`] and rendered back to the socket.

#![forbid(unsafe_code)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use molt_core::{ArithmeticError, CasResult, Item, ShardedStore};
use molt_protocol::binary::{self, BinaryParser, BinaryRequest, BinaryResponse, opcode, status};
use molt_protocol::{Command, MAX_KEY_LEN, ProtocolError, Request, StorageOp, TextParser};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

pub mod config;
pub use config::{Config, ConfigError, HELP, ParseOutcome};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// memcached treats exptime values above 30 days as absolute UNIX timestamps.
const THIRTY_DAYS: u32 = 60 * 60 * 24 * 30;

#[derive(Debug, Default)]
struct Counters {
    cmd_get: AtomicU64,
    cmd_set: AtomicU64,
    cmd_touch: AtomicU64,
    cmd_flush: AtomicU64,
    total_connections: AtomicU64,
    closed_connections: AtomicU64,
    rejected_connections: AtomicU64,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
}

/// Shared server state.
#[derive(Debug)]
pub struct Server {
    store: Arc<ShardedStore>,
    counters: Counters,
    started: Instant,
    config: Config,
}

impl Server {
    pub fn new(config: Config) -> Self {
        let store = Arc::new(ShardedStore::new(
            config.shards,
            config.max_bytes,
            config.evictions,
        ));
        Self {
            store,
            counters: Counters::default(),
            started: Instant::now(),
            config,
        }
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn store(&self) -> &ShardedStore {
        &self.store
    }

    // ------------------------------------------------------------------
    // text protocol
    // ------------------------------------------------------------------

    /// Execute one text-protocol request and render the response.
    pub fn execute_text(&self, request: Request) -> Response {
        let Request { command, noreply } = request;
        let mut out = Vec::new();
        let mut close = false;

        match command {
            Command::Get { keys } => {
                self.counters.cmd_get.fetch_add(1, Ordering::Relaxed);
                for (key, item) in keys.iter().zip(self.store.get_many(&keys)) {
                    if let Some(item) = item {
                        write_value_header(&mut out, key, item.flags, item.value.len(), None);
                        out.extend_from_slice(&item.value);
                        out.extend_from_slice(b"\r\n");
                    }
                }
                out.extend_from_slice(b"END\r\n");
            }
            Command::Gets { keys } => {
                self.counters.cmd_get.fetch_add(1, Ordering::Relaxed);
                for (key, item) in keys.iter().zip(self.store.get_many(&keys)) {
                    if let Some(item) = item {
                        write_value_header(
                            &mut out,
                            key,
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
                let stored = match op {
                    StorageOp::Set => self.store.set(&key, value, flags, ttl),
                    StorageOp::Add => self.store.add(&key, value, flags, ttl),
                    StorageOp::Replace => self.store.replace(&key, value, flags, ttl),
                    StorageOp::Append => self.store.append(&key, &value),
                    StorageOp::Prepend => self.store.prepend(&key, &value),
                };
                out.extend_from_slice(if stored.is_some() {
                    b"STORED\r\n"
                } else {
                    b"NOT_STORED\r\n"
                });
            }
            Command::Cas {
                key,
                flags,
                exptime,
                value,
                cas,
            } => {
                self.counters.cmd_set.fetch_add(1, Ordering::Relaxed);
                let ttl = deadline_from_exptime(exptime);
                match self.store.cas(&key, value, flags, ttl, cas) {
                    CasResult::Stored(_) => out.extend_from_slice(b"STORED\r\n"),
                    CasResult::Exists => out.extend_from_slice(b"EXISTS\r\n"),
                    CasResult::NotFound => out.extend_from_slice(b"NOT_FOUND\r\n"),
                    CasResult::NotStored => out.extend_from_slice(b"NOT_STORED\r\n"),
                }
            }
            Command::Delete { key } => {
                let deleted = self.store.delete(&key);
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
                let touched = self.store.touch(&key, deadline_from_exptime(exptime));
                out.extend_from_slice(if touched {
                    b"TOUCHED\r\n"
                } else {
                    b"NOT_FOUND\r\n"
                });
            }
            Command::Verbosity { level: _ } => {
                out.extend_from_slice(b"OK\r\n");
            }
            Command::Stats { arg } => {
                self.write_text_stats(&mut out, arg.as_deref());
            }
            Command::Version => {
                out.extend_from_slice(format!("VERSION {VERSION}\r\n").as_bytes());
            }
            Command::Quit => close = true,
            Command::FlushAll { delay } => {
                self.counters.cmd_flush.fetch_add(1, Ordering::Relaxed);
                self.schedule_flush(delay);
                out.extend_from_slice(b"OK\r\n");
            }
        }

        if noreply {
            out.clear();
        }
        Response { bytes: out, close }
    }

    fn arithmetic_response(&self, key: &[u8], delta: u64, increment: bool, out: &mut Vec<u8>) {
        let result = if increment {
            self.store.incr(key, delta)
        } else {
            self.store.decr(key, delta)
        };
        match result {
            Ok(Some(value)) => out.extend_from_slice(format!("{value}\r\n").as_bytes()),
            Ok(None) => out.extend_from_slice(b"NOT_FOUND\r\n"),
            Err(ArithmeticError::NonNumeric) => out.extend_from_slice(
                b"CLIENT_ERROR cannot increment or decrement non-numeric value\r\n",
            ),
        }
    }

    fn schedule_flush(&self, delay: Option<u32>) {
        match delay {
            None | Some(0) => self.store.flush_all(),
            Some(seconds) => {
                let store = Arc::clone(&self.store);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(u64::from(seconds))).await;
                    store.flush_all();
                });
            }
        }
    }

    fn write_text_stats(&self, out: &mut Vec<u8>, arg: Option<&[u8]>) {
        let pairs = match arg {
            None => self.general_stats(),
            Some(arg) if arg == &b"settings"[..] => self.settings_stats(),
            Some(_) => Vec::new(),
        };
        for (key, value) in pairs {
            out.extend_from_slice(format!("STAT {key} {value}\r\n").as_bytes());
        }
        out.extend_from_slice(b"END\r\n");
    }

    fn general_stats(&self) -> Vec<(String, String)> {
        let stats = self.store.stats();
        let total = self.counters.total_connections.load(Ordering::Relaxed);
        let closed = self.counters.closed_connections.load(Ordering::Relaxed);
        vec![
            ("pid".to_owned(), std::process::id().to_string()),
            (
                "uptime".to_owned(),
                self.started.elapsed().as_secs().to_string(),
            ),
            ("time".to_owned(), unix_now().to_string()),
            ("version".to_owned(), VERSION.to_owned()),
            ("curr_items".to_owned(), stats.curr_items.to_string()),
            ("total_items".to_owned(), stats.total_items.to_string()),
            ("bytes".to_owned(), stats.bytes.to_string()),
            (
                "curr_connections".to_owned(),
                total.saturating_sub(closed).to_string(),
            ),
            ("total_connections".to_owned(), total.to_string()),
            (
                "rejected_connections".to_owned(),
                self.counters
                    .rejected_connections
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            (
                "cmd_get".to_owned(),
                self.counters.cmd_get.load(Ordering::Relaxed).to_string(),
            ),
            (
                "cmd_set".to_owned(),
                self.counters.cmd_set.load(Ordering::Relaxed).to_string(),
            ),
            (
                "cmd_touch".to_owned(),
                self.counters.cmd_touch.load(Ordering::Relaxed).to_string(),
            ),
            (
                "cmd_flush".to_owned(),
                self.counters.cmd_flush.load(Ordering::Relaxed).to_string(),
            ),
            ("get_hits".to_owned(), stats.get_hits.to_string()),
            ("get_misses".to_owned(), stats.get_misses.to_string()),
            ("evictions".to_owned(), stats.evictions.to_string()),
            ("expired".to_owned(), stats.expired.to_string()),
            (
                "bytes_read".to_owned(),
                self.counters.bytes_read.load(Ordering::Relaxed).to_string(),
            ),
            (
                "bytes_written".to_owned(),
                self.counters
                    .bytes_written
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            (
                "limit_maxbytes".to_owned(),
                self.config.max_bytes.to_string(),
            ),
            ("threads".to_owned(), self.thread_count().to_string()),
            ("accepting_conns".to_owned(), "1".to_owned()),
            ("listen_disabled_num".to_owned(), "0".to_owned()),
        ]
    }

    fn settings_stats(&self) -> Vec<(String, String)> {
        vec![
            ("maxbytes".to_owned(), self.config.max_bytes.to_string()),
            (
                "maxconns".to_owned(),
                self.config.max_connections.to_string(),
            ),
            ("tcpport".to_owned(), self.config.listen.port().to_string()),
            ("inter".to_owned(), self.config.listen.ip().to_string()),
            (
                "evictions".to_owned(),
                if self.config.evictions { "on" } else { "off" }.to_owned(),
            ),
            ("num_threads".to_owned(), self.thread_count().to_string()),
            ("shards".to_owned(), self.store.shards().to_string()),
            (
                "idle_timeout".to_owned(),
                self.config
                    .idle_timeout
                    .map_or(0, |timeout| timeout.as_secs())
                    .to_string(),
            ),
            (
                "item_size_max".to_owned(),
                self.config.max_item_size.to_string(),
            ),
        ]
    }

    fn thread_count(&self) -> usize {
        self.config.worker_threads.unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|count| count.get())
                .unwrap_or(1)
        })
    }

    // ------------------------------------------------------------------
    // binary protocol
    // ------------------------------------------------------------------

    /// Execute one binary-protocol request.
    pub fn execute_binary(&self, request: BinaryRequest) -> BinaryOutcome {
        if request.key.len() > MAX_KEY_LEN {
            return BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::INVALID_ARGUMENTS,
            ));
        }
        if request.value.len() > self.config.max_item_size {
            return BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::VALUE_TOO_LARGE,
            ));
        }

        match request.opcode {
            opcode::GET | opcode::GETK | opcode::GETQ | opcode::GETKQ => self.binary_get(&request),
            opcode::SET
            | opcode::ADD
            | opcode::REPLACE
            | opcode::SETQ
            | opcode::ADDQ
            | opcode::REPLACEQ => self.binary_storage(&request),
            opcode::APPEND | opcode::PREPEND | opcode::APPENDQ | opcode::PREPENDQ => {
                self.binary_concat(&request)
            }
            opcode::DELETE | opcode::DELETEQ => self.binary_delete(&request),
            opcode::INCREMENT | opcode::DECREMENT | opcode::INCREMENTQ | opcode::DECREMENTQ => {
                self.binary_arithmetic(&request)
            }
            opcode::QUIT => BinaryOutcome {
                responses: vec![BinaryResponse::new(request.opcode, request.opaque)],
                close: true,
            },
            opcode::QUITQ => BinaryOutcome {
                responses: Vec::new(),
                close: true,
            },
            opcode::FLUSH | opcode::FLUSHQ => self.binary_flush(&request),
            opcode::NOOP => BinaryOutcome::one(BinaryResponse::new(request.opcode, request.opaque)),
            opcode::VERSION => BinaryOutcome::one(
                BinaryResponse::new(request.opcode, request.opaque)
                    .with_value(Bytes::from_static(VERSION.as_bytes())),
            ),
            opcode::STAT => self.binary_stat(&request),
            opcode::TOUCH => self.binary_touch(&request),
            opcode::GAT | opcode::GATQ => self.binary_gat(&request),
            _ => BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::UNKNOWN_COMMAND,
            )),
        }
    }

    fn binary_get(&self, request: &BinaryRequest) -> BinaryOutcome {
        let include_key = matches!(request.opcode, opcode::GETK | opcode::GETKQ);
        let quiet = matches!(request.opcode, opcode::GETQ | opcode::GETKQ);
        match self.store.get(&request.key) {
            Some(item) => BinaryOutcome::one(value_response(request, &item, include_key)),
            None if quiet => BinaryOutcome::none(),
            None => BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::KEY_NOT_FOUND,
            )),
        }
    }

    fn binary_storage(&self, request: &BinaryRequest) -> BinaryOutcome {
        let quiet = matches!(
            request.opcode,
            opcode::SETQ | opcode::ADDQ | opcode::REPLACEQ
        );
        let Some((flags, exptime)) = parse_storage_extras(&request.extras) else {
            return BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::INVALID_ARGUMENTS,
            ));
        };
        let ttl = deadline_from_exptime(exptime);
        let value = request.value.clone();

        let result = if request.cas != 0 {
            self.store.cas(&request.key, value, flags, ttl, request.cas)
        } else if matches!(request.opcode, opcode::SET | opcode::SETQ) {
            match self.store.set(&request.key, value, flags, ttl) {
                Some(cas) => CasResult::Stored(cas),
                None => CasResult::NotStored,
            }
        } else if matches!(request.opcode, opcode::ADD | opcode::ADDQ) {
            match self.store.add(&request.key, value, flags, ttl) {
                Some(cas) => CasResult::Stored(cas),
                None if self.store.contains(&request.key) => CasResult::Exists,
                None => CasResult::NotStored,
            }
        } else {
            match self.store.replace(&request.key, value, flags, ttl) {
                Some(cas) => CasResult::Stored(cas),
                None if !self.store.contains(&request.key) => CasResult::NotFound,
                None => CasResult::NotStored,
            }
        };

        match result {
            CasResult::Stored(_) if quiet => BinaryOutcome::none(),
            CasResult::Stored(cas) => BinaryOutcome::one(
                BinaryResponse::new(request.opcode, request.opaque).with_cas(cas),
            ),
            CasResult::Exists => BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::KEY_EXISTS,
            )),
            CasResult::NotFound => BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::KEY_NOT_FOUND,
            )),
            CasResult::NotStored => BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::OUT_OF_MEMORY,
            )),
        }
    }

    fn binary_concat(&self, request: &BinaryRequest) -> BinaryOutcome {
        let quiet = matches!(request.opcode, opcode::APPENDQ | opcode::PREPENDQ);
        let result = if matches!(request.opcode, opcode::APPEND | opcode::APPENDQ) {
            self.store.append(&request.key, &request.value)
        } else {
            self.store.prepend(&request.key, &request.value)
        };
        match result {
            Some(_) if quiet => BinaryOutcome::none(),
            Some(cas) => BinaryOutcome::one(
                BinaryResponse::new(request.opcode, request.opaque).with_cas(cas),
            ),
            None => BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::KEY_NOT_FOUND,
            )),
        }
    }

    fn binary_delete(&self, request: &BinaryRequest) -> BinaryOutcome {
        let quiet = request.opcode == opcode::DELETEQ;
        if self.store.delete(&request.key) {
            if quiet {
                BinaryOutcome::none()
            } else {
                BinaryOutcome::one(BinaryResponse::new(request.opcode, request.opaque))
            }
        } else {
            BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::KEY_NOT_FOUND,
            ))
        }
    }

    fn binary_arithmetic(&self, request: &BinaryRequest) -> BinaryOutcome {
        let quiet = matches!(request.opcode, opcode::INCREMENTQ | opcode::DECREMENTQ);
        let increment = matches!(request.opcode, opcode::INCREMENT | opcode::INCREMENTQ);
        let Some((delta, initial, expiration)) = parse_arithmetic_extras(&request.extras) else {
            return BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::INVALID_ARGUMENTS,
            ));
        };

        let result = if increment {
            self.store.incr(&request.key, delta)
        } else {
            self.store.decr(&request.key, delta)
        };

        match result {
            Ok(Some(_)) if quiet => BinaryOutcome::none(),
            Ok(Some(value)) => BinaryOutcome::one(
                BinaryResponse::new(request.opcode, request.opaque)
                    .with_value(Bytes::copy_from_slice(&value.to_be_bytes())),
            ),
            Ok(None) if expiration == u32::MAX => BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::KEY_NOT_FOUND,
            )),
            Ok(None) => {
                let ttl = deadline_from_exptime(expiration);
                match self
                    .store
                    .set(&request.key, Bytes::from(initial.to_string()), 0, ttl)
                {
                    Some(_) if quiet => BinaryOutcome::none(),
                    Some(_) => BinaryOutcome::one(
                        BinaryResponse::new(request.opcode, request.opaque)
                            .with_value(Bytes::copy_from_slice(&initial.to_be_bytes())),
                    ),
                    None => BinaryOutcome::one(BinaryResponse::error(
                        request.opcode,
                        request.opaque,
                        status::OUT_OF_MEMORY,
                    )),
                }
            }
            Err(ArithmeticError::NonNumeric) => BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::NON_NUMERIC,
            )),
        }
    }

    fn binary_flush(&self, request: &BinaryRequest) -> BinaryOutcome {
        let delay = match request.extras.len() {
            0 => Some(0),
            4 => Some(u32::from_be_bytes([
                request.extras[0],
                request.extras[1],
                request.extras[2],
                request.extras[3],
            ])),
            _ => {
                return BinaryOutcome::one(BinaryResponse::error(
                    request.opcode,
                    request.opaque,
                    status::INVALID_ARGUMENTS,
                ));
            }
        };
        self.counters.cmd_flush.fetch_add(1, Ordering::Relaxed);
        self.schedule_flush(delay);
        if request.opcode == opcode::FLUSHQ {
            BinaryOutcome::none()
        } else {
            BinaryOutcome::one(BinaryResponse::new(request.opcode, request.opaque))
        }
    }

    fn binary_stat(&self, request: &BinaryRequest) -> BinaryOutcome {
        let pairs = if request.key.is_empty() {
            self.general_stats()
        } else if request.key[..] == b"settings"[..] {
            self.settings_stats()
        } else {
            Vec::new()
        };
        let mut responses: Vec<BinaryResponse> = pairs
            .into_iter()
            .map(|(key, value)| {
                BinaryResponse::new(request.opcode, request.opaque)
                    .with_key(Bytes::from(key))
                    .with_value(Bytes::from(value))
            })
            .collect();
        responses.push(BinaryResponse::new(request.opcode, request.opaque));
        BinaryOutcome {
            responses,
            close: false,
        }
    }

    fn binary_touch(&self, request: &BinaryRequest) -> BinaryOutcome {
        let Some(exptime) = parse_exptime(&request.extras) else {
            return BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::INVALID_ARGUMENTS,
            ));
        };
        if self
            .store
            .touch(&request.key, deadline_from_exptime(exptime))
        {
            BinaryOutcome::one(BinaryResponse::new(request.opcode, request.opaque))
        } else {
            BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::KEY_NOT_FOUND,
            ))
        }
    }

    fn binary_gat(&self, request: &BinaryRequest) -> BinaryOutcome {
        let quiet = request.opcode == opcode::GATQ;
        let Some(exptime) = parse_exptime(&request.extras) else {
            return BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::INVALID_ARGUMENTS,
            ));
        };
        if !self
            .store
            .touch(&request.key, deadline_from_exptime(exptime))
        {
            return if quiet {
                BinaryOutcome::none()
            } else {
                BinaryOutcome::one(BinaryResponse::error(
                    request.opcode,
                    request.opaque,
                    status::KEY_NOT_FOUND,
                ))
            };
        }
        match self.store.get(&request.key) {
            Some(item) => BinaryOutcome::one(value_response(request, &item, false)),
            None => BinaryOutcome::one(BinaryResponse::error(
                request.opcode,
                request.opaque,
                status::KEY_NOT_FOUND,
            )),
        }
    }
}

/// The rendered response for one text request.
#[derive(Debug, Default)]
pub struct Response {
    pub bytes: Vec<u8>,
    pub close: bool,
}

/// Zero or more binary responses for one request (quiet commands may produce
/// none, `stat` produces many).
#[derive(Debug, Default)]
pub struct BinaryOutcome {
    pub responses: Vec<BinaryResponse>,
    pub close: bool,
}

impl BinaryOutcome {
    fn none() -> Self {
        Self::default()
    }

    fn one(response: BinaryResponse) -> Self {
        Self {
            responses: vec![response],
            close: false,
        }
    }
}

enum Mode {
    Undecided,
    Text(TextParser),
    Binary(BinaryParser),
}

/// Accept connections until a shutdown signal arrives.
pub async fn run(config: Config) -> std::io::Result<()> {
    let listener = TcpListener::bind(config.listen).await?;
    let semaphore = Arc::new(Semaphore::new(config.max_connections.max(1)));
    let server = Arc::new(Server::new(config.clone()));

    tracing::info!(
        addr = %config.listen,
        shards = server.store.shards(),
        limit = config.max_bytes,
        "molt listening"
    );
    if let Some(user) = &config.run_as {
        tracing::warn!(%user, "privilege dropping is not implemented");
    }

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("shutdown signal received");
                break;
            }
            accepted = listener.accept() => {
                let (socket, peer) = accepted?;
                server.counters.total_connections.fetch_add(1, Ordering::Relaxed);
                let permit = match Arc::clone(&semaphore).try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => {
                        server.counters.rejected_connections.fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(%peer, "connection rejected: limit reached");
                        continue;
                    }
                };
                let server = Arc::clone(&server);
                tokio::spawn(async move {
                    let _permit = permit;
                    let result = handle_connection(socket, Arc::clone(&server)).await;
                    server.counters.closed_connections.fetch_add(1, Ordering::Relaxed);
                    if let Err(error) = result {
                        tracing::debug!(%peer, %error, "connection closed with error");
                    }
                });
            }
        }
    }
    Ok(())
}

/// Serve one connection until the peer disconnects, idles out, or sends `quit`.
pub async fn handle_connection<S>(stream: S, server: Arc<Server>) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let mut mode = Mode::Undecided;
    let mut buffer = [0_u8; 16 * 1024];

    loop {
        let read = match server.config.idle_timeout {
            Some(timeout) => match tokio::time::timeout(timeout, reader.read(&mut buffer)).await {
                Ok(result) => result?,
                Err(_) => return Ok(()),
            },
            None => reader.read(&mut buffer).await?,
        };
        if read == 0 {
            return Ok(());
        }
        server
            .counters
            .bytes_read
            .fetch_add(read as u64, Ordering::Relaxed);

        if matches!(mode, Mode::Undecided) {
            mode = if buffer[0] == binary::REQUEST_MAGIC {
                Mode::Binary(BinaryParser::new())
            } else {
                Mode::Text(TextParser::with_max_value_len(server.config.max_item_size))
            };
        }

        match &mut mode {
            Mode::Text(parser) => {
                parser.feed(&buffer[..read]);
                loop {
                    match parser.next_request() {
                        Ok(Some(request)) => {
                            let response = server.execute_text(request);
                            if !response.bytes.is_empty() {
                                writer.write_all(&response.bytes).await?;
                                server
                                    .counters
                                    .bytes_written
                                    .fetch_add(response.bytes.len() as u64, Ordering::Relaxed);
                            }
                            if response.close {
                                return Ok(());
                            }
                        }
                        Ok(None) => break,
                        Err(error) => {
                            let bytes = error_response(&error);
                            writer.write_all(&bytes).await?;
                            server
                                .counters
                                .bytes_written
                                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                        }
                    }
                }
            }
            Mode::Binary(parser) => {
                parser.feed(&buffer[..read]);
                loop {
                    match parser.next_request() {
                        Ok(Some(request)) => {
                            let outcome = server.execute_binary(request);
                            for response in outcome.responses {
                                let bytes = response.to_bytes();
                                writer.write_all(&bytes).await?;
                                server
                                    .counters
                                    .bytes_written
                                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                            }
                            if outcome.close {
                                return Ok(());
                            }
                        }
                        Ok(None) => break,
                        Err(_) => return Ok(()),
                    }
                }
            }
            Mode::Undecided => {}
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

fn value_response(request: &BinaryRequest, item: &Item, include_key: bool) -> BinaryResponse {
    let mut response = BinaryResponse::new(request.opcode, request.opaque)
        .with_cas(item.cas)
        .with_extras(Bytes::copy_from_slice(&item.flags.to_be_bytes()))
        .with_value(item.value.clone());
    if include_key {
        response = response.with_key(request.key.clone());
    }
    response
}

fn parse_storage_extras(extras: &[u8]) -> Option<(u32, u32)> {
    if extras.len() != 8 {
        return None;
    }
    let flags = u32::from_be_bytes([extras[0], extras[1], extras[2], extras[3]]);
    let exptime = u32::from_be_bytes([extras[4], extras[5], extras[6], extras[7]]);
    Some((flags, exptime))
}

fn parse_arithmetic_extras(extras: &[u8]) -> Option<(u64, u64, u32)> {
    if extras.len() != 20 {
        return None;
    }
    let delta = u64::from_be_bytes(extras[0..8].try_into().ok()?);
    let initial = u64::from_be_bytes(extras[8..16].try_into().ok()?);
    let expiration = u32::from_be_bytes(extras[16..20].try_into().ok()?);
    Some((delta, initial, expiration))
}

fn parse_exptime(extras: &[u8]) -> Option<u32> {
    if extras.len() != 4 {
        return None;
    }
    Some(u32::from_be_bytes([
        extras[0], extras[1], extras[2], extras[3],
    ]))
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

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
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
    Some(Duration::from_secs(
        u64::from(exptime).saturating_sub(unix_now()),
    ))
}
