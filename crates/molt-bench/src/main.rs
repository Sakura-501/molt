//! A small, dependency-light load generator for Molt.
//!
//! It speaks the memcached text protocol over N connections, with a
//! configurable get/set mix, value size, keyspace and pipeline depth. Latency
//! is sampled and reported as p50/p99/p999.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

const HELP: &str = "\
molt-bench - a small load generator for memcached-compatible servers

Usage: molt-bench [OPTIONS]

Options:
  --addr <ADDR>          Server address (default: 127.0.0.1:11211)
  --connections <N>      Concurrent connections (default: 32)
  --keyspace <N>         Number of distinct keys (default: 10000)
  --value-size <BYTES>   Value size for sets (default: 100)
  --ratio <0-10>         Gets out of 10 operations (default: 9)
  --duration <SECS>      Measurement duration (default: 10)
  --pipeline <N>         Requests per batch (default: 1)
  -h, --help             Print help
";

#[derive(Debug, Clone)]
struct Config {
    addr: SocketAddr,
    connections: usize,
    keyspace: u64,
    value_size: usize,
    get_ratio: u64,
    duration: Duration,
    pipeline: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            addr: SocketAddr::from(([127, 0, 0, 1], 11211)),
            connections: 32,
            keyspace: 10_000,
            value_size: 100,
            get_ratio: 9,
            duration: Duration::from_secs(10),
            pipeline: 1,
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    Get,
    Set,
}

#[derive(Debug)]
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "-h" || arg == "--help") {
        print!("{HELP}");
        return;
    }

    let config = match parse_config(args.into_iter()) {
        Ok(config) => Arc::new(config),
        Err(error) => {
            eprintln!("molt-bench: {error}");
            std::process::exit(2);
        }
    };

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to build the tokio runtime");
    if let Err(error) = runtime.block_on(bench(config)) {
        eprintln!("molt-bench: {error}");
        std::process::exit(1);
    }
}

fn parse_config(args: impl Iterator<Item = String>) -> Result<Config, String> {
    let mut config = Config::default();
    let mut args = args;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--addr" => {
                let raw = next_value(&mut args, &arg)?;
                config.addr = raw.parse().map_err(|_| format!("invalid address: {raw}"))?;
            }
            "--connections" => {
                config.connections = next_value(&mut args, &arg)?
                    .parse()
                    .map_err(|_| "invalid --connections")?;
            }
            "--keyspace" => {
                config.keyspace = next_value(&mut args, &arg)?
                    .parse()
                    .map_err(|_| "invalid --keyspace")?;
            }
            "--value-size" => {
                config.value_size = next_value(&mut args, &arg)?
                    .parse()
                    .map_err(|_| "invalid --value-size")?;
            }
            "--ratio" => {
                config.get_ratio = next_value(&mut args, &arg)?
                    .parse()
                    .map_err(|_| "invalid --ratio")?;
            }
            "--duration" => {
                let seconds: u64 = next_value(&mut args, &arg)?
                    .parse()
                    .map_err(|_| "invalid --duration")?;
                config.duration = Duration::from_secs(seconds);
            }
            "--pipeline" => {
                config.pipeline = next_value(&mut args, &arg)?
                    .parse()
                    .map_err(|_| "invalid --pipeline")?;
            }
            other => return Err(format!("unknown option: {other}")),
        }
    }

    if config.connections == 0 || config.pipeline == 0 || config.keyspace == 0 {
        return Err("--connections, --pipeline and --keyspace must be positive".to_owned());
    }
    if config.value_size == 0 {
        return Err("--value-size must be positive".to_owned());
    }
    if config.get_ratio > 10 {
        return Err("--ratio must be between 0 and 10".to_owned());
    }
    Ok(config)
}

async fn bench(config: Arc<Config>) -> std::io::Result<()> {
    println!("Molt benchmark");
    println!("  address:      {}", config.addr);
    println!(
        "  connections:  {}, pipeline: {}",
        config.connections, config.pipeline
    );
    println!(
        "  workload:     {} gets / {} sets out of 10, {} B values, {} keys",
        config.get_ratio,
        10 - config.get_ratio,
        config.value_size,
        config.keyspace
    );
    println!("  duration:     {:.1}s", config.duration.as_secs_f64());
    println!("  warming up...");

    prefill(&config).await?;

    let started = Instant::now();
    let deadline = started + config.duration;
    let ops = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::with_capacity(config.connections);
    for index in 0..config.connections {
        let config = Arc::clone(&config);
        let ops = Arc::clone(&ops);
        let seed = 0x9e37_79b9_7f4a_7c15 ^ (index as u64 + 1);
        handles.push(tokio::spawn(async move {
            worker(config, deadline, ops, seed).await
        }));
    }

    let mut samples = Vec::new();
    for handle in handles {
        match handle.await {
            Ok(Ok(mut local)) => samples.append(&mut local),
            Ok(Err(error)) => return Err(error),
            Err(error) => return Err(std::io::Error::other(error)),
        }
    }

    let elapsed = started.elapsed();
    let operations = ops.load(Ordering::Relaxed);
    let throughput = operations as f64 / elapsed.as_secs_f64();

    samples.sort_unstable();
    println!("Results");
    println!("  operations:   {operations}");
    println!("  elapsed:      {:.2}s", elapsed.as_secs_f64());
    println!("  throughput:   {throughput:.0} ops/s");
    println!(
        "  latency:      p50 {} | p99 {} | p999 {}",
        format_latency(percentile(&samples, 0.50)),
        format_latency(percentile(&samples, 0.99)),
        format_latency(percentile(&samples, 0.999)),
    );
    println!("  samples:      {}", samples.len());
    Ok(())
}

async fn prefill(config: &Config) -> std::io::Result<()> {
    let stream = TcpStream::connect(config.addr).await?;
    let (read, mut write) = tokio::io::split(stream);
    let mut read = BufReader::new(read);
    let value = vec![b'x'; config.value_size];
    let mut line = Vec::new();

    for key in 0..config.keyspace {
        let mut request = format!("set key-{key} 0 0 {}\r\n", value.len()).into_bytes();
        request.extend_from_slice(&value);
        request.extend_from_slice(b"\r\n");
        write.write_all(&request).await?;

        line.clear();
        read.read_until(b'\n', &mut line).await?;
        if line != b"STORED\r\n" {
            return Err(std::io::Error::other(format!(
                "unexpected set response: {}",
                String::from_utf8_lossy(&line)
            )));
        }
    }
    Ok(())
}

async fn worker(
    config: Arc<Config>,
    deadline: Instant,
    ops: Arc<AtomicU64>,
    seed: u64,
) -> std::io::Result<Vec<u32>> {
    let stream = TcpStream::connect(config.addr).await?;
    stream.set_nodelay(true)?;
    let (read, mut write) = tokio::io::split(stream);
    let mut read = BufReader::new(read);
    let value = vec![b'x'; config.value_size];
    let mut rng = Rng(seed);
    let mut samples = Vec::new();
    let mut issued = 0_u64;

    while Instant::now() < deadline {
        let mut request = Vec::new();
        let mut kinds = Vec::with_capacity(config.pipeline);
        for _ in 0..config.pipeline {
            issued += 1;
            let key = rng.next() % config.keyspace;
            if rng.next() % 10 < config.get_ratio {
                request.extend_from_slice(format!("get key-{key}\r\n").as_bytes());
                kinds.push(Kind::Get);
            } else {
                request
                    .extend_from_slice(format!("set key-{key} 0 0 {}\r\n", value.len()).as_bytes());
                request.extend_from_slice(&value);
                request.extend_from_slice(b"\r\n");
                kinds.push(Kind::Set);
            }
        }

        let started = Instant::now();
        write.write_all(&request).await?;
        for kind in kinds {
            read_response(&mut read, kind).await?;
        }
        let elapsed = started.elapsed();
        ops.fetch_add(config.pipeline as u64, Ordering::Relaxed);

        if issued % 16 == 0 {
            let per_op = elapsed.as_micros() / config.pipeline as u128;
            samples.push(per_op.min(u128::from(u32::MAX)) as u32);
        }
    }
    Ok(samples)
}

async fn read_response<R>(reader: &mut R, kind: Kind) -> std::io::Result<()>
where
    R: AsyncBufRead + Unpin,
{
    match kind {
        Kind::Set => {
            let mut line = Vec::new();
            reader.read_until(b'\n', &mut line).await?;
            Ok(())
        }
        Kind::Get => loop {
            let mut line = Vec::new();
            if reader.read_until(b'\n', &mut line).await? == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "server closed the connection",
                ));
            }
            if line == b"END\r\n" {
                return Ok(());
            }
            if line.starts_with(b"VALUE ") {
                let len: usize = std::str::from_utf8(&line)
                    .ok()
                    .and_then(|text| text.split(' ').nth(3))
                    .and_then(|token| token.trim().parse().ok())
                    .ok_or_else(|| {
                        std::io::Error::new(std::io::ErrorKind::InvalidData, "bad VALUE line")
                    })?;
                let mut value = vec![0_u8; len + 2];
                reader.read_exact(&mut value).await?;
            }
        },
    }
}

fn next_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn percentile(sorted: &[u32], fraction: f64) -> u32 {
    if sorted.is_empty() {
        return 0;
    }
    let index = ((sorted.len() - 1) as f64 * fraction).round() as usize;
    sorted[index.min(sorted.len() - 1)]
}

fn format_latency(micros: u32) -> String {
    if micros < 1_000 {
        format!("{micros} us")
    } else if micros < 1_000_000 {
        format!("{:.2} ms", f64::from(micros) / 1_000.0)
    } else {
        format!("{:.2} s", f64::from(micros) / 1_000_000.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_use_the_sorted_sample() {
        let samples: Vec<u32> = (1..=100).collect();
        assert_eq!(percentile(&samples, 0.50), 51);
        assert_eq!(percentile(&samples, 0.99), 99);
        assert_eq!(percentile(&samples, 1.0), 100);
        assert_eq!(percentile(&[], 0.5), 0);
    }

    #[test]
    fn latency_formatting_is_readable() {
        assert_eq!(format_latency(250), "250 us");
        assert_eq!(format_latency(2_500), "2.50 ms");
        assert_eq!(format_latency(2_500_000), "2.50 s");
    }

    #[test]
    fn rng_is_deterministic_and_moves() {
        let mut a = Rng(7);
        let mut b = Rng(7);
        let first = a.next();
        assert_eq!(first, b.next());
        assert_ne!(first, a.next());
    }
}
