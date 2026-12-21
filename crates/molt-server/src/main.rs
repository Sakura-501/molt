use std::net::SocketAddr;

use molt_server::run;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let addr: SocketAddr = std::env::var("MOLT_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:11211".to_owned())
        .parse()
        .expect("MOLT_ADDR must be a socket address such as 127.0.0.1:11211");
    let max_bytes = std::env::var("MOLT_MAX_BYTES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(64 * 1024 * 1024);

    run(addr, max_bytes).await
}
