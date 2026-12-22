//! Command-line and environment configuration.
//!
//! The flags mirror the commonly used subset of memcached's CLI so existing
//! service units can be adapted with minimal changes.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

pub const DEFAULT_PORT: u16 = 11211;
pub const DEFAULT_MAX_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_MAX_CONNECTIONS: usize = 1024;
pub const DEFAULT_MAX_ITEM_SIZE: usize = 1024 * 1024;

pub const HELP: &str = "\
Molt - a memcached-compatible in-memory cache server

Usage: molt [OPTIONS]

Options:
  -p, --port <PORT>           TCP port (default: 11211)
  -l, --listen <ADDR>         Listen address (default: 127.0.0.1)
  -m, --memory-limit <MiB>    Memory limit in MiB (default: 64)
  -c, --connections <N>      Max simultaneous connections (default: 1024)
  -t, --threads <N>          Worker threads (default: number of cores)
  -I, --max-item-size <SIZE> Max item size, e.g. 1m (default: 1m)
  -M                        Disable evictions
      --shards <N>          Store shards (default: number of cores)
      --idle-timeout <SECS> Close idle connections after SECS (0 = disabled)
  -u, --user <USER>         Accepted for compatibility; privilege drop is not implemented
  -U <PORT>                 Accepted only as 0 (UDP is not implemented)
  -v, --verbose             Increase verbosity (repeatable)
  -h, --help                Print help
  -V, --version             Print version
";

/// Runtime configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub listen: SocketAddr,
    pub max_bytes: usize,
    pub max_connections: usize,
    pub worker_threads: Option<usize>,
    pub max_item_size: usize,
    pub evictions: bool,
    pub idle_timeout: Option<Duration>,
    pub verbosity: u8,
    pub shards: usize,
    pub run_as: Option<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([127, 0, 0, 1], DEFAULT_PORT)),
            max_bytes: DEFAULT_MAX_BYTES,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            worker_threads: None,
            max_item_size: DEFAULT_MAX_ITEM_SIZE,
            evictions: true,
            idle_timeout: None,
            verbosity: 0,
            shards: std::thread::available_parallelism()
                .map(|count| count.get())
                .unwrap_or(1),
            run_as: None,
        }
    }
}

/// Result of parsing the command line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseOutcome {
    Run(Config),
    Help,
    Version,
}

/// Configuration errors with a human-readable explanation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    UnknownFlag(String),
    MissingValue(&'static str),
    InvalidValue { flag: &'static str, value: String },
    Unsupported(String),
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownFlag(flag) => write!(formatter, "unknown option: {flag}"),
            Self::MissingValue(flag) => write!(formatter, "option {flag} requires a value"),
            Self::InvalidValue { flag, value } => {
                write!(formatter, "invalid value for {flag}: {value}")
            }
            Self::Unsupported(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for ConfigError {}

impl Config {
    /// Read environment defaults and then apply command-line arguments.
    pub fn from_env_and_args() -> Result<ParseOutcome, ConfigError> {
        let mut defaults = Config::default();
        if let Ok(value) = std::env::var("MOLT_ADDR") {
            defaults.listen = value.parse().map_err(|_| ConfigError::InvalidValue {
                flag: "MOLT_ADDR",
                value,
            })?;
        }
        if let Ok(value) = std::env::var("MOLT_MAX_BYTES") {
            defaults.max_bytes = value.parse().map_err(|_| ConfigError::InvalidValue {
                flag: "MOLT_MAX_BYTES",
                value,
            })?;
        }
        Self::parse_from(defaults, std::env::args().skip(1))
    }

    /// Apply memcached-style flags on top of the given defaults.
    pub fn parse_from<I>(mut config: Config, args: I) -> Result<ParseOutcome, ConfigError>
    where
        I: IntoIterator<Item = String>,
    {
        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "-h" | "--help" => return Ok(ParseOutcome::Help),
                "-V" | "--version" => return Ok(ParseOutcome::Version),
                "-M" => config.evictions = false,
                "-v" | "--verbose" => config.verbosity = config.verbosity.saturating_add(1),
                "-p" | "--port" => {
                    let value = next_value(&mut args, "-p")?;
                    config.listen.set_port(parse_number("-p", &value)?);
                }
                "-l" | "--listen" => {
                    let value = next_value(&mut args, "-l")?;
                    let ip: IpAddr = value
                        .parse()
                        .map_err(|_| ConfigError::InvalidValue { flag: "-l", value })?;
                    config.listen.set_ip(ip);
                }
                "-m" | "--memory-limit" => {
                    let value = next_value(&mut args, "-m")?;
                    let mib: usize = parse_number("-m", &value)?;
                    config.max_bytes = mib.saturating_mul(1024 * 1024);
                }
                "-c" | "--connections" => {
                    let value = next_value(&mut args, "-c")?;
                    config.max_connections = parse_number("-c", &value)?;
                }
                "-t" | "--threads" => {
                    let value = next_value(&mut args, "-t")?;
                    config.worker_threads = Some(parse_number("-t", &value)?);
                }
                "-I" | "--max-item-size" => {
                    let value = next_value(&mut args, "-I")?;
                    config.max_item_size = parse_size(&value)?;
                }
                "-u" | "--user" => {
                    config.run_as = Some(next_value(&mut args, "-u")?);
                }
                "-U" => {
                    let value = next_value(&mut args, "-U")?;
                    let port: u16 = parse_number("-U", &value)?;
                    if port != 0 {
                        return Err(ConfigError::Unsupported(
                            "UDP is not supported; pass -U 0 or omit the flag".to_owned(),
                        ));
                    }
                }
                "--shards" => {
                    let value = next_value(&mut args, "--shards")?;
                    config.shards = parse_number("--shards", &value)?;
                }
                "--idle-timeout" => {
                    let value = next_value(&mut args, "--idle-timeout")?;
                    let seconds: u64 = parse_number("--idle-timeout", &value)?;
                    config.idle_timeout = (seconds > 0).then(|| Duration::from_secs(seconds));
                }
                other
                    if other.len() > 2
                        && other.starts_with("-v")
                        && other[1..].bytes().all(|b| b == b'v') =>
                {
                    config.verbosity = config
                        .verbosity
                        .saturating_add((other.len() - 1).min(u8::MAX as usize) as u8);
                }
                other => return Err(ConfigError::UnknownFlag(other.to_owned())),
            }
        }

        if config.max_connections == 0 {
            return Err(ConfigError::InvalidValue {
                flag: "-c",
                value: "0".to_owned(),
            });
        }
        if config.shards == 0 {
            return Err(ConfigError::InvalidValue {
                flag: "--shards",
                value: "0".to_owned(),
            });
        }
        if config.max_item_size > config.max_bytes {
            return Err(ConfigError::InvalidValue {
                flag: "-I",
                value: format!(
                    "{} exceeds the memory limit of {} bytes",
                    config.max_item_size, config.max_bytes
                ),
            });
        }

        Ok(ParseOutcome::Run(config))
    }
}

fn next_value<I>(args: &mut I, flag: &'static str) -> Result<String, ConfigError>
where
    I: Iterator<Item = String>,
{
    args.next().ok_or(ConfigError::MissingValue(flag))
}

fn parse_number<T>(flag: &'static str, value: &str) -> Result<T, ConfigError>
where
    T: std::str::FromStr,
{
    value.parse().map_err(|_| ConfigError::InvalidValue {
        flag,
        value: value.to_owned(),
    })
}

fn parse_size(value: &str) -> Result<usize, ConfigError> {
    let trimmed = value.trim();
    let (digits, multiplier) = if let Some(rest) = trimmed.strip_suffix(['k', 'K']) {
        (rest, 1024)
    } else if let Some(rest) = trimmed.strip_suffix(['m', 'M']) {
        (rest, 1024 * 1024)
    } else if let Some(rest) = trimmed.strip_suffix(['g', 'G']) {
        (rest, 1024 * 1024 * 1024)
    } else {
        (trimmed, 1)
    };
    let number: usize = parse_number("-I", digits)?;
    Ok(number.saturating_mul(multiplier))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<ParseOutcome, ConfigError> {
        Config::parse_from(Config::default(), args.iter().map(|arg| (*arg).to_owned()))
    }

    fn config(args: &[&str]) -> Config {
        match parse(args).unwrap() {
            ParseOutcome::Run(config) => config,
            other => panic!("expected a config, got {other:?}"),
        }
    }

    #[test]
    fn defaults_are_usable() {
        let config = Config::default();
        assert_eq!(config.listen.port(), 11211);
        assert_eq!(config.listen.ip().to_string(), "127.0.0.1");
        assert!(config.evictions);
        assert!(config.shards >= 1);
    }

    #[test]
    fn parses_listen_and_port() {
        let config = config(&["-l", "0.0.0.0", "-p", "11311"]);
        assert_eq!(config.listen.to_string(), "0.0.0.0:11311");
    }

    #[test]
    fn parses_memory_and_item_size() {
        let config = config(&["-m", "128", "-I", "2m"]);
        assert_eq!(config.max_bytes, 128 * 1024 * 1024);
        assert_eq!(config.max_item_size, 2 * 1024 * 1024);
    }

    #[test]
    fn parses_connections_threads_and_shards() {
        let config = config(&["-c", "2048", "-t", "4", "--shards", "8"]);
        assert_eq!(config.max_connections, 2048);
        assert_eq!(config.worker_threads, Some(4));
        assert_eq!(config.shards, 8);
    }

    #[test]
    fn parses_flags() {
        let config = config(&["-M", "-vv", "--idle-timeout", "30"]);
        assert!(!config.evictions);
        assert_eq!(config.verbosity, 2);
        assert_eq!(config.idle_timeout, Some(Duration::from_secs(30)));
    }

    #[test]
    fn udp_is_only_accepted_as_zero() {
        assert!(parse(&["-U", "0"]).is_ok());
        assert!(matches!(
            parse(&["-U", "11211"]),
            Err(ConfigError::Unsupported(_))
        ));
    }

    #[test]
    fn rejects_unknown_flags_and_missing_values() {
        assert!(matches!(
            parse(&["--nope"]),
            Err(ConfigError::UnknownFlag(_))
        ));
        assert!(matches!(
            parse(&["-p"]),
            Err(ConfigError::MissingValue("-p"))
        ));
    }

    #[test]
    fn rejects_invalid_item_size() {
        assert!(matches!(
            parse(&["-m", "1", "-I", "2m"]),
            Err(ConfigError::InvalidValue { flag: "-I", .. })
        ));
    }

    #[test]
    fn recognizes_help_and_version() {
        assert_eq!(parse(&["-h"]).unwrap(), ParseOutcome::Help);
        assert_eq!(parse(&["--version"]).unwrap(), ParseOutcome::Version);
    }
}
