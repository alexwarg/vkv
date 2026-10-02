use std::fmt;

/// Errors of vkv-core. `Display` gives the exact Valkey error reply where one exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    NotInteger,
    Overflow,
    DecrementOverflow,
    InvalidExpire(&'static str),
    Syntax,
    InvalidCursor,
    WrongArity(String),
    UnknownCommand(String),
    /// A write to a live key that was written with another [`Scope`](crate::Scope).
    ScopeMismatch,
    /// A remote timestamp is further ahead than the drift tolerance.
    ClockDrift {
        ahead_us: u64,
    },
    InvalidHlc,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NotInteger => f.write_str("ERR value is not an integer or out of range"),
            Error::Overflow => f.write_str("ERR increment or decrement would overflow"),
            Error::DecrementOverflow => f.write_str("ERR decrement would overflow"),
            Error::InvalidExpire(cmd) => write!(f, "ERR invalid expire time in '{cmd}' command"),
            Error::Syntax => f.write_str("ERR syntax error"),
            Error::InvalidCursor => f.write_str("ERR invalid cursor"),
            Error::WrongArity(cmd) => {
                write!(f, "ERR wrong number of arguments for '{cmd}' command")
            }
            Error::UnknownCommand(cmd) => write!(f, "ERR unknown command '{cmd}'"),
            Error::ScopeMismatch => f.write_str("ERR key exists with a different scope"),
            Error::ClockDrift { ahead_us } => {
                write!(
                    f,
                    "ERR remote HLC is {ahead_us} µs ahead of the local clock"
                )
            }
            Error::InvalidHlc => f.write_str("ERR invalid HLC timestamp"),
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T, E = Error> = std::result::Result<T, E>;
