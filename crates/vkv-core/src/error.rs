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
    /// Command name and the first arguments, formatted as Valkey does.
    UnknownCommand(String, Vec<String>),
    /// A write to a live key that was written with another [`Scope`](crate::Scope).
    ScopeMismatch,
    /// A remote timestamp is further ahead than the drift tolerance.
    ClockDrift {
        ahead_us: u64,
    },
    InvalidHlc,
    /// `max_memory` reached with the `NoEviction` policy.
    Oom,
    /// An unknown option of the `EXPIRE` family.
    UnsupportedOption(String),
    /// Options that exclude each other, e.g. `GT` and `LT`.
    IncompatibleOptions(&'static str),
    /// `MSETEX numkeys` not a positive integer.
    InvalidNumkeys,
    /// `INCRBYFLOAT` on a value or with an increment that is not a float.
    NotFloat,
    /// `INCRBYFLOAT` with an infinite result.
    NanOrInfinity,
    /// `SETRANGE` with a negative offset.
    OffsetOutOfRange,
    /// `APPEND` / `SETRANGE` beyond [`Config::max_string_len`](crate::Config::max_string_len).
    StringTooLong,
    /// An invalid argument or result of `INCREX`, with its message.
    Invalid(&'static str),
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
            Error::UnknownCommand(cmd, args) => {
                write!(f, "ERR unknown command '{cmd}', with args beginning with: ")?;
                for arg in args {
                    write!(f, "'{arg}' ")?;
                }
                Ok(())
            }
            Error::ScopeMismatch => f.write_str("ERR key exists with a different scope"),
            Error::ClockDrift { ahead_us } => {
                write!(
                    f,
                    "ERR remote HLC is {ahead_us} µs ahead of the local clock"
                )
            }
            Error::InvalidHlc => f.write_str("ERR invalid HLC timestamp"),
            Error::Oom => f.write_str("OOM command not allowed when used memory > 'maxmemory'."),
            Error::UnsupportedOption(opt) => write!(f, "ERR Unsupported option {opt}"),
            Error::IncompatibleOptions(what) => {
                write!(f, "ERR {what} options at the same time are not compatible")
            }
            Error::InvalidNumkeys => f.write_str("ERR invalid numkeys value or out of range"),
            Error::NotFloat => f.write_str("ERR value is not a valid float"),
            Error::NanOrInfinity => f.write_str("ERR increment would produce NaN or Infinity"),
            Error::OffsetOutOfRange => f.write_str("ERR offset is out of range"),
            Error::StringTooLong => {
                f.write_str("ERR string exceeds maximum allowed size (proto-max-bulk-len)")
            }
            Error::Invalid(msg) => write!(f, "ERR {msg}"),
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T, E = Error> = std::result::Result<T, E>;
