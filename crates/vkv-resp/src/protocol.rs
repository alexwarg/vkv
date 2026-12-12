//! RESP2 request parsing (multibulk and inline) and reply encoding.

use crate::cmd::Reply;
use bytes::{Buf, Bytes, BytesMut};

/// Limits like Valkey's `proto-max-bulk-len`, multibulk length checks and
/// `client-query-buffer-limit`.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub max_bulk: usize,
    pub max_args: usize,
    /// Longest inline command, and longest `*<count>` or `$<len>` line.
    pub max_inline: usize,
    /// Largest unparsed input a client may have buffered; the connection is closed beyond it.
    pub max_query_buffer: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_bulk: 64 * 1024 * 1024,
            max_args: 1024 * 1024,
            max_inline: 64 * 1024,
            max_query_buffer: 1024 * 1024 * 1024,
        }
    }
}

impl Limits {
    /// The limits for a client that has not authenticated yet, as in Valkey: at most 10
    /// arguments of at most 16 KiB each. A command is rejected as soon as its header breaks a
    /// limit, so an unauthenticated client cannot make the server buffer more than one such
    /// command. Commands pipelined after a successful `AUTH` get the normal limits.
    #[must_use]
    pub fn unauthenticated(&self) -> Limits {
        Limits {
            max_bulk: self.max_bulk.min(16 * 1024),
            max_args: self.max_args.min(10),
            ..*self
        }
    }
}

/// Arguments of at least this size are read into a buffer of their own command's size
/// ([`big_command_len`]); smaller ones a write stores are copied out of the read buffer.
pub const BIG_ARG: usize = 16 * 1024;

/// If `buf` starts with a multibulk command that has a bulk of at least [`BIG_ARG`] bytes, the
/// command's total length (complete or not). The caller moves the command into a buffer of
/// about that size, so the large argument ends up in an allocation of about its own size
/// (as Valkey does for big arguments) instead of in a shared read buffer. Only the headers
/// buffered so far are looked at; `None` if they show no large bulk yet, or are malformed
/// (left to [`parse`]).
pub fn big_command_len(buf: &[u8], limits: &Limits) -> Option<usize> {
    if buf.first() != Some(&b'*') {
        return None;
    }
    let eol = find_crlf(buf, 0)?;
    let n = len_upto(&buf[1..eol], limits.max_args).filter(|n| *n >= 1)?;
    let mut pos = eol + 2;
    let mut big = false;
    for _ in 0..n {
        if pos >= buf.len() {
            // the rest of the headers are not here yet: the length is not known
            return None;
        }
        if buf[pos] != b'$' {
            return None;
        }
        let eol = find_crlf(buf, pos)?;
        let len = len_upto(&buf[pos + 1..eol], limits.max_bulk)?;
        big |= len >= BIG_ARG;
        pos = eol + 2 + len + 2;
        if pos > buf.len() && !big {
            // an incomplete small bulk: its length is known, but the headers after it are not
            return None;
        }
        if pos > buf.len() {
            // a big bulk not complete yet: the args after it are unknown, but they are
            // usually small (Valkey's big-arg handling also covers only this argument)
            return Some(pos);
        }
    }
    big.then_some(pos)
}

/// A protocol violation: the connection is closed after replying with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolError(pub String);

fn find_crlf(buf: &[u8], from: usize) -> Option<usize> {
    buf[from..]
        .windows(2)
        .position(|w| w == b"\r\n")
        .map(|p| p + from)
}

fn parse_len(line: &[u8]) -> Option<i64> {
    std::str::from_utf8(line).ok()?.parse().ok()
}

/// A length from the client, if it is in `0..=max`.
fn len_upto(line: &[u8], max: usize) -> Option<usize> {
    usize::try_from(parse_len(line)?).ok().filter(|l| *l <= max)
}

/// Parses one command from `buf`. `Ok(None)`: incomplete, read more. An empty `Vec` is an empty
/// command (e.g. `*0` or a blank line), which Valkey ignores.
pub fn parse(buf: &mut BytesMut, limits: &Limits) -> Result<Option<Vec<Bytes>>, ProtocolError> {
    if buf.is_empty() {
        return Ok(None);
    }
    if buf[0] != b'*' {
        return parse_inline(buf, limits);
    }
    let Some(eol) = find_crlf(buf, 0) else {
        if buf.len() > limits.max_inline {
            return Err(ProtocolError(
                "ERR Protocol error: too big mbulk count string".into(),
            ));
        }
        return Ok(None);
    };
    let n = parse_len(&buf[1..eol])
        // a negative length is a null array: an empty command
        .map(|n| usize::try_from(n).unwrap_or(0))
        .filter(|n| *n <= limits.max_args)
        .ok_or_else(|| ProtocolError("ERR Protocol error: invalid multibulk length".into()))?;
    if n == 0 {
        buf.advance(eol + 2);
        return Ok(Some(vec![]));
    }

    // check that the whole command is buffered before consuming anything
    let mut pos = eol + 2;
    // `n` comes from the client: don't preallocate for it
    let mut spans = Vec::with_capacity(n.min(1024));
    for _ in 0..n {
        if pos >= buf.len() {
            return Ok(None);
        }
        if buf[pos] != b'$' {
            return Err(ProtocolError(format!(
                "ERR Protocol error: expected '$', got '{}'",
                buf[pos] as char
            )));
        }
        let Some(eol) = find_crlf(buf, pos) else {
            if buf.len() - pos > limits.max_inline {
                return Err(ProtocolError(
                    "ERR Protocol error: too big bulk count string".into(),
                ));
            }
            return Ok(None);
        };
        let len = len_upto(&buf[pos + 1..eol], limits.max_bulk)
            .ok_or_else(|| ProtocolError("ERR Protocol error: invalid bulk length".into()))?;
        let start = eol + 2;
        if buf.len() < start + len + 2 {
            return Ok(None);
        }
        spans.push((start, len));
        pos = start + len + 2;
    }
    let frame = buf.split_to(pos).freeze();
    Ok(Some(
        spans
            .into_iter()
            .map(|(s, l)| frame.slice(s..s + l))
            .collect(),
    ))
}

fn parse_inline(buf: &mut BytesMut, limits: &Limits) -> Result<Option<Vec<Bytes>>, ProtocolError> {
    let Some(eol) = buf.iter().position(|b| *b == b'\n') else {
        if buf.len() > limits.max_inline {
            return Err(ProtocolError(
                "ERR Protocol error: too big inline request".into(),
            ));
        }
        return Ok(None);
    };
    let line = buf.split_to(eol + 1).freeze();
    let line = line.slice(..line.len() - 1);
    let line = line
        .strip_suffix(b"\r")
        .map(|l| line.slice_ref(l))
        .unwrap_or(line);
    Ok(Some(
        line.split(u8::is_ascii_whitespace)
            .filter(|a| !a.is_empty())
            .map(|a| line.slice_ref(a))
            .collect(),
    ))
}

/// Appends the RESP2 encoding of `reply` to `out`.
pub fn encode(reply: &Reply, out: &mut Vec<u8>) {
    match reply {
        Reply::Ok => out.extend_from_slice(b"+OK\r\n"),
        Reply::Simple(s) => {
            out.push(b'+');
            out.extend(s.bytes().filter(|b| *b != b'\r' && *b != b'\n'));
            out.extend_from_slice(b"\r\n");
        }
        Reply::Nil => out.extend_from_slice(b"$-1\r\n"),
        Reply::Bulk(b) => {
            out.extend_from_slice(format!("${}\r\n", b.len()).as_bytes());
            out.extend_from_slice(b);
            out.extend_from_slice(b"\r\n");
        }
        Reply::Int(i) => out.extend_from_slice(format!(":{i}\r\n").as_bytes()),
        Reply::Array(items) => {
            out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
            for item in items {
                encode(item, out);
            }
        }
        Reply::Error(e) => {
            out.push(b'-');
            out.extend(
                e.bytes()
                    .map(|b| if b == b'\r' || b == b'\n' { b' ' } else { b }),
            );
            out.extend_from_slice(b"\r\n");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn big_command_len_finds_large_bulks() {
        let l = Limits::default();
        let big = BIG_ARG;
        // SET k <big>: the first 10 bytes of the value are here
        let head = format!("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${big}\r\n0123456789");
        let total = head.len() - 10 + big + 2;
        assert_eq!(big_command_len(head.as_bytes(), &l), Some(total));
        // a small value: nothing to do
        let small = format!("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n01", big - 1);
        assert_eq!(big_command_len(small.as_bytes(), &l), None);
        // complete: its length too
        let whole = format!(
            "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${big}\r\n{}\r\n",
            "x".repeat(big)
        );
        assert_eq!(big_command_len(whole.as_bytes(), &l), Some(whole.len()));
        // the big bulk's header not here yet: nothing to do
        assert_eq!(big_command_len(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n", &l), None);
        assert_eq!(big_command_len(b"*1\r\n$4\r\nPING\r\n", &l), None);
        // inline commands and malformed headers are left to `parse`
        assert_eq!(big_command_len(b"SET k v", &l), None);
        assert_eq!(big_command_len(b"*2\r\n+x\r\n", &l), None);
        // a big bulk not the last argument: up to its end
        let mid = format!("*5\r\n$3\r\nSET\r\n$1\r\nk\r\n${big}\r\nxx");
        assert_eq!(
            big_command_len(mid.as_bytes(), &l),
            Some(mid.len() - 2 + big + 2)
        );
    }

    fn p(input: &[u8]) -> Result<Option<Vec<Bytes>>, ProtocolError> {
        let mut buf = BytesMut::from(input);
        parse(&mut buf, &Limits::default())
    }

    #[test]
    fn multibulk() {
        let cmd = p(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$0\r\n\r\n")
            .unwrap()
            .unwrap();
        assert_eq!(
            cmd,
            vec![Bytes::from("SET"), Bytes::from("k"), Bytes::from("")]
        );
        assert_eq!(p(b"*2\r\n$3\r\nGET\r\n$1\r\n").unwrap(), None, "incomplete");
        assert_eq!(p(b"*2\r\n$3\r\nGET").unwrap(), None);
        assert_eq!(p(b"*0\r\n").unwrap(), Some(vec![]));
    }

    #[test]
    fn pipelined_commands_are_consumed_one_by_one() {
        let mut buf = BytesMut::from(&b"*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$1\r\na\r\n"[..]);
        let l = Limits::default();
        assert_eq!(parse(&mut buf, &l).unwrap().unwrap().len(), 1);
        assert_eq!(parse(&mut buf, &l).unwrap().unwrap().len(), 2);
        assert!(buf.is_empty());
    }

    #[test]
    fn inline() {
        assert_eq!(
            p(b"SET  k v\r\n").unwrap().unwrap(),
            vec![Bytes::from("SET"), Bytes::from("k"), Bytes::from("v")]
        );
        assert_eq!(p(b"PING\n").unwrap().unwrap(), vec![Bytes::from("PING")]);
        assert_eq!(p(b"\r\n").unwrap().unwrap(), Vec::<Bytes>::new());
        assert_eq!(p(b"PIN").unwrap(), None);
    }

    #[test]
    fn errors() {
        assert!(p(b"*x\r\n").is_err());
        assert!(p(b"*1\r\n+x\r\n").is_err());
        assert!(p(b"*1\r\n$-5\r\n").is_err());
        let small = Limits {
            max_bulk: 4,
            ..Limits::default()
        };
        let mut buf = BytesMut::from(&b"*1\r\n$5\r\nhello\r\n"[..]);
        assert!(parse(&mut buf, &small).is_err());
    }

    #[test]
    fn length_lines_are_bounded() {
        let small = Limits {
            max_inline: 16,
            ..Limits::default()
        };
        let mut buf = BytesMut::from(&b"*1\r\n$"[..]);
        buf.extend_from_slice(&[b'9'; 32]);
        assert!(parse(&mut buf, &small).is_err(), "endless bulk length line");
        let mut buf = BytesMut::from(&b"*"[..]);
        buf.extend_from_slice(&[b'9'; 32]);
        assert!(
            parse(&mut buf, &small).is_err(),
            "endless multibulk count line"
        );
    }

    #[test]
    fn unauthenticated_limits() {
        let l = Limits::default().unauthenticated();
        let mut buf = BytesMut::from(&b"*11\r\n"[..]);
        assert!(parse(&mut buf, &l).is_err(), "more than 10 arguments");
        let mut buf = BytesMut::from(&b"*1\r\n$16385\r\n"[..]);
        assert!(parse(&mut buf, &l).is_err(), "bulk over 16 KiB");
        let mut buf = BytesMut::from(&b"*3\r\n$4\r\nAUTH\r\n$7\r\ndefault\r\n$2\r\npw\r\n"[..]);
        assert_eq!(
            parse(&mut buf, &l).unwrap().unwrap().len(),
            3,
            "AUTH still fits"
        );
    }

    #[test]
    fn encoding() {
        let mut out = Vec::new();
        encode(
            &Reply::Array(vec![
                Reply::Ok,
                Reply::Nil,
                Reply::Int(-3),
                Reply::bulk(Bytes::from("hi")),
                Reply::Error("ERR bad\r\nthing".into()),
            ]),
            &mut out,
        );
        assert_eq!(
            out,
            b"*5\r\n+OK\r\n$-1\r\n:-3\r\n$2\r\nhi\r\n-ERR bad  thing\r\n"
        );
    }
}
