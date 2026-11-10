//! The arithmetic of `INCRBYFLOAT`, in native `f64`.
//!
//! Results with decimal fractions show binary rounding in the last digits: `0.1 + 0.2` gives
//! `0.30000000000000004`. Integers up to 2^53, and binary fractions such as halves and quarters,
//! are exact.
//!
//! The result is the same on every host: Rust parses and formats `f64` in software, correctly
//! rounded, and an IEEE 754 addition is exact rounding to nearest even on every target. Raft
//! applies each op on every node, and every node must get the same bytes.
//!
//! - Parsing: Rust's decimal notation (`1`, `-1.5`, `.5`, `5.`, `2.5e-3`) and `inf` /
//!   `infinity` in any case, at most 5119 bytes. Rejected: `nan`, surrounding space, a value
//!   too large for `f64`, a nonzero value that rounds to zero, hexadecimal notation.
//! - Formatting: the shortest decimal that reads back as the same value, never in exponent
//!   notation; `-0` is written `0`.

use bytes::Bytes;

use crate::error::{Error, Result};

/// Strings of this length or longer are not floats.
const MAX_CHARS: usize = 5 * 1024;

/// `INCRBYFLOAT`: `value` (none for a missing key) plus `incr`, formatted for storage and reply.
pub(crate) fn incr_by_float(value: Option<&[u8]>, incr: &[u8]) -> Result<Bytes> {
    let value = match value {
        Some(v) => parse(v).ok_or(Error::NotFloat)?,
        None => 0.0,
    };
    let incr = parse(incr).ok_or(Error::NotFloat)?;
    let sum = value + incr;
    if !sum.is_finite() {
        return Err(Error::NanOrInfinity);
    }
    Ok(Bytes::from(format(sum)))
}

/// Parses a float as `INCRBYFLOAT` takes it (see the module documentation).
pub fn parse(s: &[u8]) -> Option<f64> {
    if s.len() >= MAX_CHARS {
        return None;
    }
    let v: f64 = std::str::from_utf8(s).ok()?.parse().ok()?;
    let digits = s.strip_prefix(b"-").or(s.strip_prefix(b"+")).unwrap_or(s);
    let spelled_inf = digits
        .first()
        .is_some_and(|c| c.eq_ignore_ascii_case(&b'i'));
    if v.is_nan() || (v.is_infinite() && !spelled_inf) {
        return None;
    }
    if v == 0.0 {
        // underflow: a nonzero significand that rounded to zero
        let significand = digits.split(|c| matches!(c, b'e' | b'E')).next()?;
        if significand.iter().any(|c| matches!(c, b'1'..=b'9')) {
            return None;
        }
    }
    Some(v)
}

/// Formats a float as `INCRBYFLOAT` stores it (see the module documentation).
pub fn format(v: f64) -> String {
    if v == 0.0 {
        return "0".to_string();
    }
    // `Display` gives the shortest round-trip digits, without an exponent
    v.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn incr(v: Option<&str>, by: &str) -> Result<String> {
        incr_by_float(v.map(str::as_bytes), by.as_bytes())
            .map(|b| String::from_utf8(b.to_vec()).unwrap())
    }

    #[test]
    fn documented_examples() {
        // the INCRBYFLOAT documentation and test suite
        assert_eq!(incr(Some("10.50"), "0.1").unwrap(), "10.6");
        assert_eq!(incr(Some("5.0e3"), "2.0e2").unwrap(), "5200");
        assert_eq!(incr(None, "1").unwrap(), "1");
        assert_eq!(incr(Some("1"), "0.25").unwrap(), "1.25");
        assert_eq!(incr(Some("1.5"), "1.5").unwrap(), "3");
        assert_eq!(incr(Some("17179869184"), "1.5").unwrap(), "17179869185.5");
        assert_eq!(
            incr(Some("17179869184"), "17179869184").unwrap(),
            "34359738368"
        );
        let a = incr(None, &(1.0f64 / 41.0).to_string()).unwrap();
        assert_eq!(incr(Some(&a), &(-1.0f64 / 41.0).to_string()).unwrap(), "0");
    }

    #[test]
    fn binary64_results() {
        // where a wider type would give 0.3 and -0.1
        assert_eq!(incr(Some("0.1"), "0.2").unwrap(), "0.30000000000000004");
        assert_eq!(incr(Some("1"), "-1.1").unwrap(), "-0.10000000000000009");
        // 2^53 + 1 is not a binary64: a tie, to even
        assert_eq!(
            incr(Some("9007199254740992"), "1").unwrap(),
            "9007199254740992"
        );
        // no exponent notation, either way
        assert_eq!(incr(None, "1e20").unwrap(), "100000000000000000000");
        assert_eq!(incr(None, "1e-7").unwrap(), "0.0000001");
    }

    #[test]
    fn rejects_what_string2ld_rejects() {
        for bad in [
            "", " 1", "1 ", "abc", "1e", "1e+", ".", "-", "nan", "NaN", "-nan", "0x10", "1\u{0}2",
            "infinit", "1e400", "-1e400", "1e-400", "1.2.3", "++1",
        ] {
            assert_eq!(incr(None, bad), Err(Error::NotFloat), "{bad:?}");
            assert_eq!(incr(Some(bad), "1"), Err(Error::NotFloat), "{bad:?}");
        }
        assert_eq!(incr(None, &"1".repeat(MAX_CHARS)), Err(Error::NotFloat));
        // too large for f64 in plain digits
        assert_eq!(incr(Some(&"9".repeat(310)), "1"), Err(Error::NotFloat));
    }

    #[test]
    fn accepts() {
        for (s, v) in [
            ("+1", "1"),
            ("-0", "0"),
            (".5", "0.5"),
            ("5.", "5"),
            ("1E2", "100"),
            ("1e+2", "100"),
            ("2.5e-1", "0.25"),
            ("0e99999999999", "0"),
            ("007", "7"),
        ] {
            assert_eq!(incr(None, s).unwrap(), v, "{s:?}");
        }
        // the smallest subnormal is not an underflow
        let tiny = incr(None, "5e-324").unwrap();
        assert_eq!(tiny.parse::<f64>().unwrap(), 5e-324);
    }

    #[test]
    fn infinities() {
        assert_eq!(incr(None, "inf"), Err(Error::NanOrInfinity));
        assert_eq!(incr(Some("-INFINITY"), "1"), Err(Error::NanOrInfinity));
        assert_eq!(incr(Some("inf"), "-inf"), Err(Error::NanOrInfinity));
        let max = incr(None, &f64::MAX.to_string()).unwrap();
        assert_eq!(max.len(), 309);
        assert_eq!(incr(Some(&max), &max), Err(Error::NanOrInfinity));
    }

    proptest! {
        /// A stored result reads back as the same value.
        #[test]
        fn results_read_back(a in any::<f64>(), b in any::<f64>()) {
            let (a, b) = (format(a), format(b));
            if let Ok(sum) = incr(Some(&a), &b) {
                prop_assert_eq!(parse(sum.as_bytes()), Some(a.parse::<f64>().unwrap() + b.parse::<f64>().unwrap()));
            }
        }
    }
}
