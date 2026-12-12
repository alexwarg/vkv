//! String reads that compute on a value: `GETRANGE` and `LCS`.

use bytes::Bytes;

use crate::error::{Error, Result};

/// `GETRANGE` / `SUBSTR` on a value: the bytes from `start` to `end`, both inclusive, negative
/// offsets counting from the end, clamped to the value.
pub fn get_range(v: &[u8], start: i64, end: i64) -> &[u8] {
    let len = i64::try_from(v.len()).unwrap_or(i64::MAX);
    if start < 0 && end < 0 && start > end {
        return &[];
    }
    let start = if start < 0 { start + len } else { start }.max(0);
    let end = if end < 0 { end + len } else { end }.max(0).min(len - 1);
    if start > end || len == 0 {
        return &[];
    }
    // both in 0..len here
    let (Ok(start), Ok(end)) = (usize::try_from(start), usize::try_from(end)) else {
        return &[];
    };
    &v[start..=end]
}

/// The longest common subsequence of two values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lcs {
    /// The subsequence.
    pub text: Bytes,
    /// The matching ranges, from the end of the values to the start.
    pub matches: Vec<LcsMatch>,
}

impl Lcs {
    /// The length of the subsequence.
    pub fn len(&self) -> usize {
        self.text.len()
    }

    pub fn is_empty(&self) -> bool {
        self.text.is_empty()
    }
}

/// A run of bytes common to both values: the inclusive ranges in each and their length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LcsMatch {
    pub a: (usize, usize),
    pub b: (usize, usize),
    pub len: usize,
}

/// `LCS` on two values, by the dynamic-programming table, walked back from the end. The table
/// needs 4 bytes per cell, `(a.len() + 1) * (b.len() + 1)` cells, and may not exceed
/// `max_table` bytes.
pub fn lcs(a: &[u8], b: &[u8], max_table: usize) -> Result<Lcs> {
    if a.len() >= u32::MAX as usize - 1 || b.len() >= u32::MAX as usize - 1 {
        return Err(Error::Invalid("String too long for LCS"));
    }
    let (alen, blen) = (a.len(), b.len());
    let cells = (alen as u64 + 1) * (blen as u64 + 1);
    if cells * 4 > max_table as u64 {
        return Err(Error::Invalid(
            "Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len",
        ));
    }
    let w = blen + 1;
    // at most a quarter of `max_table`, a usize
    let cells = usize::try_from(cells).expect("checked against max_table");
    let mut t = vec![0u32; cells];
    for i in 1..=alen {
        for j in 1..=blen {
            t[i * w + j] = if a[i - 1] == b[j - 1] {
                t[(i - 1) * w + j - 1] + 1
            } else {
                t[(i - 1) * w + j].max(t[i * w + j - 1])
            };
        }
    }
    let total = t[alen * w + blen] as usize;
    let mut text = vec![0u8; total];
    let mut idx = total;
    let mut matches = Vec::new();
    // (start, end) in a and b of the current range; `None` while there is none
    let mut range: Option<(usize, usize, usize, usize)> = None;
    let (mut i, mut j) = (alen, blen);
    while i > 0 && j > 0 {
        let mut emit = false;
        if a[i - 1] == b[j - 1] {
            text[idx - 1] = a[i - 1];
            match &mut range {
                None => range = Some((i - 1, i - 1, j - 1, j - 1)),
                Some((a_start, _, b_start, _)) if *a_start == i && *b_start == j => {
                    *a_start -= 1;
                    *b_start -= 1;
                }
                Some(_) => emit = true,
            }
            if range.is_some_and(|(a_start, _, b_start, _)| a_start == 0 || b_start == 0) {
                emit = true;
            }
            idx -= 1;
            i -= 1;
            j -= 1;
        } else {
            if t[(i - 1) * w + j] > t[i * w + j - 1] {
                i -= 1;
            } else {
                j -= 1;
            }
            emit = range.is_some();
        }
        if emit && let Some((a_start, a_end, b_start, b_end)) = range.take() {
            matches.push(LcsMatch {
                a: (a_start, a_end),
                b: (b_start, b_end),
                len: a_end - a_start + 1,
            });
        }
    }
    Ok(Lcs {
        text: Bytes::from(text),
        matches,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_range_offsets() {
        let v = Bytes::from_static(b"This is a string");
        assert_eq!(get_range(&v, 0, 3), b"This");
        assert_eq!(get_range(&v, -3, -1), b"ing");
        assert_eq!(get_range(&v, 0, -1), b"This is a string");
        assert_eq!(get_range(&v, 10, 100), b"string");
        assert_eq!(get_range(&v, -1, -5), b"");
        assert_eq!(get_range(&[], 0, -1), b"");
    }

    #[test]
    fn lcs_example() {
        let l = lcs(b"ohmytext", b"mynewtext", 1 << 20).unwrap();
        assert_eq!(l.text, "mytext");
        assert_eq!(l.len(), 6);
        assert_eq!(
            l.matches,
            vec![
                LcsMatch {
                    a: (4, 7),
                    b: (5, 8),
                    len: 4
                },
                LcsMatch {
                    a: (2, 3),
                    b: (0, 1),
                    len: 2
                },
            ]
        );
        assert!(lcs(b"", b"abc", 1 << 20).unwrap().is_empty());
        assert_eq!(
            lcs(&[b'x'; 100], &[b'x'; 101], 4 * 101 * 101).unwrap_err(),
            Error::Invalid(
                "Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len"
            )
        );
    }
}
