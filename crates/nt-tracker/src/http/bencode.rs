use nt_bencode::{DEFAULT_MAX_DEPTH, Value};

use crate::TrackerError;

const INVALID: TrackerError = TrackerError::InvalidResponse("response is not valid bencode");

pub(super) fn decode(
    body: &[u8],
    max_bytes: usize,
    max_nodes: usize,
) -> Result<Value<'_>, TrackerError> {
    if body.len() > max_bytes {
        return Err(TrackerError::ResponseTooLarge);
    }
    check_budget(body, max_nodes)?;
    nt_bencode::decode(body).map_err(|_| INVALID)
}

// Count containers and scalar tokens (including dictionary keys) before the tree
// decoder allocates. Leave canonical values and dictionary grammar to nt-bencode.
fn check_budget(mut input: &[u8], mut remaining: usize) -> Result<(), TrackerError> {
    let mut depth = 0usize;
    while let Some((&token, rest)) = input.split_first() {
        if token == b'e' {
            depth = depth.checked_sub(1).ok_or(INVALID)?;
            input = rest;
            continue;
        }
        remaining = remaining
            .checked_sub(1)
            .ok_or(TrackerError::ResponseTooLarge)?;
        input = match token {
            b'd' | b'l' if depth < DEFAULT_MAX_DEPTH => {
                depth += 1;
                rest
            }
            b'i' => {
                // The longest i64 needs 20 characters, including its sign.
                let end = rest
                    .iter()
                    .take(21)
                    .position(|&b| b == b'e')
                    .ok_or(INVALID)?;
                &rest[end + 1..]
            }
            b'0'..=b'9' => {
                // nt-bencode accepts at most 19 digits in a byte string length.
                let colon = input
                    .iter()
                    .take(20)
                    .position(|&b| b == b':')
                    .ok_or(INVALID)?;
                let len = input[..colon]
                    .iter()
                    .try_fold(0usize, |len, &digit| {
                        if !digit.is_ascii_digit() {
                            return None;
                        }
                        len.checked_mul(10)?.checked_add(usize::from(digit - b'0'))
                    })
                    .ok_or(INVALID)?;
                input[colon + 1..].get(len..).ok_or(INVALID)?
            }
            _ => return Err(INVALID),
        };
    }
    if depth == 0 { Ok(()) } else { Err(INVALID) }
}
