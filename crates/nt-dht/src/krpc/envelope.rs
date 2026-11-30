use super::MAX_INPUT_SIZE;

/// Locates a reply's transaction without allocating, stopping after both fields.
/// Anything admitted by this check still goes through the full KRPC decoder.
pub(crate) fn reply_transaction(bytes: &[u8]) -> Option<&[u8]> {
    if bytes.len() > MAX_INPUT_SIZE {
        return None;
    }
    let mut rest = bytes.strip_prefix(b"d")?;
    let mut is_reply = false;
    let mut transaction = None;
    while let Some((key, value)) = read_bytes(rest) {
        rest = match key {
            b"t" if transaction.is_none() => {
                let (bytes, rest) = read_bytes(value)?;
                transaction = Some(bytes);
                rest
            }
            b"y" if !is_reply => {
                let (bytes, rest) = read_bytes(value)?;
                if !matches!(bytes, b"r" | b"e") {
                    return None;
                }
                is_reply = true;
                rest
            }
            b"t" | b"y" => return None,
            _ => skip_value(value)?,
        };
        if is_reply && transaction.is_some() {
            return transaction;
        }
    }
    None
}

fn read_bytes(mut input: &[u8]) -> Option<(&[u8], &[u8])> {
    let mut length = 0usize;
    let mut digits = 0;
    let leading_zero = input.starts_with(b"0");
    loop {
        let (&byte, rest) = input.split_first()?;
        match byte {
            b':' if digits != 0 => return rest.split_at_checked(length),
            b'0'..=b'9' if digits == 0 || (!leading_zero && digits < 19) => {
                length = length
                    .checked_mul(10)?
                    .checked_add(usize::from(byte - b'0'))?;
            }
            _ => return None,
        }
        input = rest;
        digits += 1;
    }
}

fn skip_value(mut rest: &[u8]) -> Option<&[u8]> {
    let mut depth = 0usize;
    loop {
        let (&byte, tail) = rest.split_first()?;
        rest = match byte {
            b'd' | b'l' => {
                depth += 1;
                tail
            }
            b'e' if depth > 0 => {
                depth -= 1;
                tail
            }
            b'i' => &tail[tail.iter().position(|&byte| byte == b'e')? + 1..],
            b'0'..=b'9' => read_bytes(rest)?.1,
            _ => return None,
        };
        if depth == 0 {
            return Some(rest);
        }
    }
}
