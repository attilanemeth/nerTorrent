use std::borrow::Cow;

use url::{Position, Url};

use super::{Error, MAX_XML_BYTES, validate_url};

const MAX_HEADERS: usize = 8 * 1024;
/// Maximum size of a complete, encoded HTTP response passed to the parsers.
pub const MAX_HTTP_BYTES: usize = MAX_XML_BYTES + 2 * MAX_HEADERS;

pub(super) fn request_target(url: &Url) -> (&str, &str) {
    (
        &url[Position::BeforeHost..Position::AfterPort],
        &url[Position::BeforePath..],
    )
}

pub(crate) fn get(url: &Url) -> Result<Vec<u8>, Error> {
    validate_url(url)?;
    let (host, target) = request_target(url);
    Ok(format!("GET {target} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n").into_bytes())
}

pub(super) fn split_response(bytes: &[u8]) -> Result<(u16, &str, &[u8]), Error> {
    let end = bytes
        .windows(4)
        .position(|part| part == b"\r\n\r\n")
        .ok_or(Error::Http)?;
    if end > MAX_HEADERS {
        return Err(Error::TooLarge);
    }
    let head = std::str::from_utf8(&bytes[..end]).map_err(|_| Error::Http)?;
    let (status_line, headers) = head.split_once("\r\n").unwrap_or((head, ""));
    let mut status = status_line.splitn(3, ' ');
    if !matches!(status.next(), Some("HTTP/1.0" | "HTTP/1.1")) {
        return Err(Error::Http);
    }
    let code = status
        .next()
        .filter(|code| code.len() == 3 && code.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|code| code.parse::<u16>().ok())
        .filter(|code| (100..=599).contains(code))
        .ok_or(Error::Http)?;
    if status
        .next()
        .is_some_and(|reason| reason.bytes().any(invalid_value_byte))
    {
        return Err(Error::Http);
    }
    Ok((code, headers, &bytes[end + 4..]))
}

fn invalid_value_byte(byte: u8) -> bool {
    byte != b'\t' && byte.is_ascii_control()
}

pub(super) fn headers(head: &str) -> impl Iterator<Item = Result<(&str, &str), Error>> {
    head.split_terminator("\r\n").map(|line| {
        let (name, value) = line.split_once(':').ok_or(Error::Http)?;
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
            || value.bytes().any(invalid_value_byte)
        {
            return Err(Error::Http);
        }
        Ok((name, value.trim_matches([' ', '\t'])))
    })
}

pub(super) fn unique<'a>(slot: &mut Option<&'a str>, value: &'a str) -> Result<(), Error> {
    if slot.replace(value).is_some() {
        Err(Error::Http)
    } else {
        Ok(())
    }
}

pub(crate) fn decode_response(
    bytes: &[u8],
    max_body_bytes: usize,
) -> Result<(u16, Cow<'_, [u8]>), Error> {
    if bytes.len() > MAX_HTTP_BYTES {
        return Err(Error::TooLarge);
    }
    let (status, head, body) = split_response(bytes)?;
    let mut length = None;
    let mut transfer = None;
    for header in headers(head) {
        let (name, value) = header?;
        if name.eq_ignore_ascii_case("Content-Length") {
            unique(&mut length, value)?;
        } else if name.eq_ignore_ascii_case("Transfer-Encoding") {
            unique(&mut transfer, value)?;
        } else if name.eq_ignore_ascii_case("Content-Encoding")
            && !value.eq_ignore_ascii_case("identity")
        {
            return Err(Error::Http);
        }
    }
    if let Some(transfer) = transfer {
        if length.is_some() || !transfer.eq_ignore_ascii_case("chunked") {
            return Err(Error::Http);
        }
        return decode_chunks(body, max_body_bytes).map(|body| (status, Cow::Owned(body)));
    }
    if let Some(length) = length {
        if length.is_empty() || !length.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Error::Http);
        }
        let declared: usize = length.parse().map_err(|_| Error::Http)?;
        if declared > max_body_bytes {
            return Err(Error::TooLarge);
        }
        if declared != body.len() {
            return Err(Error::Http);
        }
    }
    if body.len() > max_body_bytes {
        return Err(Error::TooLarge);
    }
    Ok((status, Cow::Borrowed(body)))
}

fn decode_chunks(mut input: &[u8], max_body_bytes: usize) -> Result<Vec<u8>, Error> {
    let mut body = Vec::new();
    loop {
        let end = input
            .windows(2)
            .position(|window| window == b"\r\n")
            .ok_or(Error::Http)?;
        let line = std::str::from_utf8(&input[..end]).map_err(|_| Error::Http)?;
        let size = line
            .split(';')
            .next()
            .filter(|size| !size.is_empty() && size.bytes().all(|b| b.is_ascii_hexdigit()))
            .ok_or(Error::Http)?;
        let size = usize::from_str_radix(size, 16).map_err(|_| Error::TooLarge)?;
        input = &input[end + 2..];
        if size == 0 {
            if input == b"\r\n" {
                return Ok(body);
            }
            let trailer = input.strip_suffix(b"\r\n\r\n").ok_or(Error::Http)?;
            if trailer.len() > MAX_HEADERS {
                return Err(Error::TooLarge);
            }
            for header in headers(std::str::from_utf8(trailer).map_err(|_| Error::Http)?) {
                header?;
            }
            return Ok(body);
        }
        if size > max_body_bytes - body.len() {
            return Err(Error::TooLarge);
        }
        body.extend_from_slice(input.get(..size).ok_or(Error::Http)?);
        input = input[size..].strip_prefix(b"\r\n").ok_or(Error::Http)?;
    }
}
