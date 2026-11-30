//! Sans-I/O HTTP CONNECT request framing and response parsing.

use std::{fmt, net::SocketAddr};

use super::{CodecError, ReplyError, TargetAddr};

/// Maximum bytes through the response's terminating empty line, inclusive.
pub const MAX_HEADER_BYTES: usize = 8 * 1024;
/// Maximum response header fields, excluding the status and terminating lines.
pub const MAX_HEADERS: usize = 64;

/// Validated HTTP Basic credentials. Both fields are redacted in Debug.
#[derive(Clone)]
pub struct Credentials {
    encoded: String,
}

impl Credentials {
    /// Encode credential octets as supplied. Control characters are invalid in
    /// either field, and a colon is invalid in the username.
    pub fn new(username: impl AsRef<[u8]>, password: impl AsRef<[u8]>) -> Result<Self, CodecError> {
        let username = username.as_ref();
        let password = password.as_ref();
        if username.iter().any(u8::is_ascii_control) || username.contains(&b':') {
            return Err(CodecError::InvalidUsername);
        }
        if password.iter().any(u8::is_ascii_control) {
            return Err(CodecError::InvalidPassword);
        }
        let bytes = username.iter().chain(b":").chain(password).copied();
        Ok(Self {
            encoded: encode_base64(bytes),
        })
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Credentials([redacted])")
    }
}

fn encode_base64(mut input: impl Iterator<Item = u8>) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let symbol = |index: u8| char::from(ALPHABET[usize::from(index)]);
    let mut output = String::new();
    while let Some(first) = input.next() {
        let second = input.next();
        let third = input.next();
        let b = second.unwrap_or(0);
        let c = third.unwrap_or(0);
        output.push(symbol(first >> 2));
        output.push(symbol(((first & 3) << 4) | (b >> 4)));
        output.push(second.map_or('=', |_| symbol(((b & 15) << 2) | (c >> 6))));
        output.push(third.map_or('=', |_| symbol(c & 63)));
    }
    output
}

/// Encode an HTTP/1.1 CONNECT request, optionally adding Basic authentication
/// and a User-Agent field. Use an IP target for literals and an ASCII hostname
/// (IDNA A-labels for internationalized names) for domain targets.
///
/// The returned bytes contain any supplied credentials in reversible form.
pub fn encode_request(
    target: &TargetAddr,
    auth: Option<&Credentials>,
    user_agent: Option<&str>,
) -> Result<Vec<u8>, CodecError> {
    let authority = match target {
        TargetAddr::Ip(ip, port) => SocketAddr::new(*ip, *port).to_string(),
        TargetAddr::Domain(name, port) => {
            let name = name.as_bytes();
            if !name
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'))
            {
                return Err(CodecError::InvalidHost);
            }
            let name = str::from_utf8(name).map_err(|_| CodecError::InvalidHost)?;
            format!("{name}:{port}")
        }
    };
    if user_agent.is_some_and(|value| !valid_field_value(value.as_bytes())) {
        return Err(CodecError::InvalidUserAgent);
    }

    let mut output = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if let Some(auth) = auth {
        output.push_str("Proxy-Authorization: Basic ");
        output.push_str(&auth.encoded);
        output.push_str("\r\n");
    }
    if let Some(value) = user_agent {
        output.push_str("User-Agent: ");
        output.push_str(value);
        output.push_str("\r\n");
    }
    output.push_str("\r\n");
    Ok(output.into_bytes())
}

/// Status after feeding a chunk to [`ReplyParser`].
#[derive(Debug, PartialEq, Eq)]
pub enum ParseStatus<'a> {
    NeedMore,
    /// A complete response with a 2xx status code.
    Done(u16),
    Error(&'a CodecError),
}

/// Incremental parser for a single CONNECT response. Accepts CRLF or LF.
/// Limits include the status line and final empty line in the byte count and
/// count every field towards [`MAX_HEADERS`], including repeated field names.
#[derive(Default)]
pub struct ReplyParser {
    line: Vec<u8>,
    received: usize,
    headers: usize,
    status: Option<u16>,
    proxy_authenticate: Option<Box<[u8]>>,
    result: Option<Result<u16, CodecError>>,
}

impl fmt::Debug for ReplyParser {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplyParser")
            .field("received", &self.received)
            .field("headers", &self.headers)
            .finish_non_exhaustive()
    }
}

impl ReplyParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Return the number of bytes consumed from this chunk and the parse status.
    /// Bytes after a complete header remain with the caller. Terminal statuses
    /// are sticky and consume zero bytes on subsequent calls.
    pub fn feed(&mut self, input: &[u8]) -> (usize, ParseStatus<'_>) {
        let mut consumed = 0;
        while self.result.is_none() && consumed < input.len() {
            let available = (input.len() - consumed).min(MAX_HEADER_BYTES - self.received);
            let chunk = &input[consumed..consumed + available];
            if let Some(end) = chunk.iter().position(|&b| b == b'\n') {
                self.line.extend_from_slice(&chunk[..end]);
                self.received += end + 1;
                consumed += end + 1;
                match self.finish_line() {
                    Ok(None) => self.line.clear(),
                    Ok(Some(code)) => self.result = Some(Ok(code)),
                    Err(error) => self.result = Some(Err(error)),
                }
            } else {
                self.line.extend_from_slice(chunk);
                self.received += chunk.len();
                consumed += chunk.len();
            }
            if self.result.is_none() && self.received == MAX_HEADER_BYTES {
                self.result = Some(Err(CodecError::HeadersTooLarge));
            }
        }

        let status = match &self.result {
            Some(Ok(code)) => ParseStatus::Done(*code),
            Some(Err(error)) => ParseStatus::Error(error),
            None => ParseStatus::NeedMore,
        };
        (consumed, status)
    }

    /// Return the final status or error, treating an incomplete response as EOF.
    pub fn finish(self) -> Result<u16, CodecError> {
        self.result.unwrap_or(Err(CodecError::Truncated))
    }

    fn finish_line(&mut self) -> Result<Option<u16>, CodecError> {
        let line = self.line.strip_suffix(b"\r").unwrap_or(&self.line);
        let Some(code) = self.status else {
            self.status = Some(parse_status_line(line)?);
            return Ok(None);
        };
        if line.is_empty() {
            return match code {
                200..=299 => Ok(Some(code)),
                407 => Err(CodecError::Reply(ReplyError::ProxyAuthRequired {
                    proxy_authenticate: self.proxy_authenticate.take(),
                })),
                _ => Err(CodecError::Reply(ReplyError::Status(code))),
            };
        }
        if self.headers == MAX_HEADERS {
            return Err(CodecError::TooManyHeaders);
        }
        self.headers += 1;
        let separator = line
            .iter()
            .position(|&b| b == b':')
            .ok_or(CodecError::InvalidHeader)?;
        let name = &line[..separator];
        let value = &line[separator + 1..];
        if name.is_empty() || !name.iter().copied().all(is_token) || !valid_field_value(value) {
            return Err(CodecError::InvalidHeader);
        }
        if code == 407
            && self.proxy_authenticate.is_none()
            && name.eq_ignore_ascii_case(b"Proxy-Authenticate")
        {
            self.proxy_authenticate = Some(value.trim_ascii().into());
        }
        Ok(None)
    }
}

fn parse_status_line(line: &[u8]) -> Result<u16, CodecError> {
    let rest = line
        .strip_prefix(b"HTTP/1.1 ")
        .or_else(|| line.strip_prefix(b"HTTP/1.0 "))
        .ok_or(CodecError::InvalidStatusLine)?;
    let (digits, reason) = rest
        .split_first_chunk::<3>()
        .ok_or(CodecError::InvalidStatusLine)?;
    if !digits.iter().all(u8::is_ascii_digit)
        || !(reason.is_empty() || reason.strip_prefix(b" ").is_some_and(valid_field_value))
    {
        return Err(CodecError::InvalidStatusLine);
    }
    Ok(digits
        .iter()
        .fold(0, |code, &digit| code * 10 + u16::from(digit - b'0')))
}

fn valid_field_value(value: &[u8]) -> bool {
    value
        .iter()
        .all(|&byte| byte == b'\t' || !byte.is_ascii_control())
}

fn is_token(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

#[cfg(test)]
mod tests;
