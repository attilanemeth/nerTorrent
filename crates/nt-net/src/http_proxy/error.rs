use std::{fmt, io};

/// Rejection reported by an HTTP CONNECT proxy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplyError {
    ProxyAuthRequired {
        /// First Proxy-Authenticate field value, with surrounding spaces and
        /// tabs removed. The response header byte limit also bounds this value.
        proxy_authenticate: Option<Box<[u8]>>,
    },
    Status(u16),
}

impl fmt::Display for ReplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ProxyAuthRequired { .. } => f.write_str("proxy authentication required (407)"),
            Self::Status(code) => write!(f, "CONNECT rejected (status {code:03})"),
        }
    }
}

impl std::error::Error for ReplyError {}

/// Invalid CONNECT request or response framing, or a proxy rejection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodecError {
    InvalidHost,
    InvalidUsername,
    InvalidPassword,
    InvalidUserAgent,
    InvalidStatusLine,
    InvalidHeader,
    HeadersTooLarge,
    TooManyHeaders,
    Truncated,
    Reply(ReplyError),
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidHost => f.write_str("invalid HTTP CONNECT host"),
            Self::InvalidUsername => f.write_str("invalid HTTP Basic username"),
            Self::InvalidPassword => f.write_str("invalid HTTP Basic password"),
            Self::InvalidUserAgent => f.write_str("invalid HTTP User-Agent value"),
            Self::InvalidStatusLine => f.write_str("invalid HTTP CONNECT status line"),
            Self::InvalidHeader => f.write_str("invalid HTTP CONNECT response header"),
            Self::HeadersTooLarge => f.write_str("HTTP CONNECT response exceeds 8 KiB"),
            Self::TooManyHeaders => f.write_str("HTTP CONNECT response exceeds 64 header fields"),
            Self::Truncated => f.write_str("truncated HTTP CONNECT response"),
            Self::Reply(error) => write!(f, "HTTP proxy reply: {error}"),
        }
    }
}

impl std::error::Error for CodecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Reply(error) => Some(error),
            _ => None,
        }
    }
}

/// Failure to establish an HTTP CONNECT tunnel.
#[derive(Debug)]
pub enum HttpProxyError {
    Io(io::Error),
    Protocol(CodecError),
    Timeout,
}

impl fmt::Display for HttpProxyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "HTTP proxy I/O error: {error}"),
            Self::Protocol(error) => error.fmt(f),
            Self::Timeout => f.write_str("HTTP CONNECT setup timed out"),
        }
    }
}

impl std::error::Error for HttpProxyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Protocol(error) => Some(error),
            Self::Timeout => None,
        }
    }
}

impl From<io::Error> for HttpProxyError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<CodecError> for HttpProxyError {
    fn from(error: CodecError) -> Self {
        Self::Protocol(error)
    }
}
