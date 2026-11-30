//! HTTP/1.x CONNECT over TCP, with optional Basic proxy authentication.
//!
//! The request encoder and response parser in [`codec`] are independent of Tokio.

pub mod codec;
mod connector;
mod error;

pub use crate::socks5::TargetAddr;
pub use codec::Credentials;
pub use connector::connect;
pub use error::{CodecError, HttpProxyError, ReplyError};
