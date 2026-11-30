//! SOCKS5 CONNECT and UDP ASSOCIATE (RFC 1928 and RFC 1929).
//!
//! The framing and reply parser in [`codec`] are independent of Tokio.

pub mod codec;
mod connector;
mod error;
mod udp;

pub use codec::{Credentials, DomainName, TargetAddr};
pub use connector::{Socks5Udp, connect, udp_associate};
pub use error::{CodecError, ReplyError, Socks5Error, Socks5UdpError};
pub use udp::{Socks5UdpDrops, Socks5UdpReceiver, Socks5UdpSender, Socks5UdpSocket};
