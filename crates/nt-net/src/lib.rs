//! UDP mux, transports, connect scheduler, bandwidth manager.

#![forbid(unsafe_code)]
pub mod bandwidth;
pub mod connect;
#[cfg(feature = "http-client")]
pub mod http_client;
pub mod http_proxy;
pub mod ipfilter;
pub mod lsd;
pub mod socks5;
pub mod udp;

/// Interface selection and bound sockets.
pub mod binding;
