//! Sans-IO port forwarding. The protocol modules encode and decode messages.
//! Drive the mapper with caller-supplied time and UDP/HTTP responses.

#![forbid(unsafe_code)]

pub mod mapper;
pub mod natpmp;
pub mod pcp;
pub mod upnp;

#[cfg(test)]
mod tests;

/// Transport protocol of a forwarded port.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Protocol {
    /// Transmission Control Protocol.
    Tcp,
    /// User Datagram Protocol.
    Udp,
}

impl Protocol {
    fn natpmp_opcode(self) -> u8 {
        match self {
            Self::Udp => 1,
            Self::Tcp => 2,
        }
    }

    fn ip_number(self) -> u8 {
        match self {
            Self::Tcp => 6,
            Self::Udp => 17,
        }
    }

    fn upnp_name(self) -> &'static str {
        match self {
            Self::Tcp => "TCP",
            Self::Udp => "UDP",
        }
    }
}
