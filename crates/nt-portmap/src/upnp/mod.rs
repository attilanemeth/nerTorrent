//! UPnP Internet Gateway Device discovery and control messages.

mod http;
mod soap;

use std::net::{Ipv4Addr, SocketAddrV4};

use roxmltree::{Document, Node, ParsingOptions};
use url::Url;

pub use http::MAX_HTTP_BYTES;
pub use soap::{
    ErrorCode, SoapAction, SoapCommand, SoapResponse, parse_soap_body, parse_soap_body_with_limits,
    parse_soap_response, soap_request,
};

pub(crate) use http::{decode_response, get};

/// IPv4 multicast endpoint for SSDP discovery.
pub const SSDP_DEST: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(239, 255, 255, 250), 1900);
/// Maximum size of an SSDP datagram.
pub const MAX_SSDP_BYTES: usize = 8 * 1024;
/// Maximum decoded size of a description XML or SOAP document.
pub const MAX_XML_BYTES: usize = 64 * 1024;
/// Maximum XML element depth, including the root.
pub const MAX_XML_DEPTH: usize = 64;
/// Maximum XML document tree nodes, including the synthetic document node.
pub const MAX_XML_NODES: u32 = 4096;

/// XML limits, each capped at its corresponding parser maximum.
#[derive(Debug, Clone, Copy)]
pub struct XmlLimits {
    /// Maximum XML document bytes.
    pub bytes: usize,
    /// Maximum element depth.
    pub depth: usize,
    /// Maximum parsed tree nodes.
    pub nodes: u32,
}

impl XmlLimits {
    pub(super) fn body_bytes(self) -> usize {
        self.bytes.min(MAX_XML_BYTES)
    }
}

impl Default for XmlLimits {
    fn default() -> Self {
        Self {
            bytes: MAX_XML_BYTES,
            depth: MAX_XML_DEPTH,
            nodes: MAX_XML_NODES,
        }
    }
}

const MAX_URL_BYTES: usize = 2048;
const WAN_IP_V2_MAX_LEASE: u32 = 604_800;

/// A discovery target for an IGD or a supported WAN connection service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchTarget {
    /// InternetGatewayDevice version 1.
    IgdV1,
    /// InternetGatewayDevice version 2.
    IgdV2,
    /// A supported WAN connection service.
    Service(ServiceType),
}

impl SearchTarget {
    /// All supported search targets.
    pub const ALL: [Self; 5] = [
        Self::IgdV1,
        Self::IgdV2,
        Self::Service(ServiceType::WanIpV1),
        Self::Service(ServiceType::WanIpV2),
        Self::Service(ServiceType::WanPppV1),
    ];

    /// The exact SSDP ST value for this target.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::IgdV1 => "urn:schemas-upnp-org:device:InternetGatewayDevice:1",
            Self::IgdV2 => "urn:schemas-upnp-org:device:InternetGatewayDevice:2",
            Self::Service(service) => service.as_str(),
        }
    }
}

/// A WAN connection service that implements port mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ServiceType {
    /// WANPPPConnection version 1.
    WanPppV1,
    /// WANIPConnection version 1.
    WanIpV1,
    /// WANIPConnection version 2.
    WanIpV2,
}

impl ServiceType {
    /// The service type URN used as the SOAP action namespace.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WanPppV1 => "urn:schemas-upnp-org:service:WANPPPConnection:1",
            Self::WanIpV1 => "urn:schemas-upnp-org:service:WANIPConnection:1",
            Self::WanIpV2 => "urn:schemas-upnp-org:service:WANIPConnection:2",
        }
    }
}

impl ServiceType {
    pub(crate) fn lease_duration(self, requested: u32) -> u32 {
        match (self, requested) {
            // WANIPConnection:2 §2.3.16 treats a zero on the wire as the maximum lease.
            (Self::WanIpV2, 0) => WAN_IP_V2_MAX_LEASE,
            (Self::WanIpV2, lifetime) => lifetime.min(WAN_IP_V2_MAX_LEASE),
            (_, lifetime) => lifetime,
        }
    }
}

/// Builds an IPv4 SSDP M-SEARCH datagram with a two-second response window.
pub fn search_request(target: SearchTarget) -> Vec<u8> {
    format!(
        "M-SEARCH * HTTP/1.1\r\nHOST: {SSDP_DEST}\r\nMAN: \"ssdp:discover\"\r\nMX: 2\r\nST: {}\r\n\r\n",
        target.as_str()
    )
    .into_bytes()
}

/// The required headers from a successful SSDP response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveryResponse<'a> {
    /// Absolute description URL.
    pub location: Url,
    /// Search target echoed by the responder.
    pub st: &'a str,
    /// Unique service name of the responder.
    pub usn: &'a str,
}

/// The selected WAN connection service and its resolved control endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Service {
    /// Service type advertised by the device description.
    pub kind: ServiceType,
    /// Absolute HTTP(S) SOAP endpoint.
    pub control_url: Url,
}

/// A rejected UPnP device or message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// A message, XML document, URL, or XML tree exceeded its size limit.
    #[error("UPnP size limit exceeded")]
    TooLarge,
    /// An HTTP status line, header, or body framing was invalid.
    #[error("invalid UPnP HTTP message")]
    Http,
    /// The device returned a non-success HTTP status without a usable SOAP fault.
    #[error("UPnP HTTP status {0}")]
    HttpStatus(u16),
    /// A required SSDP header was missing or empty.
    #[error("missing SSDP header {0}")]
    MissingHeader(&'static str),
    /// The advertised endpoint was not a valid HTTP(S) URL.
    #[error("invalid UPnP URL")]
    Url,
    /// The document was not supported well-formed UTF-8 XML.
    #[error("invalid UPnP XML")]
    Xml,
    /// No supported WAN service with a usable control URL was found.
    #[error("no supported UPnP WAN connection service")]
    NoService,
    /// The SOAP body did not contain the expected response or fault.
    #[error("unexpected UPnP SOAP body")]
    Soap,
    /// The gateway returned a UPnP error code.
    #[error("UPnP SOAP fault: {0:?}")]
    Fault(ErrorCode),
}

/// Parses a successful SSDP search reply with case-insensitive header names.
pub fn parse_ssdp_response(bytes: &[u8]) -> Result<DiscoveryResponse<'_>, Error> {
    if bytes.len() > MAX_SSDP_BYTES {
        return Err(Error::TooLarge);
    }
    let (status, headers, body) = http::split_response(bytes)?;
    if status != 200 {
        return Err(Error::HttpStatus(status));
    }
    if !body.is_empty() {
        return Err(Error::Http);
    }

    let mut location = None;
    let mut st = None;
    let mut usn = None;
    for header in http::headers(headers) {
        let (name, value) = header?;
        if name.eq_ignore_ascii_case("location") {
            http::unique(&mut location, value)?;
        } else if name.eq_ignore_ascii_case("st") {
            http::unique(&mut st, value)?;
        } else if name.eq_ignore_ascii_case("usn") {
            http::unique(&mut usn, value)?;
        }
    }
    Ok(DiscoveryResponse {
        location: parse_url(required_header(location, "LOCATION")?, None)?,
        st: required_header(st, "ST")?,
        usn: required_header(usn, "USN")?,
    })
}

fn required_header<'a>(value: Option<&'a str>, name: &'static str) -> Result<&'a str, Error> {
    value
        .filter(|value| !value.is_empty())
        .ok_or(Error::MissingHeader(name))
}

/// Parses an IGD device description and resolves its preferred control URL.
/// WANIPConnection version 2 takes precedence over version 1 and WANPPPConnection.
pub fn parse_description(bytes: &[u8], location: &Url) -> Result<Service, Error> {
    parse_description_with_limits(bytes, location, XmlLimits::default())
}

/// Parses a device description with explicit XML limits.
pub fn parse_description_with_limits(
    bytes: &[u8],
    location: &Url,
    limits: XmlLimits,
) -> Result<Service, Error> {
    validate_url(location)?;
    let doc = document(bytes, limits)?;
    let root = doc.root_element();
    if root.tag_name().name() != "root" {
        return Err(Error::Xml);
    }
    let base = match child(root, "URLBase").map(text).transpose()? {
        Some(value) if !value.is_empty() => parse_url(&value, None)?,
        _ => location.clone(),
    };
    let mut best: Option<Service> = None;
    let mut invalid_url = None;
    for node in root.descendants().filter(|node| {
        node.is_element()
            && node.tag_name().name() == "service"
            && node
                .parent_element()
                .is_some_and(|parent| parent.tag_name().name() == "serviceList")
    }) {
        let (Some(kind), Some(control)) = (child(node, "serviceType"), child(node, "controlURL"))
        else {
            continue;
        };
        let kind = text(kind)?;
        let Some(kind) = [
            ServiceType::WanIpV2,
            ServiceType::WanIpV1,
            ServiceType::WanPppV1,
        ]
        .into_iter()
        .find(|candidate| candidate.as_str() == kind) else {
            continue;
        };
        if best.as_ref().is_some_and(|best| best.kind >= kind) {
            continue;
        }
        match parse_url(&text(control)?, Some(&base)) {
            Ok(control_url) => best = Some(Service { kind, control_url }),
            Err(err) => invalid_url = Some(err),
        }
    }
    best.ok_or(invalid_url.unwrap_or(Error::NoService))
}

fn parse_url(value: &str, base: Option<&Url>) -> Result<Url, Error> {
    if value.len() > MAX_URL_BYTES {
        return Err(Error::TooLarge);
    }
    if value.is_empty()
        || value
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte == b' ' || byte == b'\\')
    {
        return Err(Error::Url);
    }
    let url = match base {
        Some(base) => base.join(value),
        None => Url::parse(value),
    }
    .map_err(|_| Error::Url)?;
    validate_url(&url)?;
    Ok(url)
}

fn validate_url(url: &Url) -> Result<(), Error> {
    if url.as_str().len() > MAX_URL_BYTES {
        return Err(Error::TooLarge);
    }
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.port() == Some(0)
    {
        return Err(Error::Url);
    }
    Ok(())
}

fn document(bytes: &[u8], limits: XmlLimits) -> Result<Document<'_>, Error> {
    if bytes.len() > limits.body_bytes() {
        return Err(Error::TooLarge);
    }
    let text = std::str::from_utf8(bytes).map_err(|_| Error::Xml)?;
    check_xml_depth(text, limits.depth.min(MAX_XML_DEPTH))?;
    let options = ParsingOptions {
        allow_dtd: false,
        nodes_limit: limits.nodes.min(MAX_XML_NODES),
        ..ParsingOptions::default()
    };
    Document::parse_with_options(text, options).map_err(|err| match err {
        roxmltree::Error::NodesLimitReached => Error::TooLarge,
        _ => Error::Xml,
    })
}

// roxmltree's tokenizer descends recursively. Bound nesting before it sees the XML.
fn check_xml_depth(mut input: &str, max_depth: usize) -> Result<(), Error> {
    let mut depth: usize = 0;
    while let Some((_, markup)) = input.split_once('<') {
        let skip = if markup.starts_with("!--") {
            Some(("-->", 3))
        } else if markup.starts_with("![CDATA[") {
            Some(("]]>", 8))
        } else if markup.starts_with('?') {
            Some(("?>", 1))
        } else if markup.starts_with('!') {
            return Err(Error::Xml);
        } else {
            None
        };
        if let Some((end, start)) = skip {
            (_, input) = markup[start..].split_once(end).ok_or(Error::Xml)?;
            continue;
        }

        let mut quote = None;
        let end = markup
            .bytes()
            .position(|byte| match quote {
                Some(open) if byte == open => {
                    quote = None;
                    false
                }
                Some(_) => false,
                None if matches!(byte, b'\'' | b'"') => {
                    quote = Some(byte);
                    false
                }
                None => byte == b'>',
            })
            .ok_or(Error::Xml)?;
        let tag = &markup[..end];
        if tag.starts_with('/') {
            depth = depth.checked_sub(1).ok_or(Error::Xml)?;
        } else {
            if depth >= max_depth {
                return Err(Error::TooLarge);
            }
            depth += usize::from(!tag.ends_with('/'));
        }
        input = &markup[end + 1..];
    }
    Ok(())
}

fn child<'a, 'input>(node: Node<'a, 'input>, name: &str) -> Option<Node<'a, 'input>> {
    node.children()
        .find(|child| child.is_element() && child.tag_name().name() == name)
}

fn text(node: Node<'_, '_>) -> Result<String, Error> {
    let mut value = String::new();
    for child in node.children() {
        if child.is_element() {
            return Err(Error::Xml);
        }
        if child.is_text() {
            value.push_str(child.text().unwrap_or_default());
        }
    }
    Ok(value.trim().to_owned())
}

#[cfg(test)]
mod limit_tests {
    use super::*;

    #[test]
    fn xml_bytes_depth_and_nodes_at_their_boundaries() {
        for bytes in [6, 7, 8] {
            let mut body = b"<r/>".to_vec();
            body.resize(bytes, b' ');
            let limits = XmlLimits {
                bytes: 7,
                ..XmlLimits::default()
            };
            assert_eq!(document(&body, limits).is_ok(), bytes <= 7);
        }
        for children in [MAX_XML_DEPTH - 2, MAX_XML_DEPTH - 1, MAX_XML_DEPTH] {
            let body = format!(
                "{}<leaf/>{}",
                "<n>".repeat(children),
                "</n>".repeat(children)
            );
            assert_eq!(
                document(body.as_bytes(), XmlLimits::default()).is_ok(),
                children < MAX_XML_DEPTH
            );
        }
        for nodes in [MAX_XML_NODES - 1, MAX_XML_NODES, MAX_XML_NODES + 1] {
            let body = format!("<r>{}</r>", "<n/>".repeat(nodes as usize - 2));
            assert_eq!(
                document(body.as_bytes(), XmlLimits::default()).is_ok(),
                nodes <= MAX_XML_NODES
            );
        }
    }
}
