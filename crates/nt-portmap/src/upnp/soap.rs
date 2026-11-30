use std::net::{IpAddr, Ipv4Addr};

use crate::Protocol;

use super::{Error, Service, child, document, http, text, validate_url};

const SOAP_NS: &str = "http://schemas.xmlsoap.org/soap/envelope/";
const CONTROL_NS: &str = "urn:schemas-upnp-org:control-1-0";

/// SOAP action to issue or expect in a response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SoapAction {
    /// Create or renew a mapping.
    AddPortMapping,
    /// Remove a mapping.
    DeletePortMapping,
    /// Read the external WAN address.
    GetExternalIPAddress,
}

impl SoapAction {
    /// Action name used on the wire.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AddPortMapping => "AddPortMapping",
            Self::DeletePortMapping => "DeletePortMapping",
            Self::GetExternalIPAddress => "GetExternalIPAddress",
        }
    }

    fn response_name(self) -> &'static str {
        match self {
            Self::AddPortMapping => "AddPortMappingResponse",
            Self::DeletePortMapping => "DeletePortMappingResponse",
            Self::GetExternalIPAddress => "GetExternalIPAddressResponse",
        }
    }
}

/// Parameters for an IGD SOAP request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SoapCommand {
    /// Create or renew a mapping for any remote host.
    AddPortMapping {
        /// Mapping transport protocol.
        proto: Protocol,
        /// Local port to forward to.
        internal_port: u16,
        /// Port to reserve on the gateway.
        external_port: u16,
        /// IPv4 address to forward to.
        client: Ipv4Addr,
        /// Lease length in seconds. Zero requests a permanent mapping on legacy services.
        lifetime: u32,
    },
    /// Delete a mapping for any remote host.
    DeletePortMapping {
        /// Mapping transport protocol.
        proto: Protocol,
        /// External port to remove.
        external_port: u16,
    },
    /// Query the WAN address.
    GetExternalIPAddress,
}

impl SoapCommand {
    /// Action corresponding to these parameters.
    pub const fn action(self) -> SoapAction {
        match self {
            Self::AddPortMapping { .. } => SoapAction::AddPortMapping,
            Self::DeletePortMapping { .. } => SoapAction::DeletePortMapping,
            Self::GetExternalIPAddress => SoapAction::GetExternalIPAddress,
        }
    }
}

/// UPnP error codes relevant to port mapping. Other codes are preserved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    /// External mapping already exists with conflicting parameters (718).
    ConflictInMappingEntry,
    /// The device accepts only a zero lease duration (725).
    OnlyPermanentLeasesSupported,
    /// The mapping does not exist (714).
    NoSuchEntryInArray,
    /// Another UPnP error code.
    Other(u16),
}

impl From<u16> for ErrorCode {
    fn from(code: u16) -> Self {
        match code {
            714 => Self::NoSuchEntryInArray,
            718 => Self::ConflictInMappingEntry,
            725 => Self::OnlyPermanentLeasesSupported,
            n => Self::Other(n),
        }
    }
}

/// Successful IGD control response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SoapResponse {
    /// AddPortMapping or DeletePortMapping completed successfully.
    Acknowledged,
    /// The gateway returned its external address.
    ExternalAddress(IpAddr),
}

/// Builds a complete HTTP/1.1 SOAP POST for a resolved control endpoint.
pub fn soap_request(service: &Service, command: SoapCommand) -> Result<Vec<u8>, Error> {
    validate_url(&service.control_url)?;
    let (host, target) = http::request_target(&service.control_url);
    let action = command.action().as_str();
    let namespace = service.kind.as_str();
    let args = match command {
        SoapCommand::AddPortMapping {
            proto,
            internal_port,
            external_port,
            client,
            lifetime,
        } => format!(
            "<NewRemoteHost></NewRemoteHost><NewExternalPort>{external_port}</NewExternalPort>\
             <NewProtocol>{}</NewProtocol><NewInternalPort>{internal_port}</NewInternalPort>\
             <NewInternalClient>{client}</NewInternalClient><NewEnabled>1</NewEnabled>\
             <NewPortMappingDescription>nertorrent</NewPortMappingDescription>\
             <NewLeaseDuration>{}</NewLeaseDuration>",
            proto.upnp_name(),
            lifetime.min(service.kind.lease_duration(lifetime))
        ),
        SoapCommand::DeletePortMapping {
            proto,
            external_port,
        } => format!(
            "<NewRemoteHost></NewRemoteHost><NewExternalPort>{external_port}</NewExternalPort>\
             <NewProtocol>{}</NewProtocol>",
            proto.upnp_name()
        ),
        SoapCommand::GetExternalIPAddress => String::new(),
    };
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\
         <s:Envelope xmlns:s=\"{SOAP_NS}\" s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\">\
         <s:Body><u:{action} xmlns:u=\"{namespace}\">{args}</u:{action}></s:Body></s:Envelope>"
    );
    Ok(format!(
        "POST {target} HTTP/1.1\r\nHost: {host}\r\nContent-Type: text/xml; charset=\"utf-8\"\r\n\
         SOAPAction: \"{namespace}#{action}\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()
    ).into_bytes())
}

/// Parses a complete HTTP SOAP response for an expected action.
/// HTTP 500 replies with a valid UPnP fault return a typed error.
pub fn parse_soap_response(bytes: &[u8], action: SoapAction) -> Result<SoapResponse, Error> {
    let (status, body) = http::decode_response(bytes, super::MAX_XML_BYTES)?;
    parse_soap_body(status, &body, action)
}

/// Parses an already framed SOAP body with its HTTP status and expected action.
pub fn parse_soap_body(
    status: u16,
    bytes: &[u8],
    action: SoapAction,
) -> Result<SoapResponse, Error> {
    parse_soap_body_with_limits(status, bytes, action, super::XmlLimits::default())
}

/// Parses an already framed SOAP response using explicit XML limits.
pub fn parse_soap_body_with_limits(
    status: u16,
    bytes: &[u8],
    action: SoapAction,
    limits: super::XmlLimits,
) -> Result<SoapResponse, Error> {
    if bytes.len() > limits.body_bytes() {
        return Err(Error::TooLarge);
    }
    let success = (200..300).contains(&status);
    match parse_body(bytes, action, limits) {
        Err(err @ (Error::Fault(_) | Error::TooLarge)) => Err(err),
        _ if !success => Err(Error::HttpStatus(status)),
        result => result,
    }
}

fn parse_body(
    bytes: &[u8],
    action: SoapAction,
    limits: super::XmlLimits,
) -> Result<SoapResponse, Error> {
    let doc = document(bytes, limits)?;
    let root = doc.root_element();
    if !root.has_tag_name((SOAP_NS, "Envelope")) {
        return Err(Error::Soap);
    }
    let body = root
        .children()
        .find(|node| node.has_tag_name((SOAP_NS, "Body")))
        .ok_or(Error::Soap)?;
    let mut elements = body.children().filter(|node| node.is_element());
    let response = elements.next().ok_or(Error::Soap)?;
    if elements.next().is_some() {
        return Err(Error::Soap);
    }

    if response.has_tag_name((SOAP_NS, "Fault")) {
        let detail = child(response, "detail").ok_or(Error::Soap)?;
        let fault = detail
            .children()
            .find(|node| node.has_tag_name((CONTROL_NS, "UPnPError")))
            .ok_or(Error::Soap)?;
        let code = text(child(fault, "errorCode").ok_or(Error::Soap)?)?
            .parse::<u16>()
            .map_err(|_| Error::Soap)?;
        return Err(Error::Fault(code.into()));
    }

    if response.tag_name().name() != action.response_name() {
        return Err(Error::Soap);
    }
    if action == SoapAction::GetExternalIPAddress {
        let addr = text(child(response, "NewExternalIPAddress").ok_or(Error::Soap)?)?
            .parse()
            .map_err(|_| Error::Soap)?;
        return Ok(SoapResponse::ExternalAddress(addr));
    }
    Ok(SoapResponse::Acknowledged)
}
