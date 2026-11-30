use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use proptest::prelude::*;

use crate::{Protocol, natpmp, pcp, upnp};

const LOCATION: &str = "http://192.168.1.1:5000/router/igd.xml";
const WANIP: &[u8] = include_bytes!("../tests/fixtures/wanip-v1.xml");
const WANPPP: &[u8] = include_bytes!("../tests/fixtures/wanppp-v1.xml");

const PCP_REQUEST: [u8; 60] = [
    2, 1, 0, 0, 0, 0, 0, 120, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 255, 255, 192, 168, 1, 10, 1, 2, 3, 4,
    5, 6, 7, 8, 9, 10, 11, 12, 6, 0, 0, 0, 0x1a, 0xe1, 0x1a, 0xe2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0,
];
const PCP_RESPONSE: [u8; 60] = [
    2, 129, 0, 0, 0, 0, 0, 90, 0, 0, 0, 42, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6,
    7, 8, 9, 10, 11, 12, 6, 0, 0, 0, 0x1a, 0xe1, 0x23, 0x28, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 255,
    255, 203, 0, 113, 2,
];

#[test]
fn natpmp_vectors() {
    use natpmp::{DecodeError, Payload, ResultCode};

    assert_eq!(natpmp::external_address_request(), [0, 0]);
    assert_eq!(
        natpmp::map_request(Protocol::Udp, 6881, 9000, 120),
        [0, 1, 0, 0, 0x1a, 0xe1, 0x23, 0x28, 0, 0, 0, 120],
    );
    assert_eq!(
        natpmp::map_request(Protocol::Tcp, 6881, 9000, 0),
        [0, 2, 0, 0, 0x1a, 0xe1, 0, 0, 0, 0, 0, 0],
    );
    assert_eq!(
        natpmp::decode_response(&[0, 128, 0, 0, 0, 0, 4, 0, 203, 0, 113, 2]).unwrap(),
        natpmp::Response {
            result: ResultCode::Success,
            epoch: 1024,
            payload: Payload::ExternalAddress(Ipv4Addr::new(203, 0, 113, 2)),
        },
    );
    let mut mapping = [
        0, 130, 0, 0, 0, 0, 4, 0, 0x1a, 0xe1, 0x23, 0x28, 0, 0, 0, 120,
    ];
    assert_eq!(
        natpmp::decode_response(&mapping).unwrap().payload,
        Payload::Mapping {
            proto: Protocol::Tcp,
            internal_port: 6881,
            external_port: 9000,
            lifetime: 120
        },
    );
    mapping[3] = 4;
    mapping[10..].fill(0);
    assert_eq!(
        natpmp::decode_response(&mapping).unwrap().result,
        ResultCode::OutOfResources
    );
    mapping[3] = 22;
    assert_eq!(
        natpmp::decode_response(&mapping).unwrap().result,
        ResultCode::Unknown(22)
    );
    assert_eq!(
        natpmp::decode_response(&mapping[..15]),
        Err(DecodeError::Length)
    );
    assert_eq!(
        natpmp::decode_response(&[0, 0, 0, 1, 0, 0, 0, 4])
            .unwrap()
            .payload,
        Payload::VersionError
    );
    assert_eq!(
        natpmp::decode_response(&[0, 1, 0, 0, 0, 0, 0, 0]),
        Err(DecodeError::Opcode(1))
    );
}

#[test]
fn pcp_vectors_and_options() {
    use pcp::{DecodeError, ResultCode};

    let mut request = pcp::MapRequest {
        client_addr: Ipv4Addr::new(192, 168, 1, 10).into(),
        nonce: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
        proto: Protocol::Tcp,
        internal_port: 6881,
        external_port: 6882,
        external_addr: None,
        lifetime: 120,
    };
    assert_eq!(request.to_bytes(), PCP_REQUEST);
    request.client_addr = "2001:db8::10".parse().unwrap();
    assert_eq!(
        &request.to_bytes()[8..24],
        &[32, 1, 13, 184, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 16]
    );

    let response = pcp::decode_response(&PCP_RESPONSE).unwrap();
    assert_eq!(response.result, ResultCode::Success);
    assert_eq!(response.lifetime, 90);
    assert_eq!(response.epoch, 42);
    assert_eq!(
        response.mapping.unwrap(),
        pcp::Mapping {
            nonce: request.nonce,
            protocol_number: 6,
            internal_port: 6881,
            external_port: 9000,
            external_addr: Ipv4Addr::new(203, 0, 113, 2).into(),
        }
    );

    let mut refused = PCP_RESPONSE;
    refused[3] = 12;
    assert_eq!(
        pcp::decode_response(&refused).unwrap().result,
        ResultCode::AddressMismatch
    );
    let mut unsupported = [0; 24];
    unsupported[..4].copy_from_slice(&[3, 129, 0, 1]);
    assert_eq!(
        pcp::decode_response(&unsupported).unwrap(),
        pcp::MapResponse {
            version: 3,
            result: ResultCode::UnsupportedVersion,
            epoch: 0,
            lifetime: 0,
            mapping: None,
        }
    );
    unsupported[1] = 128;
    assert_eq!(
        pcp::decode_response(&unsupported),
        Err(DecodeError::Opcode(128))
    );
    assert_eq!(
        pcp::decode_response(&PCP_RESPONSE[..24]),
        Err(DecodeError::Length)
    );

    let mut options = PCP_RESPONSE.to_vec();
    options.extend_from_slice(&[190, 0, 0, 1, 42, 0, 0, 0]);
    assert_eq!(pcp::decode_response(&options).unwrap(), response);
    options[63] = 5;
    assert_eq!(
        pcp::decode_response(&options),
        Err(DecodeError::OptionLength)
    );
}

#[test]
fn ssdp_and_router_descriptions() {
    use upnp::{SearchTarget, ServiceType};

    let response = upnp::parse_ssdp_response(
        b"HTTP/1.1 200 OK\r\nCache-Control: max-age=1800\r\nLocation: http://192.168.1.1:5000/router/igd.xml\r\n\
          ST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\
          USN: uuid:igd::urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n",
    ).unwrap();
    assert_eq!(response.location.as_str(), LOCATION);
    assert_eq!(response.st, SearchTarget::IgdV1.as_str());
    assert!(response.usn.starts_with("uuid:igd::"));
    assert_eq!(upnp::search_request(SearchTarget::IgdV2), b"M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 2\r\nST: urn:schemas-upnp-org:device:InternetGatewayDevice:2\r\n\r\n");
    assert_eq!(SearchTarget::ALL.len(), 5);

    let service = upnp::parse_description(WANIP, &response.location).unwrap();
    assert_eq!(service.kind, ServiceType::WanIpV1);
    assert_eq!(
        service.control_url.as_str(),
        "http://192.168.1.1:5000/upnp/control/WANIPConn1?side=wan&id=1"
    );

    let service = upnp::parse_description(WANPPP, &response.location).unwrap();
    assert_eq!(service.kind, ServiceType::WanPppV1);
    assert_eq!(
        service.control_url.as_str(),
        "http://192.168.1.1:49000/links/pppoe/WANPPPConn1"
    );

    let v2 = std::str::from_utf8(WANIP)
        .unwrap()
        .replace("WANIPConnection:1", "WANIPConnection:2")
        .replace(
            "../upnp/control/WANIPConn1?side=wan&amp;id=1",
            "http://192.168.1.1:80/ctl",
        );
    let service = upnp::parse_description(v2.as_bytes(), &response.location).unwrap();
    assert_eq!(service.kind, ServiceType::WanIpV2);
    assert_eq!(service.control_url.as_str(), "http://192.168.1.1/ctl");
}

#[test]
fn oversized_and_malformed_discovery_inputs() {
    use upnp::Error;

    let location = LOCATION.parse().unwrap();
    assert_eq!(
        upnp::parse_ssdp_response(&vec![0; upnp::MAX_SSDP_BYTES + 1]),
        Err(Error::TooLarge)
    );
    assert_eq!(
        upnp::parse_ssdp_response(b"HTTP/1.0 200 OK\r\n\r\n"),
        Err(Error::MissingHeader("LOCATION"))
    );
    assert_eq!(
        upnp::parse_ssdp_response(
            b"HTTP/1.1 200 OK\r\nLocation: http://a/\r\nlocation: http://b/\r\n\r\n"
        ),
        Err(Error::Http)
    );
    assert_eq!(
        upnp::parse_description(&vec![0; upnp::MAX_XML_BYTES + 1], &location),
        Err(Error::TooLarge)
    );
    assert_eq!(
        upnp::parse_description(
            b"<!DOCTYPE root [<!ENTITY leak SYSTEM 'file:///etc/passwd'>]><root>&leak;</root>",
            &location
        ),
        Err(Error::Xml)
    );
    assert_eq!(
        upnp::parse_description(b"<root><serviceList></root>", &location),
        Err(Error::Xml)
    );

    let deep = format!("<root>{}{}</root>", "<a>".repeat(5000), "</a>".repeat(5000));
    assert_eq!(
        upnp::parse_description(deep.as_bytes(), &location),
        Err(Error::TooLarge)
    );
}

#[test]
fn soap_request_golden_bytes() {
    let service = upnp::Service {
        kind: upnp::ServiceType::WanIpV1,
        control_url: "http://192.168.1.1:5000/control?x=1".parse().unwrap(),
    };
    let cases = [
        (
            upnp::SoapCommand::AddPortMapping {
                proto: Protocol::Tcp,
                internal_port: 6881,
                external_port: 9000,
                client: Ipv4Addr::new(192, 168, 1, 10),
                lifetime: 120,
            },
            include_str!("../tests/fixtures/soap-add.http"),
        ),
        (
            upnp::SoapCommand::DeletePortMapping {
                proto: Protocol::Udp,
                external_port: 9000,
            },
            include_str!("../tests/fixtures/soap-delete.http"),
        ),
        (
            upnp::SoapCommand::GetExternalIPAddress,
            include_str!("../tests/fixtures/soap-address.http"),
        ),
    ];
    for (command, expected) in cases {
        let (headers, body) = expected.trim_end().split_once("\n\n").unwrap();
        let expected = format!("{}\r\n\r\n{body}", headers.replace('\n', "\r\n"));
        assert_eq!(
            upnp::soap_request(&service, command).unwrap(),
            expected.as_bytes()
        );
    }
}

#[test]
fn wanip_v2_bounds_leases_and_preserves_the_zero_wire_value() {
    let kind = upnp::ServiceType::WanIpV2;
    let service = upnp::Service {
        kind,
        control_url: LOCATION.parse().unwrap(),
    };
    for (requested, wire) in [(u32::MAX, 604_800), (0, 0)] {
        let command = upnp::SoapCommand::AddPortMapping {
            proto: Protocol::Tcp,
            internal_port: 6881,
            external_port: 9000,
            client: Ipv4Addr::new(192, 168, 1, 10),
            lifetime: requested,
        };
        let bytes = upnp::soap_request(&service, command).unwrap();
        let request = std::str::from_utf8(&bytes).unwrap();
        assert!(request.contains("WANIPConnection:2#AddPortMapping"));
        assert!(request.contains(&format!("<NewLeaseDuration>{wire}</NewLeaseDuration>")));
        assert_eq!(kind.lease_duration(requested), 604_800);
    }
}

#[test]
fn parses_soap_faults_and_http_framing() {
    use upnp::{Error, ErrorCode, SoapAction, SoapResponse};

    let soap_fault = |code| {
        format!(
            r#"<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body><s:Fault>
        <faultcode>s:Client</faultcode><faultstring>UPnPError</faultstring><detail>
        <UPnPError xmlns="urn:schemas-upnp-org:control-1-0"><errorCode>{code}</errorCode>
        <errorDescription>Mapping error</errorDescription></UPnPError>
        </detail></s:Fault></s:Body></s:Envelope>"#
        )
    };
    for (code, error) in [
        (718, ErrorCode::ConflictInMappingEntry),
        (725, ErrorCode::OnlyPermanentLeasesSupported),
        (999, ErrorCode::Other(999)),
    ] {
        let body = soap_fault(code);
        let response = format!(
            "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        assert_eq!(
            upnp::parse_soap_response(response.as_bytes(), SoapAction::AddPortMapping),
            Err(Error::Fault(error))
        );
    }

    let body = br#"<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body><u:GetExternalIPAddressResponse xmlns:u="urn:schemas-upnp-org:service:WANIPConnection:1"><NewExternalIPAddress>203.0.113.2</NewExternalIPAddress></u:GetExternalIPAddressResponse></s:Body></s:Envelope>"#;
    let mut response = format!(
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(body);
    response.extend_from_slice(b"\r\n0\r\nSome-Trailer: x\r\n\r\n");
    assert_eq!(
        upnp::parse_soap_response(&response, SoapAction::GetExternalIPAddress),
        Ok(SoapResponse::ExternalAddress(
            Ipv4Addr::new(203, 0, 113, 2).into()
        ))
    );
    assert_eq!(
        upnp::parse_soap_response(&response, SoapAction::DeletePortMapping),
        Err(Error::Soap)
    );
    response.pop();
    assert_eq!(
        upnp::parse_soap_response(&response, SoapAction::GetExternalIPAddress),
        Err(Error::Http)
    );
}

proptest! {
    #[test]
    fn arbitrary_bytes_do_not_panic(data in proptest::collection::vec(any::<u8>(), 0..=8192)) {
        let location = LOCATION.parse().unwrap();
        let _ = natpmp::decode_response(&data);
        let _ = pcp::decode_response(&data);
        let _ = upnp::parse_ssdp_response(&data);
        let _ = upnp::parse_description(&data, &location);
        for action in [upnp::SoapAction::GetExternalIPAddress, upnp::SoapAction::AddPortMapping, upnp::SoapAction::DeletePortMapping] {
            let _ = upnp::parse_soap_body(200, &data, action);
            let _ = upnp::parse_soap_response(&data, action);
        }
    }

    #[test]
    fn natpmp_map_round_trip(tcp: bool, internal: u16, external: u16, lifetime in 1..=u32::MAX, epoch: u32) {
        let proto = if tcp { Protocol::Tcp } else { Protocol::Udp };
        let request = natpmp::map_request(proto, internal, external, lifetime);
        // A successful gateway that grants the requested values echoes the MAP fields.
        let mut reply = vec![0, 128 + request[1], 0, 0];
        reply.extend_from_slice(&epoch.to_be_bytes());
        reply.extend_from_slice(&request[4..]);
        prop_assert_eq!(natpmp::decode_response(&reply).unwrap(), natpmp::Response {
            result: natpmp::ResultCode::Success,
            epoch,
            payload: natpmp::Payload::Mapping { proto, internal_port: internal, external_port: external, lifetime },
        });
    }

    #[test]
    fn pcp_map_round_trip(
        tcp: bool, internal: u16, external: u16, lifetime: u32, epoch: u32,
        nonce: [u8; 12], ipv4: [u8; 4], ipv6: [u8; 16],
    ) {
        let v6 = Ipv6Addr::from(ipv6);
        let addr = if tcp { IpAddr::V4(ipv4.into()) } else { v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4) };
        let proto = if tcp { Protocol::Tcp } else { Protocol::Udp };
        let mut reply = pcp::MapRequest {
            client_addr: addr,
            nonce,
            proto,
            internal_port: internal,
            external_port: external,
            external_addr: Some(addr),
            lifetime,
        }.to_bytes();
        reply[1] |= 0x80;
        reply[8..24].fill(0);
        reply[8..12].copy_from_slice(&epoch.to_be_bytes());
        prop_assert_eq!(pcp::decode_response(&reply).unwrap(), pcp::MapResponse {
            version: 2,
            result: pcp::ResultCode::Success,
            lifetime,
            epoch,
            mapping: Some(pcp::Mapping {
                nonce,
                protocol_number: if tcp { 6 } else { 17 },
                internal_port: internal,
                external_port: external,
                external_addr: addr,
            }),
        });
    }
}
