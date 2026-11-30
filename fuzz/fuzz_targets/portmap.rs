#![no_main]

use libfuzzer_sys::fuzz_target;
use nt_portmap::{natpmp, pcp, upnp};

fuzz_target!(|data: &[u8]| {
    let _ = natpmp::decode_response(data);
    let _ = pcp::decode_response(data);
    let discovery = upnp::parse_ssdp_response(data);
    let location = discovery
        .map(|response| response.location)
        .unwrap_or_else(|_| {
            "http://192.168.1.1:5000/root.xml"
                .parse()
                .expect("valid fixture URL")
        });
    let _ = upnp::parse_description(data, &location);
    for action in [
        upnp::SoapAction::AddPortMapping,
        upnp::SoapAction::DeletePortMapping,
        upnp::SoapAction::GetExternalIPAddress,
    ] {
        let _ = upnp::parse_soap_response(data, action);
        let _ = upnp::parse_soap_body(200, data, action);
    }
});
