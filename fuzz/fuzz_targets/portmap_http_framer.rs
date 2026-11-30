#![no_main]

use libfuzzer_sys::fuzz_target;
use nt_portmap::upnp::{self, SoapAction};

// Exercise the UPnP HTTP decoder with a partial response and a full buffer.
fuzz_target!(|data: &[u8]| {
    let Some((split, response)) = data.split_first_chunk::<4>() else {
        return;
    };
    if response.len() > upnp::MAX_HTTP_BYTES {
        return;
    }
    let action = SoapAction::GetExternalIPAddress;
    let split = u32::from_le_bytes(*split) as usize % (response.len() + 1);
    let _ = upnp::parse_soap_response(&response[..split], action);
    let _ = upnp::parse_soap_response(response, action);
});
