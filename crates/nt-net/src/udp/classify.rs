//! Header-only classification. Protocol consumers validate the rest of the packet.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Protocol {
    Utp,
    Dht,
    Tracker(u32),
}

pub(super) fn classify(packet: &[u8]) -> Option<Protocol> {
    let first = *packet.first()?;
    match first {
        b'd' => Some(Protocol::Dht),
        header if header & 0x0f == 1 && header >> 4 <= 4 && packet.len() >= 20 => {
            Some(Protocol::Utp)
        }
        0 => {
            let [0, 0, 0, action, transaction @ ..] = *packet.first_chunk::<8>()? else {
                return None;
            };
            let minimum = match action {
                0 => 16,
                1 => 20,
                2 | 3 => 8,
                _ => return None,
            };
            (packet.len() >= minimum).then_some(Protocol::Tracker(u32::from_be_bytes(transaction)))
        }
        _ => None,
    }
}
