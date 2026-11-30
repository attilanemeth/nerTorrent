use nt_utp::packet::{
    Header, Packet, PacketError, PacketType, SelectiveAck, seq_after, seq_distance,
};
use proptest::prelude::*;

const DATA: &[u8] = &[
    0x01, 0x00, 0xab, 0xcd, 0x12, 0x34, 0x56, 0x78, 0x00, 0x03, 0x04, 0x05, 0x00, 0x01, 0x00, 0x07,
    0x00, 0x3d, 0xff, 0xfe, b'a', b'b',
];

const SACK: &[u8] = &[
    0x21, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x09, 0x00, 0x00, 0x01, 0x20,
    0x00, 0x11, 0xff, 0xfe, 0x00, 0x04, 0x81, 0x01, 0x00, 0x80,
];

#[test]
fn decodes_and_encodes_handwritten_datagrams() -> Result<(), PacketError> {
    let packet = Packet::decode(DATA)?;
    assert_eq!(
        packet.header,
        Header {
            packet_type: PacketType::Data,
            connection_id: 0xabcd,
            timestamp_microseconds: 0x1234_5678,
            timestamp_difference_microseconds: 0x0003_0405,
            wnd_size: 0x0001_0007,
            seq_nr: 61,
            ack_nr: 65534,
        }
    );
    assert_eq!(packet.payload, b"ab");
    assert_eq!(packet.encode()?.as_ref(), DATA);

    let packet = Packet::decode(SACK)?;
    assert_eq!(packet.header.packet_type, PacketType::State);
    let seqs: Vec<_> = packet
        .selective_ack
        .into_iter()
        .flat_map(|ack| ack.sequences(packet.header.ack_nr))
        .collect();
    assert_eq!(seqs, [0, 7, 8, 31]);
    assert_eq!(packet.encode()?.as_ref(), SACK);
    Ok(())
}

#[test]
fn skips_unknown_extensions_and_rejects_malformed_chains() -> Result<(), PacketError> {
    let mut extensions = SACK[..20].to_vec();
    extensions[1] = 7;
    extensions.extend([1, 3, 0xde, 0xad, 0xbe]);
    extensions.extend(&SACK[20..]);
    assert_eq!(Packet::decode(&extensions)?, Packet::decode(SACK)?);

    assert_eq!(
        Packet::decode(&DATA[..19]),
        Err(PacketError::TruncatedHeader)
    );
    assert_eq!(Packet::decode(&DATA[..20]), Err(PacketError::EmptyData));
    assert_eq!(
        Packet::decode(&SACK[..24]),
        Err(PacketError::TruncatedExtension)
    );
    let mut invalid = SACK.to_vec();
    invalid[20] = 1;
    invalid[21] = 4;
    invalid.extend(&SACK[20..]);
    assert_eq!(
        Packet::decode(&invalid),
        Err(PacketError::DuplicateSelectiveAck)
    );
    invalid[0] = 0x22;
    assert_eq!(Packet::decode(&invalid), Err(PacketError::Version(2)));
    invalid[0] = 0xa1;
    assert_eq!(Packet::decode(&invalid), Err(PacketError::PacketType(10)));
    Ok(())
}

#[test]
fn decodes_selective_acks_of_any_length_like_libtorrent() -> Result<(), PacketError> {
    // libtorrent sends ceil(span / 8) mask bytes, not a multiple of four.
    for len in [1_u8, 2, 3, 5, 11, 255] {
        let mut wire = SACK[..20].to_vec();
        wire.extend([0, len]);
        wire.extend(std::iter::repeat_n(0, usize::from(len) - 1));
        wire.push(0x81);
        let packet = Packet::decode(&wire)?;
        let mask = packet
            .selective_ack
            .ok_or(PacketError::TruncatedExtension)?;
        assert_eq!(mask.as_bytes().len(), usize::from(len));
        let base = 8 * (u16::from(len) - 1);
        let seqs: Vec<_> = mask.sequences(0).collect();
        assert_eq!(seqs, [base + 2, base + 9]);
    }
    let mut empty = SACK[..20].to_vec();
    empty.extend([0, 0]);
    assert_eq!(Packet::decode(&empty)?.selective_ack, None);
    assert_eq!(
        SelectiveAck::new(&[0; 3]),
        Err(PacketError::SelectiveAckLength(3))
    );
    Ok(())
}

#[test]
fn wrapping_sequence_numbers_are_ordered_within_half_the_space() {
    assert_eq!(seq_distance(u16::MAX - 1, 1), 3);
    assert_eq!(seq_distance(1, u16::MAX - 1), u16::MAX - 2);
    assert!(seq_after(0, u16::MAX));
    assert!(!seq_after(u16::MAX, 0));
    assert!(!seq_after(0, 0));
    assert!(!seq_after(0x8000, 0));
}

proptest! {
    #[test]
    fn packet_round_trips(
        kind in 0_u8..5,
        conn in any::<u16>(),
        ts in any::<u32>(),
        delta in any::<u32>(),
        window in any::<u32>(),
        seq in any::<u16>(),
        ack in any::<u16>(),
        payload in prop::collection::vec(any::<u8>(), 1..=1480),
        sack in prop::collection::vec(any::<[u8; 4]>(), 0..=63),
    ) {
        let packet_type = PacketType::try_from(kind).map_err(|error| TestCaseError::fail(error.to_string()))?;
        let mask: Vec<_> = sack.into_iter().flatten().collect();
        let selective_ack = SelectiveAck::new(&mask).ok();
        let packet = Packet {
            header: Header {
                packet_type, connection_id: conn,
                timestamp_microseconds: ts, timestamp_difference_microseconds: delta,
                wnd_size: window, seq_nr: seq, ack_nr: ack,
            },
            selective_ack,
            payload: if packet_type == PacketType::Data { &payload } else { &[] },
        };
        let datagram = packet.encode().map_err(|error| TestCaseError::fail(error.to_string()))?;
        prop_assert_eq!(Packet::decode(&datagram), Ok(packet));
    }

    #[test]
    fn arbitrary_bytes_never_panic(input in prop::collection::vec(any::<u8>(), 0..=4096)) {
        let _ = Packet::decode(&input);
    }
}
