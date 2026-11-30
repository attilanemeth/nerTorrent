#![no_main]

use libfuzzer_sys::fuzz_target;
use nt_net::socks5::codec::{
    AuthMethod, ParseStatus, ReplyParser, check_auth_reply, decode_udp_datagram,
};

fuzz_target!(|data: &[u8]| {
    if let Some(reply) = data.first_chunk::<2>() {
        for method in [AuthMethod::NoAuth, AuthMethod::UsernamePassword] {
            assert_eq!(
                method.check_selection(*reply).is_ok(),
                *reply == [5, method as u8]
            );
        }
        assert_eq!(check_auth_reply(*reply).is_ok(), *reply == [1, 0]);
    }
    let _ = decode_udp_datagram(data);
    let mut whole = ReplyParser::new();
    let mut remaining = data;
    let _ = whole.feed(&mut remaining);

    let mut parser = ReplyParser::new();
    let mut offset = 0;
    while offset < data.len() {
        let limit = data.len() - offset;
        let seed = data[limit - 1];
        let end = offset + (1 + usize::from(seed & 31)).min(limit);
        let mut chunk = &data[offset..end];
        let status = parser.feed(&mut chunk);
        offset = end - chunk.len();
        if status != ParseStatus::NeedMore {
            break;
        }
    }
    assert_eq!(offset, data.len() - remaining.len());
    assert_eq!(parser.finish(), whole.finish());
});
