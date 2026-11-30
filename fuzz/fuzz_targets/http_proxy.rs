#![no_main]

use libfuzzer_sys::fuzz_target;
use nt_net::http_proxy::codec::{ParseStatus, ReplyParser};

fuzz_target!(|data: &[u8]| {
    let mut whole = ReplyParser::new();
    let (expected, _) = whole.feed(data);

    let mut chunked = ReplyParser::new();
    let mut consumed = 0;
    for &seed in data.iter().rev() {
        if consumed == data.len() {
            break;
        }
        let end = (1 + usize::from(seed & 63)).min(data.len() - consumed) + consumed;
        let chunk = &data[consumed..end];
        let (count, status) = chunked.feed(chunk);
        consumed += count;
        if status != ParseStatus::NeedMore {
            break;
        }
        assert_eq!(count, chunk.len());
    }
    assert_eq!(consumed, expected);
    assert_eq!(chunked.finish(), whole.finish());
});
