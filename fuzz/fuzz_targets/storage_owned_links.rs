#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use nt_storage::OwnedLinks;

fuzz_target!(|data: &[u8]| {
    check_record(data);
    // Give mutations a valid header and one entry so short inputs exercise
    // length checks and path validation as well as header rejection.
    let header = b"NTOL\x01\x01\x00\x00\x00";
    if data.len() <= OwnedLinks::MAX_BYTES - header.len() {
        let mut record = header.to_vec();
        record.extend_from_slice(data);
        check_record(&record);
    }
});

fn check_record(data: &[u8]) {
    if let Ok(record) = OwnedLinks::decode(data) {
        assert_eq!(record.encode(), data);
    }
}
