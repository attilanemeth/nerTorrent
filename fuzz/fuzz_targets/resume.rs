#![no_main]
#![forbid(unsafe_code)]

use std::net::IpAddr;

use libfuzzer_sys::{arbitrary, fuzz_target};
use nt_core::{Bitfield, Id20, Id32, InfoHash};
use nt_resume::{BanMetadata, MAX_RECORD_BYTES, ResumeData, ResumeRecord};

fuzz_target!(|data: &[u8]| {
    check_record(data);
    // Exercise the schema as well as the envelope. Mutations almost never
    // preserve SHA-256, so also interpret the input as a bare bencoded body.
    if data.len() <= MAX_RECORD_BYTES - Id32::LEN {
        let mut bytes = data.to_vec();
        bytes.extend_from_slice(nt_metainfo::merkle::sha256(data).as_bytes());
        check_record(&bytes);
    }
    // Build valid mixed-family records so small inputs also reach the metadata codec.
    if let Ok(record) = structured_record(data) {
        let bytes = record.encode().expect("valid generated record");
        assert_eq!(ResumeRecord::decode(&bytes), Ok(record));
    }
});

fn check_record(bytes: &[u8]) {
    if let Ok(record) = ResumeRecord::decode(bytes) {
        assert_eq!(ResumeData::decode(bytes).as_ref(), Ok(&record.data));
        let canonical = record.encode().expect("valid decoded record");
        assert_eq!(ResumeRecord::decode(&canonical), Ok(record));
    }
}

fn structured_record(data: &[u8]) -> arbitrary::Result<ResumeRecord> {
    let mut input = arbitrary::Unstructured::new(data);
    let v4 = IpAddr::from(input.arbitrary::<[u8; 4]>()?);
    let v6 = IpAddr::from(input.arbitrary::<[u8; 16]>()?);
    let mut data = ResumeData::new(
        InfoHash::V1(Id20([0; 20])),
        "/tmp",
        Bitfield::new(0),
        vec![],
    );
    data.stats.uploaded = input.arbitrary()?;
    data.stats.downloaded = input.arbitrary()?;
    data.stats.active_secs = input.arbitrary()?;
    data.stats.seeding_secs = input.arbitrary()?;
    data.banned_peers = vec![v4, v6];
    let mut record = ResumeRecord {
        data,
        ban_metadata: Default::default(),
    };
    for ip in [v4, v6] {
        if input.arbitrary()? {
            let reason = input.arbitrary()?;
            let timestamp = input.arbitrary()?;
            record
                .ban_metadata
                .insert(ip, BanMetadata { reason, timestamp });
        }
    }
    Ok(record)
}
