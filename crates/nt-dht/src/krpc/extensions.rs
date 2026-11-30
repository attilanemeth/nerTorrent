use nt_bencode::Value;

use super::*;

pub(super) fn optional_int(
    dict: &Dict<'_>,
    key: &[u8],
    field: &'static str,
) -> Result<Option<i64>, DecodeError> {
    dict.get(key)
        .map(|value| required(value.as_int(), field))
        .transpose()
}

pub(super) fn array<'a, const N: usize>(
    dict: &Dict<'a>,
    key: &[u8],
    field: &'static str,
) -> Result<Option<&'a [u8; N]>, DecodeError> {
    optional_bytes(dict, key, field)?
        .map(|bytes| bytes.try_into().map_err(|_| DecodeError::Field(field)))
        .transpose()
}

fn encoded<'a>(value: &Value<'a>) -> Cow<'a, [u8]> {
    match value {
        Value::List(list) => Cow::Borrowed(list.raw()),
        Value::Dict(dict) => Cow::Borrowed(dict.raw()),
        // The decoder accepts only canonical scalar framing.
        Value::Int(number) => {
            let mut out = Vec::new();
            encode_int(&mut out, *number);
            Cow::Owned(out)
        }
        Value::Bytes(bytes) => {
            let mut out = Vec::with_capacity(bytes.len() + 5);
            encode_bytes(&mut out, bytes);
            Cow::Owned(out)
        }
    }
}

pub(super) fn read_put<'a>(args: &Dict<'a>) -> Result<Query<'a>, DecodeError> {
    let key = array(args, b"k", "k")?;
    let seq = optional_int(args, b"seq", "seq")?;
    let signature = optional_bytes(args, b"sig", "sig")?
        .map(|signature| {
            signature
                .try_into()
                .map_err(|_| DecodeError::SignatureLength)
        })
        .transpose()?;
    let salt = optional_bytes(args, b"salt", "salt")?;
    let cas = optional_int(args, b"cas", "cas")?;
    let mutable = match (key, seq, signature, salt, cas) {
        (Some(key), Some(seq), Some(signature), salt, cas) => Some(MutablePut {
            signed: MutableFields {
                key,
                seq,
                signature,
            },
            salt,
            cas,
        }),
        (None, None, None, None, None) => None,
        _ => return Err(DecodeError::Field("put mutable arguments")),
    };
    Ok(Query::Put {
        value: encoded(required(args.get(b"v"), "v")?),
        token: required(args.get_bytes(b"token"), "token")?,
        mutable,
    })
}

pub(super) fn read_item<'a>(reply: &Dict<'a>) -> Result<Option<ItemResponse<'a>>, DecodeError> {
    let value = reply.get(b"v").map(encoded);
    let key = array(reply, b"k", "k")?;
    let seq = optional_int(reply, b"seq", "seq")?;
    let signature = array(reply, b"sig", "sig")?;
    let item = match (value, key, seq, signature) {
        (Some(value), Some(key), Some(seq), Some(signature)) => ItemResponse::Mutable {
            value,
            signed: MutableFields {
                key,
                seq,
                signature,
            },
        },
        (Some(value), None, None, None) => ItemResponse::Immutable(value),
        (None, None, Some(seq), None) => ItemResponse::Sequence(seq),
        (None, None, None, None) => return Ok(None),
        _ => return Err(DecodeError::Field("get item fields")),
    };
    Ok(Some(item))
}

pub(super) fn read_sample(
    reply: &Dict<'_>,
    max_samples: usize,
) -> Result<Option<Sample>, DecodeError> {
    let interval = optional_int(reply, b"interval", "interval")?;
    let num = optional_int(reply, b"num", "num")?;
    let samples = optional_bytes(reply, b"samples", "samples")?;
    let (interval, num, samples) = match (interval, num, samples) {
        (None, None, None) => return Ok(None),
        (interval, num, samples) => (
            required(interval.filter(|n| (0..=21_600).contains(n)), "interval")? as u32,
            required(num.and_then(|n| usize::try_from(n).ok()), "num")?,
            required(samples, "samples")?,
        ),
    };
    let hashes = samples.as_chunks::<20>();
    if !hashes.1.is_empty() || hashes.0.len() > max_samples || hashes.0.len() > num {
        return Err(DecodeError::Field("samples"));
    }
    Ok(Some(Sample {
        interval,
        num,
        samples: hashes.0.iter().copied().map(NodeId).collect(),
    }))
}

pub(super) fn encode_put(
    out: &mut Vec<u8>,
    id: NodeId,
    value: &[u8],
    token: &[u8],
    mutable: Option<MutablePut<'_>>,
) {
    out.push(b'd');
    if let Some(mutable) = mutable {
        encode_optional_int(out, b"3:cas", mutable.cas);
    }
    out.extend_from_slice(b"2:id20:");
    out.extend_from_slice(&id.0);
    if let Some(mutable) = mutable {
        encode_key(out, mutable.signed.key);
        if let Some(salt) = mutable.salt {
            out.extend_from_slice(b"4:salt");
            encode_bytes(out, salt);
        }
        encode_signed_tail(out, mutable.signed);
    }
    out.extend_from_slice(b"5:token");
    encode_bytes(out, token);
    out.extend_from_slice(b"1:v");
    out.extend_from_slice(value);
    out.push(b'e');
}

pub(super) fn encode_optional_int(out: &mut Vec<u8>, key: &[u8], value: Option<i64>) {
    if let Some(value) = value {
        out.extend_from_slice(key);
        encode_int(out, value);
    }
}

pub(super) fn encode_key(out: &mut Vec<u8>, key: &[u8; 32]) {
    out.extend_from_slice(b"1:k32:");
    out.extend_from_slice(key);
}

pub(super) fn encode_signed_tail(out: &mut Vec<u8>, signed: MutableFields<'_>) {
    encode_optional_int(out, b"3:seq", Some(signed.seq));
    out.extend_from_slice(b"3:sig64:");
    out.extend_from_slice(signed.signature);
}

pub(super) fn encode_sample(out: &mut Vec<u8>, sample: &Sample) {
    out.extend_from_slice(b"3:num");
    encode_int(out, i64::try_from(sample.num).unwrap_or(i64::MAX));
    out.extend_from_slice(b"7:samples");
    out.extend_from_slice((sample.samples.len() * 20).to_string().as_bytes());
    out.push(b':');
    for hash in &sample.samples {
        out.extend_from_slice(&hash.0);
    }
}
