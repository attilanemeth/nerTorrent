use std::{collections::HashSet, convert::Infallible, fmt, marker::PhantomData};

/// Maximum nesting depth accepted by [`decode`].
pub const DEFAULT_MAX_DEPTH: usize = 64;

/// Hard ceiling for the recursive parser, including when callers raise the default.
pub const MAX_DEPTH: usize = 128;

/// Maximum bytes in an integer body, including the optional minus sign.
pub const MAX_INTEGER_LEN: usize = 20;

/// Maximum digits in a byte string's length prefix.
pub const MAX_LENGTH_DIGITS: usize = 19;

/// Additional resource limits for one bencoded value.
///
/// Dictionaries preserve input order and accept unsorted keys for interoperability.
/// Duplicate keys are always rejected, including in unsorted dictionaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodeLimits {
    /// Maximum encoded bytes consumed, including delimiters (default 64 MiB).
    pub max_input_len: usize,
    /// Maximum byte string length, including dictionary keys (default 64 MiB).
    pub max_string_len: usize,
    /// Maximum entries in any list (default 1,000,000).
    pub max_list_items: usize,
    /// Maximum key-value pairs in any dictionary (default 1,000,000).
    pub max_dict_entries: usize,
    /// Maximum values across all containers, including the root (default 1,000,000).
    /// Dictionary keys are charged to the byte and dictionary budgets.
    pub max_values: usize,
}

impl Default for DecodeLimits {
    fn default() -> Self {
        Self {
            max_input_len: 64 * 1024 * 1024,
            max_string_len: 64 * 1024 * 1024,
            max_list_items: 1_000_000,
            max_dict_entries: 1_000_000,
            max_values: 1_000_000,
        }
    }
}

/// Additional limits and child scope for a dictionary field.
#[derive(Debug)]
pub struct FieldLimits<S> {
    /// Scope supplied when selecting limits for this dictionary's children.
    pub children: Option<S>,
    /// Maximum encoded bytes for the whole field value, with a limit name for errors.
    pub max_encoded_len: Option<(usize, &'static str)>,
    /// Maximum items if this value is a list, with a limit name for errors.
    pub max_list_items: Option<(usize, &'static str)>,
}

impl<S> Default for FieldLimits<S> {
    fn default() -> Self {
        Self {
            children: None,
            max_encoded_len: None,
            max_list_items: None,
        }
    }
}

/// What went wrong while decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// Input ended in the middle of a value.
    UnexpectedEof,
    /// A byte that can't start or continue a value here.
    UnexpectedByte(u8),
    /// Integer is malformed, non-canonical (leading zero, `-0`) or out of `i64` range.
    InvalidInt,
    /// A length prefix is malformed, or a string, container, or value exceeds its budget.
    InvalidLength,
    /// An application-specific field limit was exceeded.
    FieldLimit(&'static str),
    /// Dictionary key is not a byte string.
    NonStringKey,
    /// Same dictionary key appears twice.
    DuplicateKey,
    /// Nesting is deeper than the configured limit.
    TooDeep,
    /// Bytes remain after the top-level value.
    TrailingData,
    /// A dictionary key sorts before the previous key in strict mode.
    /// The offset points to the start of the offending key's length prefix.
    UnsortedKey,
}

/// A decode error with the byte offset where it was detected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("bencode: {kind:?} at byte {pos}")]
pub struct Error {
    /// Kind of error.
    pub kind: ErrorKind,
    /// Offset into the input.
    pub pos: usize,
}

/// A decoded value borrowing from the input buffer.
#[derive(Clone, PartialEq, Eq)]
pub enum Value<'a> {
    /// `i…e`
    Int(i64),
    /// `<len>:<bytes>`
    Bytes(&'a [u8]),
    /// `l…e`
    List(List<'a>),
    /// `d…e`
    Dict(Dict<'a>),
}

/// A decoded list.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct List<'a> {
    items: Vec<Value<'a>>,
    raw: &'a [u8],
}

/// A decoded dictionary. Entries keep input order; lookups are linear (dicts in
/// BitTorrent messages are small).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Dict<'a> {
    entries: Vec<(&'a [u8], Value<'a>)>,
    raw: &'a [u8],
}

impl<'a> Value<'a> {
    /// Integer value.
    #[must_use]
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Self::Int(i) => Some(*i),
            _ => None,
        }
    }

    /// Byte string value.
    #[must_use]
    pub fn as_bytes(&self) -> Option<&'a [u8]> {
        match self {
            Self::Bytes(b) => Some(b),
            _ => None,
        }
    }

    /// Byte string as UTF-8.
    #[must_use]
    pub fn as_str(&self) -> Option<&'a str> {
        self.as_bytes().and_then(|b| std::str::from_utf8(b).ok())
    }

    /// List value.
    #[must_use]
    pub fn as_list(&self) -> Option<&List<'a>> {
        match self {
            Self::List(l) => Some(l),
            _ => None,
        }
    }

    /// Dictionary value.
    #[must_use]
    pub fn as_dict(&self) -> Option<&Dict<'a>> {
        match self {
            Self::Dict(d) => Some(d),
            _ => None,
        }
    }

    /// Converts to an owned value (copies strings).
    #[must_use]
    pub fn to_owned_value(&self) -> crate::OwnedValue {
        use crate::OwnedValue as O;
        match self {
            Self::Int(i) => O::Int(*i),
            Self::Bytes(b) => O::Bytes(b.to_vec()),
            Self::List(l) => O::List(l.iter().map(Value::to_owned_value).collect()),
            Self::Dict(d) => O::Dict(
                d.iter()
                    .map(|(k, v)| (k.to_vec(), v.to_owned_value()))
                    .collect(),
            ),
        }
    }
}

impl fmt::Debug for Value<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int(i) => write!(f, "{i}"),
            Self::Bytes(b) => match std::str::from_utf8(b) {
                Ok(s) => write!(f, "{s:?}"),
                Err(_) => write!(f, "<{} bytes>", b.len()),
            },
            Self::List(l) => f.debug_list().entries(l.iter()).finish(),
            Self::Dict(d) => f
                .debug_map()
                .entries(d.iter().map(|(k, v)| (String::from_utf8_lossy(k), v)))
                .finish(),
        }
    }
}

impl<'a> List<'a> {
    /// Items in order.
    #[must_use]
    pub fn items(&self) -> &[Value<'a>] {
        &self.items
    }

    /// Iterator over items.
    pub fn iter(&self) -> std::slice::Iter<'_, Value<'a>> {
        self.items.iter()
    }

    /// Number of items.
    #[must_use]
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// True if empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// The exact encoded bytes of this list, `l` through `e`.
    #[must_use]
    pub fn raw(&self) -> &'a [u8] {
        self.raw
    }
}

impl<'a> Dict<'a> {
    /// Looks up a key.
    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<&Value<'a>> {
        self.entries.iter().find(|(k, _)| *k == key).map(|(_, v)| v)
    }

    /// Integer at `key`.
    #[must_use]
    pub fn get_int(&self, key: &[u8]) -> Option<i64> {
        self.get(key).and_then(Value::as_int)
    }

    /// Byte string at `key`.
    #[must_use]
    pub fn get_bytes(&self, key: &[u8]) -> Option<&'a [u8]> {
        self.get(key).and_then(Value::as_bytes)
    }

    /// UTF-8 string at `key`.
    #[must_use]
    pub fn get_str(&self, key: &[u8]) -> Option<&'a str> {
        self.get(key).and_then(Value::as_str)
    }

    /// List at `key`.
    #[must_use]
    pub fn get_list(&self, key: &[u8]) -> Option<&List<'a>> {
        self.get(key).and_then(Value::as_list)
    }

    /// Dictionary at `key`.
    #[must_use]
    pub fn get_dict(&self, key: &[u8]) -> Option<&Dict<'a>> {
        self.get(key).and_then(Value::as_dict)
    }

    /// Entries in input order.
    pub fn iter(&self) -> impl Iterator<Item = (&'a [u8], &Value<'a>)> {
        self.entries.iter().map(|(k, v)| (*k, v))
    }

    /// Number of entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// True if empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// True if keys are in strictly ascending byte order, as the spec requires.
    #[must_use]
    pub fn is_sorted(&self) -> bool {
        self.entries.windows(2).all(|w| w[0].0 < w[1].0)
    }

    /// The exact encoded bytes of this dictionary, `d` through `e`. Hash this for info hashes.
    #[must_use]
    pub fn raw(&self) -> &'a [u8] {
        self.raw
    }
}

/// Configurable decoder.
#[derive(Debug, Clone, Copy)]
pub struct Decoder {
    /// Maximum nesting depth, clamped to [`MAX_DEPTH`].
    pub max_depth: usize,
}

impl Default for Decoder {
    fn default() -> Self {
        Self {
            max_depth: DEFAULT_MAX_DEPTH,
        }
    }
}

impl Decoder {
    /// Decodes exactly one value spanning all of `input`.
    pub fn decode<'a>(&self, input: &'a [u8]) -> Result<Value<'a>, Error> {
        self.decode_with_limits(input, DecodeLimits::default())
    }

    /// Decodes one complete value with the default byte and element limits, requiring
    /// strictly ascending raw-byte keys in every dictionary.
    pub fn decode_strict<'a>(&self, input: &'a [u8]) -> Result<Value<'a>, Error> {
        self.decode_complete::<true, _>(
            input,
            DecodeLimits::default(),
            None::<Infallible>,
            |scope, _, _| match scope {},
        )
    }

    /// Decodes one complete value using the supplied byte and element budgets.
    pub fn decode_with_limits<'a>(
        &self,
        input: &'a [u8],
        limits: DecodeLimits,
    ) -> Result<Value<'a>, Error> {
        self.decode_complete::<false, _>(input, limits, None::<Infallible>, |scope, _, _| {
            match scope {}
        })
    }

    /// Decodes a complete value with global budgets and additional per-field limits.
    ///
    /// For each key in a scoped dictionary, `field_limits` receives its parent scope, key,
    /// and the first byte of the value. Returning a limit name as an error stops decoding
    /// before reading that value. Only dictionaries given a scope invoke the callback.
    pub fn decode_with_field_limits<'a, S: Copy>(
        &self,
        input: &'a [u8],
        limits: DecodeLimits,
        root_scope: S,
        field_limits: impl FnMut(S, &'a [u8], u8) -> Result<FieldLimits<S>, &'static str>,
    ) -> Result<Value<'a>, Error> {
        self.decode_complete::<false, _>(input, limits, Some(root_scope), field_limits)
    }

    fn decode_complete<'a, const STRICT_KEY_ORDER: bool, S: Copy>(
        &self,
        input: &'a [u8],
        limits: DecodeLimits,
        root_scope: Option<S>,
        field_limits: impl FnMut(S, &'a [u8], u8) -> Result<FieldLimits<S>, &'static str>,
    ) -> Result<Value<'a>, Error> {
        if input.len() > limits.max_input_len {
            return Err(Error {
                kind: ErrorKind::InvalidLength,
                pos: limits.max_input_len,
            });
        }
        let (v, rest) = self.decode_prefix_scoped::<STRICT_KEY_ORDER, _>(
            input,
            limits,
            root_scope,
            field_limits,
        )?;
        if rest.is_empty() {
            Ok(v)
        } else {
            Err(Error {
                kind: ErrorKind::TrailingData,
                pos: input.len() - rest.len(),
            })
        }
    }

    /// Decodes one value from the start of `input` and returns the remaining bytes
    /// (e.g. `ut_metadata` messages carry raw data after the dictionary).
    pub fn decode_prefix<'a>(&self, input: &'a [u8]) -> Result<(Value<'a>, &'a [u8]), Error> {
        self.decode_prefix_with_limits(input, DecodeLimits::default())
    }

    /// Decodes a prefix using the supplied budgets. Trailing bytes do not count
    /// toward the input budget and are returned as a slice of the original input.
    pub fn decode_prefix_with_limits<'a>(
        &self,
        input: &'a [u8],
        limits: DecodeLimits,
    ) -> Result<(Value<'a>, &'a [u8]), Error> {
        self.decode_prefix_scoped::<false, _>(input, limits, None::<Infallible>, |scope, _, _| {
            match scope {}
        })
    }

    fn decode_prefix_scoped<'a, const STRICT_KEY_ORDER: bool, S: Copy>(
        &self,
        input: &'a [u8],
        limits: DecodeLimits,
        root_scope: Option<S>,
        field_limits: impl FnMut(S, &'a [u8], u8) -> Result<FieldLimits<S>, &'static str>,
    ) -> Result<(Value<'a>, &'a [u8]), Error> {
        let mut p = Parser::<_, _, STRICT_KEY_ORDER> {
            input: &input[..input.len().min(limits.max_input_len)],
            field_end: None,
            pos: 0,
            max_depth: self.max_depth.min(MAX_DEPTH),
            limits,
            values_left: limits.max_values,
            field_limits,
            scope: PhantomData,
        };
        let v = p.value(0, root_scope, None).map_err(|mut err| {
            if err.kind == ErrorKind::UnexpectedEof && p.input.len() < input.len() {
                err.kind = ErrorKind::InvalidLength;
            }
            err
        })?;
        Ok((v, &input[p.pos..]))
    }
}

/// Decodes exactly one value with default limits.
pub fn decode(input: &[u8]) -> Result<Value<'_>, Error> {
    Decoder::default().decode(input)
}

/// Decodes one value from the start of `input`, returning the rest.
pub fn decode_prefix(input: &[u8]) -> Result<(Value<'_>, &[u8]), Error> {
    Decoder::default().decode_prefix(input)
}

struct Parser<'a, S, F, const STRICT_KEY_ORDER: bool> {
    input: &'a [u8],
    field_end: Option<&'static str>,
    pos: usize,
    max_depth: usize,
    limits: DecodeLimits,
    values_left: usize,
    field_limits: F,
    scope: PhantomData<S>,
}

impl<'a, S: Copy, F, const STRICT_KEY_ORDER: bool> Parser<'a, S, F, STRICT_KEY_ORDER>
where
    F: FnMut(S, &'a [u8], u8) -> Result<FieldLimits<S>, &'static str>,
{
    fn err(&self, kind: ErrorKind) -> Error {
        Error {
            kind,
            pos: self.pos,
        }
    }

    fn end_error(&self, fallback: ErrorKind) -> Error {
        self.err(self.field_end.map_or(fallback, ErrorKind::FieldLimit))
    }

    fn peek(&self) -> Result<u8, Error> {
        self.input
            .get(self.pos)
            .copied()
            .ok_or_else(|| self.end_error(ErrorKind::UnexpectedEof))
    }

    fn value(
        &mut self,
        depth: usize,
        scope: Option<S>,
        list_limit: Option<(usize, &'static str)>,
    ) -> Result<Value<'a>, Error> {
        self.values_left = self
            .values_left
            .checked_sub(1)
            .ok_or_else(|| self.err(ErrorKind::InvalidLength))?;
        match self.peek()? {
            b'i' => self.int().map(Value::Int),
            b'0'..=b'9' => self.bytes().map(Value::Bytes),
            b'l' => self.list(depth, list_limit).map(Value::List),
            b'd' => self.dict(depth, scope).map(Value::Dict),
            c => Err(self.err(ErrorKind::UnexpectedByte(c))),
        }
    }

    fn field_value(&mut self, depth: usize, scope: S, key: &'a [u8]) -> Result<Value<'a>, Error> {
        let start = self.peek()?;
        let field = (self.field_limits)(scope, key, start)
            .map_err(|name| self.err(ErrorKind::FieldLimit(name)))?;
        if let Some((max, name)) = field.max_encoded_len {
            let end = self.pos.saturating_add(max);
            if end < self.input.len() {
                let input = self.input;
                let field_end = self.field_end;
                self.input = &input[..end];
                self.field_end = Some(name);
                let result = self.value(depth, field.children, field.max_list_items);
                self.input = input;
                self.field_end = field_end;
                return result;
            }
        }
        self.value(depth, field.children, field.max_list_items)
    }

    /// Parses `i<digits>e`.
    fn int(&mut self) -> Result<i64, Error> {
        let start = self.pos;
        self.pos += 1; // 'i'
        let rest = &self.input[self.pos..];
        let scan = &rest[..rest.len().min(MAX_INTEGER_LEN + 1)];
        let Some(end) = scan.iter().position(|&b| b == b'e') else {
            return Err(if rest.len() > MAX_INTEGER_LEN {
                Error {
                    kind: ErrorKind::InvalidInt,
                    pos: start,
                }
            } else {
                self.end_error(ErrorKind::UnexpectedEof)
            });
        };
        let digits = &rest[..end];
        let v = parse_canonical_int(digits).ok_or(Error {
            kind: ErrorKind::InvalidInt,
            pos: start,
        })?;
        self.pos += end + 1;
        Ok(v)
    }

    /// Parses `<len>:<bytes>`.
    fn bytes(&mut self) -> Result<&'a [u8], Error> {
        let start = self.pos;
        let rest = &self.input[self.pos..];
        let invalid = Error {
            kind: ErrorKind::InvalidLength,
            pos: start,
        };
        let scan = &rest[..rest.len().min(MAX_LENGTH_DIGITS + 1)];
        let Some(colon) = scan.iter().position(|&b| b == b':') else {
            return Err(if rest.len() > MAX_LENGTH_DIGITS {
                invalid
            } else {
                self.end_error(ErrorKind::UnexpectedEof)
            });
        };
        let len_digits = &rest[..colon];
        if len_digits.is_empty() || (len_digits.len() > 1 && len_digits[0] == b'0') {
            return Err(invalid);
        }
        let len = len_digits
            .iter()
            .try_fold(0usize, |acc, &byte| {
                let digit = byte.wrapping_sub(b'0');
                if digit > 9 {
                    return None;
                }
                acc.checked_mul(10)?.checked_add(usize::from(digit))
            })
            .ok_or(invalid)?;
        let data_start = self.pos + colon + 1;
        let data_end = data_start.checked_add(len).ok_or(invalid)?;
        if len > self.limits.max_string_len {
            return Err(invalid);
        }
        if data_end > self.input.len() {
            return Err(self.end_error(ErrorKind::InvalidLength));
        }
        self.pos = data_end;
        Ok(&self.input[data_start..data_end])
    }

    fn list(
        &mut self,
        depth: usize,
        field_limit: Option<(usize, &'static str)>,
    ) -> Result<List<'a>, Error> {
        if depth >= self.max_depth {
            return Err(self.err(ErrorKind::TooDeep));
        }
        let start = self.pos;
        self.pos += 1; // 'l'
        let (max, limit_error) = match field_limit {
            Some((max, name)) if max <= self.limits.max_list_items => {
                (max, ErrorKind::FieldLimit(name))
            }
            _ => (self.limits.max_list_items, ErrorKind::InvalidLength),
        };
        let mut items = Vec::new();
        loop {
            if self.peek()? == b'e' {
                self.pos += 1;
                return Ok(List {
                    items,
                    raw: &self.input[start..self.pos],
                });
            }
            if items.len() == max {
                return Err(self.err(limit_error));
            }
            items.push(self.value(depth + 1, None, None)?);
        }
    }

    fn dict(&mut self, depth: usize, scope: Option<S>) -> Result<Dict<'a>, Error> {
        if depth >= self.max_depth {
            return Err(self.err(ErrorKind::TooDeep));
        }
        let start = self.pos;
        self.pos += 1; // 'd'
        let mut entries: Vec<(&'a [u8], Value<'a>)> = Vec::new();
        let mut sorted = true;
        loop {
            let c = self.peek()?;
            if c == b'e' {
                self.pos += 1;
                // Unsorted dicts exist in the wild; accept them but still reject duplicates.
                if !sorted {
                    let mut keys = HashSet::with_capacity(entries.len());
                    if entries.iter().any(|(key, _)| !keys.insert(*key)) {
                        return Err(Error {
                            kind: ErrorKind::DuplicateKey,
                            pos: start,
                        });
                    }
                }
                return Ok(Dict {
                    entries,
                    raw: &self.input[start..self.pos],
                });
            }
            if entries.len() == self.limits.max_dict_entries {
                return Err(self.err(ErrorKind::InvalidLength));
            }
            if !c.is_ascii_digit() {
                return Err(self.err(ErrorKind::NonStringKey));
            }
            let key_pos = self.pos;
            let key = self.bytes()?;
            if let Some((prev, _)) = entries.last() {
                match (*prev).cmp(key) {
                    std::cmp::Ordering::Less => {}
                    std::cmp::Ordering::Equal => {
                        return Err(Error {
                            kind: ErrorKind::DuplicateKey,
                            pos: key_pos,
                        });
                    }
                    std::cmp::Ordering::Greater if STRICT_KEY_ORDER => {
                        return Err(Error {
                            kind: ErrorKind::UnsortedKey,
                            pos: key_pos,
                        });
                    }
                    std::cmp::Ordering::Greater => sorted = false,
                }
            }
            let v = match scope {
                Some(scope) => self.field_value(depth + 1, scope, key)?,
                None => self.value(depth + 1, None, None)?,
            };
            entries.push((key, v));
        }
    }
}

fn parse_canonical_int(d: &[u8]) -> Option<i64> {
    let (neg, digits) = match d.split_first()? {
        (b'-', rest) => (true, rest),
        _ => (false, d),
    };
    if digits.is_empty() {
        return None;
    }
    if digits[0] == b'0' && (digits.len() > 1 || neg) {
        return None; // leading zero or -0
    }
    // Accumulate negatively so i64::MIN parses.
    let mut acc: i64 = 0;
    for &byte in digits {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_sub(i64::from(digit))?;
    }
    if neg { Some(acc) } else { acc.checked_neg() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn kind(input: &[u8]) -> ErrorKind {
        decode(input).unwrap_err().kind
    }

    #[test]
    fn scalars() {
        assert_eq!(decode(b"i42e").unwrap(), Value::Int(42));
        assert_eq!(decode(b"i-7e").unwrap(), Value::Int(-7));
        assert_eq!(decode(b"i0e").unwrap(), Value::Int(0));
        assert_eq!(
            decode(b"i-9223372036854775808e").unwrap(),
            Value::Int(i64::MIN)
        );
        assert_eq!(decode(b"4:spam").unwrap(), Value::Bytes(b"spam"));
        assert_eq!(decode(b"0:").unwrap(), Value::Bytes(b""));
    }

    #[test]
    fn bad_ints() {
        for bad in [
            &b"i-0e"[..],
            b"i03e",
            b"ie",
            b"i-e",
            b"i1.5e",
            b"i9223372036854775808e",
        ] {
            assert_eq!(kind(bad), ErrorKind::InvalidInt, "{bad:?}");
        }
        assert_eq!(kind(b"i12"), ErrorKind::UnexpectedEof);
    }

    #[test]
    fn bad_strings() {
        assert_eq!(kind(b"5:spam"), ErrorKind::InvalidLength);
        assert_eq!(kind(b"04:spam"), ErrorKind::InvalidLength);
        assert_eq!(kind(b"99999999999999999999:x"), ErrorKind::InvalidLength);
        assert_eq!(kind(b"4spam"), ErrorKind::UnexpectedEof);
    }

    #[test]
    fn dict_and_raw_span() {
        let input = b"d4:infod6:lengthi10ee3:zzzi1ee";
        let v = decode(input).unwrap();
        let d = v.as_dict().unwrap();
        assert!(d.is_sorted());
        let info = d.get_dict(b"info").unwrap();
        assert_eq!(info.raw(), b"d6:lengthi10ee");
        assert_eq!(info.get_int(b"length"), Some(10));
        assert_eq!(d.raw(), input);
    }

    #[test]
    fn unsorted_accepted_duplicates_rejected() {
        let v = decode(b"d1:bi1e1:ai2ee").unwrap();
        assert!(!v.as_dict().unwrap().is_sorted());
        assert_eq!(kind(b"d1:ai1e1:ai2ee"), ErrorKind::DuplicateKey);
        assert_eq!(kind(b"d1:bi1e1:ai2e1:bi3ee"), ErrorKind::DuplicateKey);
        assert_eq!(kind(b"di1ei2ee"), ErrorKind::NonStringKey);
    }

    #[test]
    fn strict_accepts_sorted_raw_keys() {
        let input = b"d0:i0e1:ai1e2:a\0i2e1:\x80i3e1:\xffi4ee";
        let value = Decoder::default().decode_strict(input).unwrap();
        assert_eq!(value, decode(input).unwrap());
    }

    #[test]
    fn strict_reports_unsorted_key_offset_at_each_depth() {
        for (input, pos) in [
            (b"d1:bi1e1:ai2ee".as_slice(), 7),
            (b"d1:xld1:bi1e1:ai2eeee".as_slice(), 12),
        ] {
            assert!(decode(input).is_ok());
            assert_eq!(
                Decoder::default().decode_strict(input),
                Err(Error {
                    kind: ErrorKind::UnsortedKey,
                    pos,
                })
            );
        }
    }

    #[test]
    fn strict_reports_equal_keys_as_duplicates() {
        assert_eq!(
            Decoder::default().decode_strict(b"d1:ai1e1:ai2ee"),
            Err(Error {
                kind: ErrorKind::DuplicateKey,
                pos: 7,
            })
        );
    }

    #[test]
    fn depth_limit() {
        let nested = |n| format!("{}{}", "l".repeat(n), "e".repeat(n));
        for (decoder, max) in [
            (Decoder::default(), DEFAULT_MAX_DEPTH),
            (
                Decoder {
                    max_depth: usize::MAX,
                },
                MAX_DEPTH,
            ),
        ] {
            for depth in [max - 1, max] {
                assert!(decoder.decode(nested(depth).as_bytes()).is_ok());
            }
            assert_eq!(
                decoder.decode(nested(max + 1).as_bytes()).unwrap_err().kind,
                ErrorKind::TooDeep
            );
        }
    }

    #[test]
    fn scalar_prefix_limits() {
        assert!(decode(b"i9223372036854775807e").is_ok());
        assert!(decode(b"i-9223372036854775808e").is_ok());
        assert_eq!(kind(b"i-10000000000000000000e"), ErrorKind::InvalidInt);
        assert_eq!(kind(b"i-10000000000000000000"), ErrorKind::InvalidInt);
        for digits in [MAX_LENGTH_DIGITS - 1, MAX_LENGTH_DIGITS] {
            let prefix = "9".repeat(digits);
            assert_eq!(kind(prefix.as_bytes()), ErrorKind::UnexpectedEof);
            assert_eq!(
                kind(format!("{prefix}:").as_bytes()),
                ErrorKind::InvalidLength
            );
        }
        assert_eq!(
            kind("9".repeat(MAX_LENGTH_DIGITS + 1).as_bytes()),
            ErrorKind::InvalidLength
        );
        assert!(decode(b"4:abcd").is_ok());
        assert_eq!(kind(b"5:abcd"), ErrorKind::InvalidLength);
    }

    #[test]
    fn byte_and_element_limits() {
        let decoder = Decoder::default();
        for (limit, inputs) in [
            (
                DecodeLimits {
                    max_input_len: 5,
                    ..DecodeLimits::default()
                },
                [&b"2:ab"[..], b"3:abc", b"4:abcd"],
            ),
            (
                DecodeLimits {
                    max_string_len: 3,
                    ..DecodeLimits::default()
                },
                [&b"2:ab"[..], b"3:abc", b"4:abcd"],
            ),
            (
                DecodeLimits {
                    max_list_items: 2,
                    ..DecodeLimits::default()
                },
                [&b"l0:e"[..], b"l0:0:e", b"l0:0:0:e"],
            ),
            (
                DecodeLimits {
                    max_dict_entries: 2,
                    ..DecodeLimits::default()
                },
                [&b"d1:a0:e"[..], b"d1:a0:1:b0:e", b"d1:a0:1:b0:1:c0:e"],
            ),
            (
                DecodeLimits {
                    max_values: 4,
                    ..DecodeLimits::default()
                },
                [&b"ll0:ee"[..], b"ll0:e0:e", b"ll0:e0:0:e"],
            ),
        ] {
            assert!(decoder.decode_with_limits(inputs[0], limit).is_ok());
            assert!(decoder.decode_with_limits(inputs[1], limit).is_ok());
            assert_eq!(
                decoder
                    .decode_with_limits(inputs[2], limit)
                    .unwrap_err()
                    .kind,
                ErrorKind::InvalidLength
            );
        }
        let limit = DecodeLimits {
            max_input_len: 3,
            ..DecodeLimits::default()
        };
        assert_eq!(
            decoder
                .decode_prefix_with_limits(b"i1eTAIL", limit)
                .unwrap()
                .1,
            b"TAIL"
        );
        assert_eq!(
            decoder
                .decode_prefix_with_limits(b"li1eeTAIL", limit)
                .unwrap_err()
                .kind,
            ErrorKind::InvalidLength
        );
    }

    #[test]
    fn field_limits_keep_global_value_budget_and_allow_following_fields() {
        let input = b"d1:ad1:x1:ye1:bi2ee";
        let decode = |max_encoded_len, max_values| {
            Decoder::default().decode_with_field_limits(
                input,
                DecodeLimits {
                    max_values,
                    ..DecodeLimits::default()
                },
                (),
                |(), key, _| {
                    Ok(FieldLimits {
                        max_encoded_len: (key == b"a").then_some((max_encoded_len, "a bytes")),
                        ..FieldLimits::default()
                    })
                },
            )
        };
        let value = decode(b"d1:x1:ye".len(), 4).unwrap();
        let dict = value.as_dict().unwrap();
        assert_eq!(dict.get_dict(b"a").unwrap().raw(), b"d1:x1:ye");
        assert_eq!(dict.get_int(b"b"), Some(2));
        assert_eq!(
            decode(6, 4).unwrap_err().kind,
            ErrorKind::FieldLimit("a bytes")
        );
        assert_eq!(decode(8, 3).unwrap_err().kind, ErrorKind::InvalidLength);
    }

    #[test]
    fn trailing_and_prefix() {
        assert_eq!(kind(b"i1ei2e"), ErrorKind::TrailingData);
        let (v, rest) = decode_prefix(b"d1:ai1eeRAW").unwrap();
        assert_eq!(v.as_dict().unwrap().get_int(b"a"), Some(1));
        assert_eq!(rest, b"RAW");
    }

    proptest! {
        #[test]
        fn list_budget_counts_each_value(count in 0usize..128, max in 0usize..128) {
            let input = format!("l{}e", "0:".repeat(count));
            let limits = DecodeLimits { max_list_items: max, ..DecodeLimits::default() };
            let decoded = Decoder::default().decode_with_limits(input.as_bytes(), limits);
            prop_assert_eq!(decoded.is_ok(), count <= max);
        }
    }
}
