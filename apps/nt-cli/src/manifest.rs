//! Batch manifest (version 1) for `nt download-batch`.
//!
//! ```json
//! {"version":1,"torrents":[{"id":"torrent-001","torrent":"/abs/a.torrent","peers":["127.0.0.1:49152"]}]}
//! ```
//!
//! The workspace has no JSON dependency, so this is a small strict reader: standard JSON only
//! (no comments, no trailing commas), bounded input size, nesting depth and entry counts.
//! Unknown object keys are ignored (forward compatibility); duplicate keys are an error.

use std::net::SocketAddr;
use std::path::PathBuf;

/// Largest manifest file accepted.
pub const MAX_MANIFEST_BYTES: usize = 16 * 1024 * 1024;
/// Most torrents in one manifest.
pub const MAX_TORRENTS: usize = 4096;
/// Most explicit peers per torrent.
pub const MAX_PEERS: usize = 65_536;
/// Longest string accepted (ids, paths, addresses).
const MAX_STRING: usize = 4096;
/// Deepest nesting accepted.
const MAX_DEPTH: usize = 16;

/// One torrent of the batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// Caller-chosen identifier, echoed in the output events.
    pub id: String,
    /// Path of the `.torrent` file.
    pub torrent: PathBuf,
    /// Explicit peers to connect to.
    pub peers: Vec<SocketAddr>,
}

#[derive(Debug)]
enum Json {
    Null,
    Bool,
    /// The number's text (validated JSON syntax).
    Num(String),
    Str(String),
    Arr(Vec<Json>),
    Obj(Vec<(String, Json)>),
}

struct Parser<'a> {
    s: &'a [u8],
    i: usize,
}

impl Parser<'_> {
    fn err<T>(&self, msg: &str) -> Result<T, String> {
        Err(format!("invalid JSON at byte {}: {msg}", self.i))
    }

    fn ws(&mut self) {
        while matches!(self.s.get(self.i), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.i += 1;
        }
    }

    fn eat(&mut self, lit: &str) -> Result<(), String> {
        if self.s[self.i..].starts_with(lit.as_bytes()) {
            self.i += lit.len();
            Ok(())
        } else {
            self.err(&format!("expected `{lit}`"))
        }
    }

    fn value(&mut self, depth: usize) -> Result<Json, String> {
        if depth > MAX_DEPTH {
            return self.err("nested too deeply");
        }
        self.ws();
        match self.s.get(self.i) {
            None => self.err("unexpected end"),
            Some(b'{') => self.object(depth),
            Some(b'[') => self.array(depth),
            Some(b'"') => self.string().map(Json::Str),
            Some(b't') => self.eat("true").map(|()| Json::Bool),
            Some(b'f') => self.eat("false").map(|()| Json::Bool),
            Some(b'n') => self.eat("null").map(|()| Json::Null),
            Some(b'-' | b'0'..=b'9') => self.number(),
            Some(_) => self.err("unexpected character"),
        }
    }

    fn digits(&mut self) -> usize {
        let from = self.i;
        while matches!(self.s.get(self.i), Some(b'0'..=b'9')) {
            self.i += 1;
        }
        self.i - from
    }

    fn number(&mut self) -> Result<Json, String> {
        let start = self.i;
        if self.s.get(self.i) == Some(&b'-') {
            self.i += 1;
        }
        let lead_zero = self.s.get(self.i) == Some(&b'0');
        let n = self.digits();
        if n == 0 || (lead_zero && n > 1) {
            return self.err("bad number");
        }
        if self.s.get(self.i) == Some(&b'.') {
            self.i += 1;
            if self.digits() == 0 {
                return self.err("bad number");
            }
        }
        if matches!(self.s.get(self.i), Some(b'e' | b'E')) {
            self.i += 1;
            if matches!(self.s.get(self.i), Some(b'+' | b'-')) {
                self.i += 1;
            }
            if self.digits() == 0 {
                return self.err("bad number");
            }
        }
        // ASCII only, so the lossy conversion is exact.
        Ok(Json::Num(
            String::from_utf8_lossy(&self.s[start..self.i]).into_owned(),
        ))
    }

    fn hex4(&mut self) -> Result<u32, String> {
        let Some(h) = self.s.get(self.i..self.i + 4) else {
            return self.err("short \\u escape");
        };
        let mut v = 0;
        for &b in h {
            let d = match b {
                b'0'..=b'9' => b - b'0',
                b'a'..=b'f' => b - b'a' + 10,
                b'A'..=b'F' => b - b'A' + 10,
                _ => return self.err("bad \\u escape"),
            };
            v = v * 16 + u32::from(d);
        }
        self.i += 4;
        Ok(v)
    }

    fn escape(&mut self) -> Result<char, String> {
        let Some(&e) = self.s.get(self.i) else {
            return self.err("unterminated string");
        };
        self.i += 1;
        Ok(match e {
            b'"' => '"',
            b'\\' => '\\',
            b'/' => '/',
            b'b' => '\u{8}',
            b'f' => '\u{c}',
            b'n' => '\n',
            b'r' => '\r',
            b't' => '\t',
            b'u' => {
                let hi = self.hex4()?;
                let cp = if (0xD800..0xDC00).contains(&hi) {
                    if !self.s[self.i..].starts_with(b"\\u") {
                        return self.err("lone surrogate");
                    }
                    self.i += 2;
                    let lo = self.hex4()?;
                    if !(0xDC00..0xE000).contains(&lo) {
                        return self.err("lone surrogate");
                    }
                    0x10000 + ((hi - 0xD800) << 10) + (lo - 0xDC00)
                } else {
                    hi
                };
                match char::from_u32(cp) {
                    Some(c) => c,
                    None => return self.err("lone surrogate"),
                }
            }
            _ => return self.err("bad escape"),
        })
    }

    fn string(&mut self) -> Result<String, String> {
        self.i += 1; // opening quote
        let mut out: Vec<u8> = Vec::new();
        loop {
            let Some(&b) = self.s.get(self.i) else {
                return self.err("unterminated string");
            };
            self.i += 1;
            match b {
                b'"' => break,
                0..=0x1f => return self.err("control character in string"),
                b'\\' => {
                    let c = self.escape()?;
                    let mut buf = [0u8; 4];
                    out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
                }
                _ => out.push(b),
            }
            if out.len() > MAX_STRING {
                return self.err("string too long");
            }
        }
        String::from_utf8(out).or_else(|_| self.err("string is not UTF-8"))
    }

    fn array(&mut self, depth: usize) -> Result<Json, String> {
        self.i += 1;
        let mut items = Vec::new();
        self.ws();
        if self.s.get(self.i) == Some(&b']') {
            self.i += 1;
            return Ok(Json::Arr(items));
        }
        loop {
            if items.len() > MAX_PEERS.max(MAX_TORRENTS) {
                return self.err("array too long");
            }
            items.push(self.value(depth + 1)?);
            self.ws();
            match self.s.get(self.i) {
                Some(b',') => self.i += 1,
                Some(b']') => {
                    self.i += 1;
                    return Ok(Json::Arr(items));
                }
                _ => return self.err("expected `,` or `]`"),
            }
        }
    }

    fn object(&mut self, depth: usize) -> Result<Json, String> {
        self.i += 1;
        let mut items: Vec<(String, Json)> = Vec::new();
        self.ws();
        if self.s.get(self.i) == Some(&b'}') {
            self.i += 1;
            return Ok(Json::Obj(items));
        }
        loop {
            self.ws();
            if self.s.get(self.i) != Some(&b'"') {
                return self.err("expected a string key");
            }
            let key = self.string()?;
            if items.iter().any(|(k, _)| *k == key) {
                return self.err(&format!("duplicate key `{key}`"));
            }
            self.ws();
            if self.s.get(self.i) != Some(&b':') {
                return self.err("expected `:`");
            }
            self.i += 1;
            items.push((key, self.value(depth + 1)?));
            if items.len() > 64 {
                return self.err("object has too many keys");
            }
            self.ws();
            match self.s.get(self.i) {
                Some(b',') => self.i += 1,
                Some(b'}') => {
                    self.i += 1;
                    return Ok(Json::Obj(items));
                }
                _ => return self.err("expected `,` or `}`"),
            }
        }
    }
}

fn field<'a>(obj: &'a [(String, Json)], key: &str) -> Option<&'a Json> {
    obj.iter().find(|(k, _)| k == key).map(|(_, v)| v)
}

fn kind(v: &Json) -> &'static str {
    match v {
        Json::Null => "null",
        Json::Bool => "a boolean",
        Json::Num(_) => "a number",
        Json::Str(_) => "a string",
        Json::Arr(_) => "an array",
        Json::Obj(_) => "an object",
    }
}

fn parse_peers(n: usize, v: Option<&Json>) -> Result<Vec<SocketAddr>, String> {
    let list = match v {
        None => return Ok(Vec::new()),
        Some(Json::Arr(list)) => list,
        Some(_) => return Err(format!("torrents[{n}].peers must be an array")),
    };
    if list.len() > MAX_PEERS {
        return Err(format!(
            "torrents[{n}].peers has more than {MAX_PEERS} entries"
        ));
    }
    list.iter()
        .map(|a| {
            let Json::Str(a) = a else {
                return Err(format!("torrents[{n}].peers must hold strings"));
            };
            a.parse::<SocketAddr>()
                .map_err(|e| format!("torrents[{n}].peers: bad address `{a}`: {e}"))
        })
        .collect()
}

/// Parses and validates a version-1 manifest.
///
/// # Errors
/// A message naming the problem: size cap, malformed JSON, unsupported version, wrong field
/// types, empty or duplicate ids, bad peer addresses.
pub fn parse(bytes: &[u8]) -> Result<Vec<Entry>, String> {
    if bytes.len() > MAX_MANIFEST_BYTES {
        return Err(format!("manifest larger than {MAX_MANIFEST_BYTES} bytes"));
    }
    let mut p = Parser { s: bytes, i: 0 };
    // Skip a UTF-8 byte order mark.
    if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        p.i = 3;
    }
    let root = p.value(0)?;
    p.ws();
    if p.i != bytes.len() {
        return p.err("trailing data");
    }
    let Json::Obj(root) = root else {
        return Err("manifest must be a JSON object".into());
    };
    match field(&root, "version") {
        Some(Json::Num(n)) if n == "1" => {}
        Some(Json::Num(n)) => return Err(format!("unsupported manifest version {n} (want 1)")),
        Some(v) => {
            return Err(format!(
                "manifest `version` must be a number, not {}",
                kind(v)
            ));
        }
        None => return Err("manifest has no `version`".into()),
    }
    let Some(Json::Arr(torrents)) = field(&root, "torrents") else {
        return Err("manifest `torrents` must be an array".into());
    };
    if torrents.len() > MAX_TORRENTS {
        return Err(format!("more than {MAX_TORRENTS} torrents in the manifest"));
    }
    let mut out: Vec<Entry> = Vec::with_capacity(torrents.len());
    for (n, t) in torrents.iter().enumerate() {
        let Json::Obj(t) = t else {
            return Err(format!("torrents[{n}] must be an object"));
        };
        let text = |key: &str| match field(t, key) {
            Some(Json::Str(s)) if !s.is_empty() => Ok(s.clone()),
            Some(_) => Err(format!("torrents[{n}].{key} must be a non-empty string")),
            None => Err(format!("torrents[{n}] has no `{key}`")),
        };
        let id = text("id")?;
        if out.iter().any(|e| e.id == id) {
            return Err(format!("duplicate torrent id `{id}`"));
        }
        let torrent = PathBuf::from(text("torrent")?);
        let peers = parse_peers(n, field(t, "peers"))?;
        out.push(Entry { id, torrent, peers });
    }
    Ok(out)
}

/// Reads and parses the manifest file.
///
/// # Errors
/// I/O failure or anything [`parse`] rejects.
pub fn load(path: &std::path::Path) -> Result<Vec<Entry>, String> {
    use std::io::Read as _;
    let file = std::fs::File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut bytes = Vec::new();
    file.take(MAX_MANIFEST_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    parse(&bytes).map_err(|e| format!("{}: {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_manifest() {
        let m = r#" {"version":1,"extra":[1,2,{"x":null}],"torrents":[
            {"id":"torrent-001","torrent":"/tmp/a b.torrent","peers":["127.0.0.1:49152","[::1]:7"]},
            {"id":"t\u00e9","torrent":"/x/\ud83d\ude00.torrent"}]} "#;
        let e = parse(m.as_bytes()).expect("parse");
        assert_eq!(e.len(), 2);
        assert_eq!(e[0].id, "torrent-001");
        assert_eq!(e[0].torrent, PathBuf::from("/tmp/a b.torrent"));
        assert_eq!(e[0].peers.len(), 2);
        assert_eq!(e[1].id, "t\u{e9}");
        assert_eq!(e[1].torrent, PathBuf::from("/x/\u{1f600}.torrent"));
        assert!(e[1].peers.is_empty());
        assert!(
            parse(br#"{"version":1,"torrents":[]}"#)
                .expect("empty")
                .is_empty()
        );
    }

    #[test]
    fn rejects_wrong_version() {
        for v in ["2", "0", "1.0", "\"1\"", "1e0", "null"] {
            let m = format!(r#"{{"version":{v},"torrents":[]}}"#);
            assert!(parse(m.as_bytes()).is_err(), "version {v}");
        }
        assert!(parse(br#"{"torrents":[]}"#).is_err());
    }

    #[test]
    fn rejects_malformed() {
        let bad: &[&str] = &[
            "",
            "[]",
            "{",
            r#"{"version":1,"torrents":[],}"#,
            r#"{"version":1,"torrents":[]} x"#,
            r#"{"version":1,"version":1,"torrents":[]}"#,
            r#"{"version":01,"torrents":[]}"#,
            r#"{"version":1,"torrents":[{"id":"a"}]}"#,
            r#"{"version":1,"torrents":[{"id":"","torrent":"x"}]}"#,
            r#"{"version":1,"torrents":[{"id":"a","torrent":"x","peers":["nope"]}]}"#,
            r#"{"version":1,"torrents":[{"id":"a","torrent":"x","peers":[1]}]}"#,
            r#"{"version":1,"torrents":[{"id":"a","torrent":"x"},{"id":"a","torrent":"y"}]}"#,
            r#"{"version":1,"torrents":["a\q"]}"#,
            "{\"version\":1,\"torrents\":[\"a\nb\"]}",
            r#"{"version":1,"torrents":["\ud800"]}"#,
        ];
        for m in bad {
            assert!(parse(m.as_bytes()).is_err(), "{m}");
        }
    }

    #[test]
    fn rejects_oversize() {
        let deep = format!("{}1{}", "[".repeat(100), "]".repeat(100));
        assert!(parse(deep.as_bytes()).is_err());
        let long = format!(
            r#"{{"version":1,"torrents":[{{"id":"{}","torrent":"x"}}]}}"#,
            "a".repeat(5000)
        );
        assert!(parse(long.as_bytes()).is_err());
        let many = format!(
            r#"{{"version":1,"torrents":[{}]}}"#,
            vec![r#"{"id":"a","torrent":"x"}"#; MAX_TORRENTS + 1].join(",")
        );
        assert!(parse(many.as_bytes()).is_err());
        assert!(parse(&vec![b' '; MAX_MANIFEST_BYTES + 1]).is_err());
    }

    mod fuzz {
        use proptest::prelude::*;

        use super::*;

        const SEED: &[u8] = br#"{"version":1,"x":[1,-2.5e3,true,null,"\u00e9"],"torrents":[{"id":"a","torrent":"/t/a","peers":["127.0.0.1:1","[::1]:2"]},{"id":"b","torrent":"/t/b"}]}"#;

        proptest! {
            /// Untrusted input: any bytes give `Ok` or `Err`, never a panic.
            #[test]
            fn random_bytes_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
                let _ = parse(&bytes);
            }

            /// Bytes made mostly of JSON punctuation reach deeper parser states.
            #[test]
            fn json_like_bytes_never_panic(
                bytes in prop::collection::vec(
                    prop::sample::select(br#"{}[]",:\-+.eE0123456789tfnuaslr "#.to_vec()),
                    0..256,
                ),
            ) {
                let _ = parse(&bytes);
            }

            /// Mutated, truncated and extended valid manifests never panic.
            #[test]
            fn mutated_manifest_never_panics(
                edits in prop::collection::vec((0..SEED.len(), any::<u8>()), 0..8),
                cut in 0..=SEED.len(),
                tail in prop::collection::vec(any::<u8>(), 0..16),
            ) {
                let mut m = SEED.to_vec();
                for (i, b) in edits {
                    m[i] = b;
                }
                m.truncate(cut);
                m.extend_from_slice(&tail);
                let _ = parse(&m);
            }
        }

        #[test]
        fn the_seed_is_valid() {
            assert_eq!(parse(SEED).expect("valid").len(), 2);
        }
    }
}
