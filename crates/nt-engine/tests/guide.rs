//! `docs/ENGINE_API.md` quotes `examples/embed.rs` in full; this keeps the two in sync.

#[test]
fn guide_quotes_the_embed_example() {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
    let read = |path: &str| {
        std::fs::read_to_string(format!("{root}/{path}"))
            .unwrap_or_else(|e| panic!("{path}: {e}"))
            .replace("\r\n", "\n")
    };
    let guide = read("docs/ENGINE_API.md");
    let example = read("crates/nt-engine/examples/embed.rs");
    assert!(
        guide.contains(&format!("```rust\n{example}```")),
        "docs/ENGINE_API.md must quote crates/nt-engine/examples/embed.rs verbatim"
    );
}
