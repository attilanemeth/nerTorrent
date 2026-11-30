# Contributing

Thanks for your interest in nertorrent. Please read [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) and [`docs/DECISIONS.md`](docs/DECISIONS.md) before larger changes; open an issue first to discuss them.

## Building

See the build section of [`README.md`](README.md#building). The toolchain is pinned in `rust-toolchain.toml` (stable, edition 2024, no nightly features).

## Quality gates

Every pull request must pass these locally:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
cargo deny check --warn unmaintained
```

When you change `ui/`, also run `(cd ui && node --test)`. It uses plain `node:test` with no npm dependencies and enforces the no-inline-style/script rule needed for the content security policy.

New logic in sans-IO crates needs unit tests; invariants (picker, bitfield, merkle) need proptest tests. Performance-sensitive changes need a criterion benchmark in `nt-bench` and before/after numbers in the pull request. Say why you add a dependency, and prefer well-maintained crates.

## Conventions

- Code, identifiers, comments and commit messages are in English.
- Commit style: `<crate>: <imperative summary>`, for example `nt-picker: add rarest-first buckets`.
- Keep pull requests small: one crate or one feature each.
- User-visible changes add an entry under `## [Unreleased]` in [`CHANGELOG.md`](CHANGELOG.md).
- Changes to the public engine API (`nt-api`, `nt-engine`) update the rustdoc, [`docs/ENGINE_API.md`](docs/ENGINE_API.md), `crates/nt-engine/examples/embed.rs` and the `nt-api` section of [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) in the same pull request.

## Hard rules

- Protocol crates (`nt-bencode`, `nt-wire`, `nt-utp`, `nt-dht`, `nt-picker`, `nt-metainfo`) are sans-IO: pure state machines, no tokio, no sockets, no clock reads.
- `#![forbid(unsafe_code)]` in every crate, except where an exception is approved in `docs/DECISIONS.md`.
- No panics on network input. Every parser of untrusted bytes has a fuzz target in `fuzz/`.
- Every queue is bounded in bytes and pushes back to the socket when full. Disk I/O and hashing never run on tokio worker threads. No global locks, and never hold a lock across `.await`.

## License

The project is dual licensed under MIT or Apache-2.0. Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work, as defined in the Apache-2.0 license, is dual licensed as above, without any additional terms or conditions.

## How contributions land

The public repository receives one commit per release. Accepted pull requests are applied upstream by the maintainer, so a merged pull request may appear in the next release commit rather than as its own commit.
