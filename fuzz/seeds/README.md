# BEP 52 fuzz seeds

Build from the repository root with `cargo +nightly fuzz build`. To fuzz a target
using its checked-in seeds, pass the seeds as a second corpus directory. New
inputs go into the first directory.

```sh
target=v2hash_fetcher  # or v2hash_server or v2hash_roundtrip
mkdir -p "fuzz/corpus/$target"
cargo +nightly fuzz run "$target" "fuzz/corpus/$target" "fuzz/seeds/$target"
```

- `v2hash_roundtrip` takes a raw header followed by optional hash bytes. It
  constructs all three message variants and checks successful encodings through
  the peer frame decoder. The hashes seed includes an uncle hash.
- `v2hash_server` takes a raw message 21 payload. Its seeds include a request for
  the cached piece layer, a request below that layer, and a truncated header.
- `v2hash_fetcher` takes one byte selecting the connection, followed by the
  message ID and raw payload. Its seeds cover a matching reject, a valid padded
  proof, an invalid padding hash, and a valid proof received from the wrong peer.
