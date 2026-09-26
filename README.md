# conduit

Resource/context aggregation middleware between agent runtimes and the model (MCP federation, hcom, artifact server, wiki/context/ARD) — feeds hub and telos Ptyktos primitives underneath.

## What it is

conduit is part of the Ptyktos substrate — a Rust-native stack extracted from
the Ptyktos fold monorepo and now published as a stand-alone crate.


$LIBRS_DOC

## Build

```sh
cargo build --release
```

## Surfaces

| Surface | Where |
|---|---|
| Crate root | `src/lib.rs` |
| Binary (if any) | `src/bin/<bin>` |

## Integration

Pin via Cargo:

```toml
[dependencies]
conduit = { path = "../conduit" }
```

Ptyktos substrate: crates.io: `conduit`

## License

SPDX: `MIT`. Ptyktos substrate (fold-extracted).
