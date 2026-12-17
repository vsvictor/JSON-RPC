This text has not been submitted to crates.io.

The record below is a public GET response read on 2026-12-06. No registry token was read or written. `cargo publish` was not run.

## `tstrans-srt-sys`

`GET https://crates.io/api/v1/crates/tstrans-srt-sys` returned HTTP 200. The crate object includes:

```json
{"name":"tstrans-srt-sys","max_version":"0.10.0","newest_version":"0.10.0","trustpub_only":true,"repository":"https://github.com/aklofas/ts-transformer"}
```

The newest version object in that same response includes `"num": "0.10.0"` and `"license": "MIT OR Apache-2.0"`.

The name on the registry is tied to `aklofas/ts-transformer`. This file gives no other name for the local package. The local name stays `tstrans-srt-sys`. The local version stays `0.8.0`. A later `NOTICE` declaration is not in this tree, so this step does not upload the local package under that declaration.

## What the flag covers

`[workspace.package]` keeps `version = "0.1.0"` and sets `publish = true`. `cargo publish` was not run. This step does not write a registry token. The twenty members inherit that flag through `publish.workspace = true`:

- `json-rpc-plugin`
- `json-rpc`
- `json-rpc-backend`
- `json-rpc-callback`
- `json-rpc-cli`
- `json-rpc-client`
- `json-rpc-config`
- `json-rpc-core`
- `json-rpc-datagram`
- `json-rpc-ext`
- `json-rpc-ffi`
- `json-rpc-gateway`
- `json-rpc-iot`
- `json-rpc-macros`
- `json-rpc-quic`
- `json-rpc-runtime`
- `json-rpc-server`
- `json-rpc-tcp`
- `json-rpc-transport`
- `json-rpc-websockets`

`json-rpc-server/fuzz` keeps its own `publish = false` and is not one of these twenty. The root manifest keeps:

```toml
exclude = ["vendor/s2n-quic", "vendor/tstrans-srt-sys", "vendor/webrtc-util"]
```

```toml
[patch.crates-io]
tstrans-srt-sys = { path = "vendor/tstrans-srt-sys" }
webrtc-util = { path = "vendor/webrtc-util" }
```

`json-rpc-datagram` keeps `package = "tstrans-srt-sys"` and requirement `0.8`. The local package stays version `0.8.0` under `vendor/tstrans-srt-sys`. It is not a workspace member and is not in the list above. Its manifest name is unchanged.
