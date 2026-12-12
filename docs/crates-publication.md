This text has not been submitted to crates.io.

The three records below are public GET responses read on 2026-12-06. No registry token was read or written. `cargo publish` was not run.

## `quinn-proto`

`GET https://crates.io/api/v1/crates/quinn-proto` returned HTTP 200. The crate object includes:

```json
{"name":"quinn-proto","max_version":"0.11.19","newest_version":"0.11.19","trustpub_only":false,"repository":"https://github.com/quinn-rs/quinn"}
```

The newest version object in that same response includes `"num": "0.11.19"` and `"license": "MIT OR Apache-2.0"`.

That registry crate is the upstream at `https://github.com/quinn-rs/quinn`. This tree has no directory `vendor/quinn-proto` and no path patch of `quinn-proto`.

## `tstrans-srt-sys`

`GET https://crates.io/api/v1/crates/tstrans-srt-sys` returned HTTP 200. The crate object includes:

```json
{"name":"tstrans-srt-sys","max_version":"0.10.0","newest_version":"0.10.0","trustpub_only":true,"repository":"https://github.com/aklofas/ts-transformer"}
```

The newest version object in that same response includes `"num": "0.10.0"` and `"license": "MIT OR Apache-2.0"`.

The name on the registry is tied to `aklofas/ts-transformer`. This file gives no other name for the local package. The local name stays `tstrans-srt-sys`. The local version stays `0.8.0`. A later `NOTICE` declaration is not in this tree, so this step does not upload the local package under that declaration.

## `json-rpc-quinn-proto`

`GET https://crates.io/api/v1/crates/json-rpc-quinn-proto` returned HTTP 404:

```json
{"errors":[{"detail":"crate `json-rpc-quinn-proto` does not exist"}]}
```

The response says the crate does not exist. This file does not choose a crate name.

## What stays

The workspace keeps `version = "0.1.0"` and `publish = false`. The root manifest keeps:

```toml
exclude = ["vendor/s2n-quic", "vendor/tstrans-srt-sys", "vendor/webrtc-util"]
```

```toml
[patch.crates-io]
tstrans-srt-sys = { path = "vendor/tstrans-srt-sys" }
webrtc-util = { path = "vendor/webrtc-util" }
```

`json-rpc-datagram` keeps `package = "tstrans-srt-sys"` and requirement `0.8`. `publish = true` is not set here.
