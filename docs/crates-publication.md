This text has not been submitted to crates.io.

The three records below are public GET responses read on 2026-12-06. No registry token was read or written. `cargo publish` was not run.

## `quinn-proto`

`GET https://crates.io/api/v1/crates/quinn-proto` returned HTTP 200. The crate object includes:

```json
{"name":"quinn-proto","max_version":"0.11.19","newest_version":"0.11.19","trustpub_only":false,"repository":"https://github.com/quinn-rs/quinn"}
```

The newest version object in that same response includes `"num": "0.11.19"` and `"license": "MIT OR Apache-2.0"`.

That registry crate is the upstream at `https://github.com/quinn-rs/quinn`. It is not the patch in `vendor/quinn-proto`. The local package name stays `quinn-proto`. The local version stays `0.11.19`. Replacing the path patch with the registry crate would drop the patches already kept in this tree.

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

While that response says the crate does not exist, the free name for a future Quinn patch is `json-rpc-quinn-proto`. This file does not choose another name.

## What stays

Both conditions for replacing the path patch are unmet on this read. The workspace keeps `version = "0.1.0"` and `publish = false`. The root manifest keeps:

```toml
exclude = ["vendor/quinn-proto", "vendor/tstrans-srt-sys"]
```

```toml
[patch.crates-io]
quinn-proto = { path = "vendor/quinn-proto" }
tstrans-srt-sys = { path = "vendor/tstrans-srt-sys" }
```

`json-rpc-server/fuzz/Cargo.toml` keeps `quinn-proto = { path = "../../vendor/quinn-proto" }`. `json-rpc-datagram` keeps `package = "tstrans-srt-sys"` and requirement `0.8`. `publish = true` is not set here. That line waits until both forks are on crates.io under names this owner owns.
