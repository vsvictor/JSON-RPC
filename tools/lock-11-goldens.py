#!/usr/bin/env python3
"""Read twelve accepted files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-iot/src/mqtt.rs",
        "395e52116051221bb838caa51a69f2eb7cc38869d1a10c20789d13feddb2d273",
    ),
    (
        "json-rpc-iot/src/amqp1.rs",
        "c127e50d98e619a5d0eff64e6f2b0088aba3871474aaf5ba179f9aa91ca250f9",
    ),
    (
        "json-rpc-server/src/sdp.rs",
        "f3580ac6b3880693b6c9814d56a6eb5561c64937420e8e4b564256dd387233c7",
    ),
    (
        "vendor/quinn-proto/src/congestion/bbr/mod.rs",
        "7e58e19354a6d1d4d6c13a0d566706c00a6fb9f595edd1a705913e536d5d3b4a",
    ),
    (
        "json-rpc-datagram/src/codec.rs",
        "a085a9a8cd2da0cfb920d06b8707d3c5404cb870b0b60039441ccdb83826419a",
    ),
    (
        "json-rpc-iot/src/wsu2.rs",
        "7bcea12a34d4f017edf7fa30e00d1392000d84fd4b6cac198042847aff378a8d",
    ),
    (
        "json-rpc-iot/src/wire.rs",
        "e2652395af0d807996f1b7db4a78cd73d5052efdfb8f776aa9110ee0080ebfb2",
    ),
    (
        "json-rpc-iot/src/amqp.rs",
        "09d3d7f091d5c9bee5a74120273326f583981d95d253f39a110221ab543755c4",
    ),
    (
        "json-rpc-iot/src/broker_server.rs",
        "15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c",
    ),
    (
        "json-rpc-iot/Cargo.toml",
        "a11ed5496f97b75f1009798e5a357ffcf2a0ed24f20c527dd5d81cc1b2c3c220",
    ),
    (
        "json-rpc-server/src/lib.rs",
        "db5a3c632783f65bdb36ba6fec2477ee3c5d619f11117d9b0172beab01619200",
    ),
    (
        "json-rpc-transport/src/session.rs",
        "397009667922694aa023282a2e56b6c693ed0c338ea2de5157bfaa87e4c51f63",
    ),
)


def main():
    mismatches = []
    for relative, expected in EXPECTED:
        path = ROOT / relative
        try:
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError as error:
            print(f"{relative}: {error}", file=sys.stderr)
            raise SystemExit(1)
        if digest != expected:
            mismatches.append(f"{relative}: SHA-256 {digest}")
    if mismatches:
        print("\n".join(mismatches), file=sys.stderr)
        raise SystemExit(1)
    print("lock-11-goldens: 12 files SHA-256 held")


if __name__ == "__main__":
    main()
