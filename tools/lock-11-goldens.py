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
        "3e7a64f2c14b89d222a32fe4b64196e6cb6948e3890f358736798ae5dc939934",
    ),
    (
        "vendor/quinn-proto/src/congestion/bbr/mod.rs",
        "7e58e19354a6d1d4d6c13a0d566706c00a6fb9f595edd1a705913e536d5d3b4a",
    ),
    (
        "json-rpc-datagram/src/codec.rs",
        "67a4af189ca0be0552c0450b93c7f8f6d8f7442e478e7987e05b6800436c4792",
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
        "dfe51f393c8de47186146c1ef222f9ef5489fdaf1c005b83c8efdbc86554d534",
    ),
    (
        "json-rpc-iot/src/broker_server.rs",
        "15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c",
    ),
    (
        "json-rpc-iot/Cargo.toml",
        "5730378d9253eb371ce218d491712b61629cd588529cf8d90a092fc9046dc1fb",
    ),
    (
        "json-rpc-server/src/lib.rs",
        "62659c0c98fcf9235c954dcd871779d1e4995940ee8408d6e5a522e6ff9cb1ca",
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
