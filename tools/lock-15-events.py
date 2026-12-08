#!/usr/bin/env python3
"""Read nine accepted event files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-quic/src/server/transports/http3.rs",
        "b4b2ab0666017e1947130d9385406f5f02a9ca4690111da7f909c9488a116d15",
    ),
    (
        "json-rpc-quic/src/server/transports/quic.rs",
        "6d59897c8428615a0d35a36f6dcdbcc5ecdf386b96a8dcd7c1783ccf1a31568f",
    ),
    (
        "json-rpc-server/src/lib.rs",
        "62659c0c98fcf9235c954dcd871779d1e4995940ee8408d6e5a522e6ff9cb1ca",
    ),
    (
        "json-rpc-runtime/src/listen.rs",
        "32ff3dab4ab764f3f7bc76b57064f2b3088c2bc86dbdfd9ad27928be68f0db9c",
    ),
    (
        "json-rpc-ext/src/lib.rs",
        "0d3a9299a64554fba7b4ef40edc7acbb45ff046db0906b117a8dc68741aba3f5",
    ),
    (
        "json-rpc-tcp/src/duplex.rs",
        "abc16ba2e8bf49b4d1baed07efaeb272c3718ee75bbf8812e921a843b3870156",
    ),
    (
        "json-rpc-iot/src/coap_udp.rs",
        "3689deb3950b3b456246e3ab70d5f1b953ab22cb3ac45a8995b097086e533e49",
    ),
    (
        "json-rpc-iot/src/coap_ws.rs",
        "f14ab65d75e1101b485b82ff0a3710aba9cb8442b95cfd36c21b241a532f594e",
    ),
    (
        "json-rpc-iot/src/broker_server.rs",
        "15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c",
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
    print("lock-15-events: 9 files SHA-256 held")


if __name__ == "__main__":
    main()
