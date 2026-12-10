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
        "4f13784fd9213cca0711e56392f99f4f0e459ab46addc6fc4a91b8c2aa717e77",
    ),
    (
        "json-rpc-server/src/lib.rs",
        "db5a3c632783f65bdb36ba6fec2477ee3c5d619f11117d9b0172beab01619200",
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
        "dc48894cdacbacb09eaff04dcea41ee4485eccfdb7ab02a5bad5a8d105dfd218",
    ),
    (
        "json-rpc-iot/src/coap_ws.rs",
        "ef730ffbcde6e59b85b156d1def17bb8718b6b54b62364b6968d74390fb18963",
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
