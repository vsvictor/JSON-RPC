#!/usr/bin/env python3
"""Read nine accepted event files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-quic/src/server/transports/http3.rs",
        "dc996bc95039fde6adb58e69cc16965f614fcba9f43c724fbaf8b3420bc142ae",
    ),
    (
        "json-rpc-quic/src/server/transports/quic.rs",
        "7651db139827995eeac7df84d624c27b9d41a89746216ad7adf4510777003409",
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
        "587597e3e425a98bc08588d008c26eba60f841d243beed75b5c0eaa33d4123b7",
    ),
    (
        "json-rpc-iot/src/coap_ws.rs",
        "7703b2438551c563b43690b0ed28628c851765c1f4ec7783a21819d7b51389cb",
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
