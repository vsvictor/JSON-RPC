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
        "352680a23f168242cc8bf92009eaf1707a58442c02b85c3a11c21e862174c256",
    ),
    (
        "json-rpc-server/src/lib.rs",
        "db5a3c632783f65bdb36ba6fec2477ee3c5d619f11117d9b0172beab01619200",
    ),
    (
        "json-rpc-runtime/src/listen.rs",
        "d1eb356f68b336c4f2aa94acb3348493c17fdf57c825d2d37fc94111b2710710",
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
        "f1b34acba8e01af26ba39f6be29ef3599c502c12ceb3181bf7b47434e6f2cbdf",
    ),
    (
        "json-rpc-iot/src/coap_ws.rs",
        "1424538bc808efba20c9f8403c76d20ddafb7dcee52cb476c0a66bc58f5599d1",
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
