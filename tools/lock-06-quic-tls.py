#!/usr/bin/env python3
"""Read seven accepted QUIC TLS files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-quic/src/profile.rs",
        "ee0de387688b6332ad1b3c0cdaf2454b4f9edc8f41738ccd2e8b08c22fb36288",
    ),
    (
        "json-rpc-quic/src/client_trust.rs",
        "a7d6287528ec788ac98639a99471a8f6b19adc90a315a8e2c4d3356f06fba351",
    ),
    (
        "json-rpc-quic/src/identity.rs",
        "c6c206dfa47178c557b5af8fbc10d8d6dbaafe1e69ee937847d9944479038b74",
    ),
    (
        "json-rpc-quic/src/client/transports/quic.rs",
        "92d97c3a3c5252257aafa0cb1b8440f50a47f95f366958540f88d76f4795dce8",
    ),
    (
        "json-rpc-quic/src/server/transports/quic.rs",
        "352680a23f168242cc8bf92009eaf1707a58442c02b85c3a11c21e862174c256",
    ),
    (
        "json-rpc-ffi/src/bind.rs",
        "aaf7ce41c6c3333bdd2f972d6ee9d5359b9a9a961a723da137ac35c4f59d99a2",
    ),
    (
        "json-rpc-quic/Cargo.toml",
        "0105a9a46cffeee40dfe46937eb4d0af7dde7ab9dda00ed39fcfbccc2787c6d6",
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
    print("lock-06-quic-tls: 7 files SHA-256 held")


if __name__ == "__main__":
    main()
