#!/usr/bin/env python3
"""Read seven accepted QUIC TLS files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-quic/src/profile.rs",
        "a7dec7f6088a8983a970c969c27962bd27eca852fac0ce3826469249d77aed8d",
    ),
    (
        "json-rpc-quic/src/client_trust.rs",
        "e7b7e41671dfeb2d80e28ed4cf76ae24a85b45476b91f37f527bd7b316ebd2a7",
    ),
    (
        "json-rpc-quic/src/identity.rs",
        "6060ae7f645ec4b50450a2e890217b7eb6874bd3bbe3222c7f9ec0bf3076fd1d",
    ),
    (
        "json-rpc-quic/src/client/transports/quic.rs",
        "f287a56965bf26baa71f8a6c8e88657cdbd3a9ae185c6947dc28202bbdddb249",
    ),
    (
        "json-rpc-quic/src/server/transports/quic.rs",
        "352680a23f168242cc8bf92009eaf1707a58442c02b85c3a11c21e862174c256",
    ),
    (
        "json-rpc-ffi/src/bind.rs",
        "9e809cf62e65815efe4922a0802dfd3b28ef6efbe8d1695c54a27158111f4822",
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
