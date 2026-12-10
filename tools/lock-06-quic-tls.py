#!/usr/bin/env python3
"""Read eight accepted QUIC TLS files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-quic/src/profile.rs",
        "fc3504e4a151c2dd4bbe033cc6f0858c11f82f04e113be75342c598e0cc68f56",
    ),
    (
        "json-rpc-quic/src/client_trust.rs",
        "2ef43e768ecc1cf937c6648d0cab60314a3c282d5d7261e20f07057125993c3e",
    ),
    (
        "json-rpc-quic/src/identity.rs",
        "1cedc138c7ec324657ed4279753abf8bcd59b26b6c71ac5a0a45c01417c48e1d",
    ),
    (
        "json-rpc-quic/src/client/transports/quic.rs",
        "164568ef69f2fc552f6b2953f346881ee97a9008a4cd878c18d8c955cd0b2361",
    ),
    (
        "json-rpc-quic/src/server/transports/quic.rs",
        "6d59897c8428615a0d35a36f6dcdbcc5ecdf386b96a8dcd7c1783ccf1a31568f",
    ),
    (
        "json-rpc-ffi/src/bind.rs",
        "a81f67eedb5b60fbac0b84e7f4bcdc699486561178b6d85e3d155311c8e0fd75",
    ),
    (
        "json-rpc-quic/Cargo.toml",
        "fbdbacf9182cae548cfb77be26d38a9486befd08fb523fe393cfe9efe487f8e7",
    ),
    (
        "vendor/quinn-proto/src/connection/mod.rs",
        "7522dfa9f835cdd91fe2392d02dada7d38ccdc90ec6417209a63c5bed71dd637",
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
    print("lock-06-quic-tls: 8 files SHA-256 held")


if __name__ == "__main__":
    main()
