#!/usr/bin/env python3
"""Read eight accepted QUIC TLS files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-quic/src/profile.rs",
        "1e180862fa9876bc9e2cd065114fca7055452dc991e618eadb885687e9b82539",
    ),
    (
        "json-rpc-quic/src/client_trust.rs",
        "166ba5995169b0d73ae335d8cf036fb7775f83e49938010096b607f260a11771",
    ),
    (
        "json-rpc-quic/src/identity.rs",
        "6b7983f3fd055c02b7a9fbb83a9262e7e24803e306b21d123f9ed3070911b400",
    ),
    (
        "json-rpc-quic/src/client/transports/quic.rs",
        "5dced8ffb60544fef15eab212832cbef747ca7a92e20659da916f0d8ed88cf62",
    ),
    (
        "json-rpc-quic/src/server/transports/quic.rs",
        "4f13784fd9213cca0711e56392f99f4f0e459ab46addc6fc4a91b8c2aa717e77",
    ),
    (
        "json-rpc-ffi/src/bind.rs",
        "aaf7ce41c6c3333bdd2f972d6ee9d5359b9a9a961a723da137ac35c4f59d99a2",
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
