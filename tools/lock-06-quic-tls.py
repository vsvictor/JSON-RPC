#!/usr/bin/env python3
"""Read seven accepted QUIC TLS files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-quic/src/profile.rs",
        "108fe90b4c23d045ebf83b0e0815043d11b118edd73c38e0dfa9dba3bfc9b434",
    ),
    (
        "json-rpc-quic/src/client_trust.rs",
        "e7b7e41671dfeb2d80e28ed4cf76ae24a85b45476b91f37f527bd7b316ebd2a7",
    ),
    (
        "json-rpc-quic/src/identity.rs",
        "ffaaef864e6cd5001734e1e34fdfda05d23763c15d03394cd6497e69456d558c",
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
