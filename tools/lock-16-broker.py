#!/usr/bin/env python3
"""Read eighteen accepted broker files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc/Cargo.toml",
        "a33dc847fc3fc2fe28fa7d7e3a656f578d6e85db78fc2e205f61da4001fa95dd",
    ),
    (
        "json-rpc-runtime/Cargo.toml",
        "9528dbf3fff1145c0854da328ba746a09592abadbe70d7af8825233bc818df8c",
    ),
    (
        "json-rpc-cli/Cargo.toml",
        "e7eb57b9823cb17ff188de7f322f6ba3df0f9685f0358dc5beab49f1c0ab7004",
    ),
    (
        "json-rpc-ffi/Cargo.toml",
        "13d8b2ce5642893add8d677dc429e7b58d9966d98be28449ccc5d18aa8d365ac",
    ),
    (
        "json-rpc-iot/Cargo.toml",
        "a11ed5496f97b75f1009798e5a357ffcf2a0ed24f20c527dd5d81cc1b2c3c220",
    ),
    (
        "json-rpc-runtime/src/listen.rs",
        "32ff3dab4ab764f3f7bc76b57064f2b3088c2bc86dbdfd9ad27928be68f0db9c",
    ),
    (
        "json-rpc-ffi/src/listen.rs",
        "a53a05bc518f5aafc832d3d58475610c63054d9f02a7d566ab7067c1a4fa98d6",
    ),
    (
        "json-rpc-cli/src/main.rs",
        "16baf5282cdf6fa815ad360d809b1dd123256edfca73110405a783fdb042e8e6",
    ),
    (
        "json-rpc-backend/src/builder.rs",
        "2ff07be5e21eea5ee1a4ee8a8c1b6218a050af3fd235ab8a3345211c31e2453e",
    ),
    (
        "json-rpc-config/src/lib.rs",
        "2b9a090143120a2820c4e0792347840a42c89286c933f21e54a76e607eadbd30",
    ),
    (
        "json-rpc-iot/src/lib.rs",
        "6d33dd615ee40517007878e995831634b5da25efb1f618083d36e617e8c0d7c0",
    ),
    (
        "json-rpc-iot/tests/brokers/compose.yaml",
        "e6a6787b05f0c6048855a60576d1d912ec26d95f08f7df8c6ad8d00a4933eb43",
    ),
    (
        "json-rpc-iot/tests/brokers/mosquitto.conf",
        "c512f8dbe3ea4935057e1e839ace68624b58aae3d88cfc0f87bd1a0851cadce4",
    ),
    (
        "json-rpc-iot/tests/brokers.rs",
        "c661709f2e77cdb6ff1b7edb5e1c33945e94c40aa2713646ae1c95c048f66183",
    ),
    (
        "json-rpc/tests/broker_image_pins.rs",
        "4f8b3fb5e96eb1cff29a0b8834d0853c9fc8ecf77bdc96b2134543de49e96acc",
    ),
    (
        "json-rpc/tests/dialects_on_brokers.rs",
        "32158081d9d066bbe8a7865c03a4638580a3b19441162b4c835e43a86c5d6063",
    ),
    (
        ".github/workflows/brokers.yml",
        "97b3acd9e992eb51235fb33489cbea705ffe13690caeca03f6ff27aef5886be4",
    ),
    (
        ".github/workflows/ci.yml",
        "f6001a404a3cd79404097d17050a5ad84b22d969db9f8d65ad8e9b3ae5808ba6",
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
    print("lock-16-broker: 18 files SHA-256 held")


if __name__ == "__main__":
    main()
