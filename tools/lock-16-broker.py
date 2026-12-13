#!/usr/bin/env python3
"""Read eighteen accepted broker files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc/Cargo.toml",
        "ce7c490e0d5764e2206d8bfb5a2708eee6a6fa54d9682aeac6d2d065bdb9ef2c",
    ),
    (
        "json-rpc-runtime/Cargo.toml",
        "9528dbf3fff1145c0854da328ba746a09592abadbe70d7af8825233bc818df8c",
    ),
    (
        "json-rpc-cli/Cargo.toml",
        "5efd92150f1e71f22b4b65f8fef09b4a7be4bd3ce1bc625b27bf6cd08749b042",
    ),
    (
        "json-rpc-ffi/Cargo.toml",
        "e8540bd12f6ed8497d95dd35db85875d6dd1a17e99cc0b31bc82243e48b3afb3",
    ),
    (
        "json-rpc-iot/Cargo.toml",
        "a11ed5496f97b75f1009798e5a357ffcf2a0ed24f20c527dd5d81cc1b2c3c220",
    ),
    (
        "json-rpc-runtime/src/listen.rs",
        "e757d15c72589837a49699dc0ad1e02f65c7086812a8d3d908af48216ee99122",
    ),
    (
        "json-rpc-ffi/src/listen.rs",
        "d683c797eca9bdeba9d276160861f30d4b10516a7e0dc4a25c7785e9b9c727b4",
    ),
    (
        "json-rpc-cli/src/main.rs",
        "9386108a9c631afdb21aafffd38b3d50c17b0fbbe257bc0690e2bc410488fcbf",
    ),
    (
        "json-rpc-backend/src/builder.rs",
        "f3e35fbdeaa5414a4607787794689ed864683bdba5e72f7e66e674c343f9a53b",
    ),
    (
        "json-rpc-config/src/lib.rs",
        "28d5b04961a0628d4823ef0edf3e669dcac98983f342e0000748c7cb1c726e46",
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
        "3e7e6578c340084a96105698a07b869b6266d372aafe4a8911a050e5d1dc11d0",
    ),
    (
        "json-rpc/tests/broker_image_pins.rs",
        "4f8b3fb5e96eb1cff29a0b8834d0853c9fc8ecf77bdc96b2134543de49e96acc",
    ),
    (
        "json-rpc/tests/dialects_on_brokers.rs",
        "ee10b446fa132ecc5db6b059113150a91c6aa00c3fa26fd3c20a4d495ac096a3",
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
