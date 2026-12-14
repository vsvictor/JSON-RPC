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
        "f0b8697a555d21ac306ca03b96b50e8cf2ebf73a5d0da987823dd6312cb27c08",
    ),
    (
        "json-rpc-ffi/src/listen.rs",
        "d2f0b02e2b4f171441fe7c4d3bae681b4111441b4f05d80f58461ebc59facb31",
    ),
    (
        "json-rpc-cli/src/main.rs",
        "20d1140f4222aad194b96b956061288b1b6037e4ee2c877fb6f7c141eb18da16",
    ),
    (
        "json-rpc-backend/src/builder.rs",
        "54ab95634e00e20c978c56dc31ee46aa4d0a2ac86690e900f63c06a8519ae0dc",
    ),
    (
        "json-rpc-config/src/lib.rs",
        "04e327734b5506c32c86d7d6004bc41cef8c7f6e603024a4584a98948d3a6dfb",
    ),
    (
        "json-rpc-iot/src/lib.rs",
        "86c85bd5e77690fdf002626995d6959ae29861586b78341de6cf317253cca8aa",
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
