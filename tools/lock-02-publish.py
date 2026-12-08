#!/usr/bin/env python3
"""Read publish and license lines. Exit 0 only when they match this tree."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def die(message):
    print(message, file=sys.stderr)
    raise SystemExit(1)


def text(relative):
    path = ROOT / relative
    try:
        return path.read_text(encoding="utf-8")
    except OSError as error:
        die(f"{relative}: {error}")


def table(lines, header, where):
    inside = False
    body = []
    for raw in lines:
        stripped = raw.strip()
        if stripped.startswith("[") and stripped.endswith("]"):
            if inside:
                return body
            inside = stripped == header
            continue
        if inside:
            body.append(stripped)
    if not inside:
        die(f"{where}: missing {header}")
    return body


def require(body, expected, where):
    if expected not in body:
        die(f"{where}: missing line {expected}")


def members(lines):
    collecting = False
    found = []
    for raw in lines:
        stripped = raw.strip()
        if not collecting:
            if stripped.startswith("members") and "=" in stripped and "[" in stripped:
                collecting = True
            continue
        if stripped.startswith("]"):
            return found
        token = stripped.rstrip(",").strip().strip('"').strip("'")
        if token:
            found.append(token)
    die("Cargo.toml: workspace members list is missing or not closed")


def first_sentence(relative, expected):
    rows = text(relative).splitlines()
    if not rows:
        die(f"{relative}: empty")
    sentence = rows[0].strip()
    if sentence != expected:
        die(f"{relative}: first sentence is {sentence}")


def main():
    workspace = text("Cargo.toml").splitlines()
    package = table(workspace, "[workspace.package]", "Cargo.toml")
    require(package, 'version = "0.1.0"', "Cargo.toml [workspace.package]")
    require(package, "publish = false", "Cargo.toml [workspace.package]")

    names = members(workspace)
    if len(names) != 20:
        die(f"Cargo.toml: {len(names)} workspace members, expected 20")
    for name in names:
        relative = f"{name}/Cargo.toml"
        manifest = [line.strip() for line in text(relative).splitlines()]
        require(manifest, "publish.workspace = true", relative)

    fuzz = "json-rpc-server/fuzz/Cargo.toml"
    fuzz_lines = [line.strip() for line in text(fuzz).splitlines()]
    require(fuzz_lines, "publish = false", fuzz)

    vendor = "vendor/tstrans-srt-sys/Cargo.toml"
    vendor_package = table(text(vendor).splitlines(), "[package]", vendor)
    require(vendor_package, 'name = "tstrans-srt-sys"', f"{vendor} [package]")
    require(vendor_package, 'version = "0.8.0"', f"{vendor} [package]")
    require(
        vendor_package,
        'license = "MIT OR Apache-2.0"',
        f"{vendor} [package]",
    )

    first_sentence(
        "NOTICE",
        "vendor/tstrans-srt-sys/vendor/srt is covered by the Mozilla Public License Version 2.0.",
    )
    notice = [line.strip() for line in text("NOTICE").splitlines()]
    require(
        notice,
        'The license field of vendor/tstrans-srt-sys/Cargo.toml stays "MIT OR Apache-2.0".',
        "NOTICE",
    )
    first_sentence(
        "docs/crates-publication.md",
        "This text has not been submitted to crates.io.",
    )
    print(
        "lock-02-publish: workspace version 0.1.0, publish false, "
        "20 members publish.workspace true, fuzz publish false, "
        "tstrans-srt-sys version 0.8.0, license MIT OR Apache-2.0, "
        "NOTICE and docs/crates-publication.md sentences held."
    )


if __name__ == "__main__":
    main()
