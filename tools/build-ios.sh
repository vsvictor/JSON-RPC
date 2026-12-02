#!/usr/bin/env bash
# aarch64-apple-ios json-rpc-cli with features srt, mqtt, and amqp.
# IPHONEOS_DEPLOYMENT_TARGET is set before cargo. vtool then stamps LC_BUILD_VERSION.
# build.rs links the UIApplication entry into this same binary.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

export IPHONEOS_DEPLOYMENT_TARGET=17.0

cargo build --locked -p json-rpc-cli --target aarch64-apple-ios --features srt,mqtt,amqp

sdk="$(xcrun --sdk iphoneos --show-sdk-version)"
bin="${ROOT}/target/aarch64-apple-ios/debug/json-rpc-cli"
stamped="${bin}.vtool"
xcrun vtool -set-build-version ios 17.0 "$sdk" -replace -output "$stamped" "$bin"
mv "$stamped" "$bin"
