#!/usr/bin/env bash
# Build the accepted path patch vendor/tstrans-srt-sys. No second libsrt.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ "$#" -eq 0 ]]; then
  exec cargo check --locked -p json-rpc-datagram --features srt
fi

exec "$@"
