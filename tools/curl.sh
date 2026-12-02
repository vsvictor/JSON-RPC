#!/usr/bin/env bash
# POST one echo call to HTTP/1. An optional host:port replaces the http1 address line.
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

if [[ "$#" -gt 1 ]]; then
  printf 'one host:port\n' >&2
  exit 1
fi

if [[ "$#" -eq 1 ]]; then
  hostport="$1"
else
  hostport="$(json_rpc_address http1)"
fi

body='{"jsonrpc":"2.0","method":"echo","params":["ok"],"id":1}'
tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
code="$(
  curl -sS -o "$tmp" -w '%{http_code}' \
    -H 'Content-Type: application/json' \
    --data "$body" \
    "http://${hostport}/"
)"
cat "$tmp"
printf '\n' 
if [[ "$code" != "200" ]] || ! grep -F -q '["ok"]' "$tmp"; then
  printf 'http1 echo failed: HTTP %s\n' "$code" >&2
  exit 1
fi
