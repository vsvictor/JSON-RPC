#!/usr/bin/env bash
# Steady launch of the full process. One process reads MQTT and AMQP.
#
# JSON_RPC_MQTT_URL, JSON_RPC_AMQP_URL and JSON_RPC_BIND must already be set.
# A missing value, an empty value, and a whitespace-only value do not become
# an address and do not start the process. The values are not printed.
# The script does not choose a bind address.
#
# Two full processes must not be given the same AMQP URL. They would both
# consume json-rpc.requests. The MQTT topic stays json-rpc/requests.
#
# JSON_RPC_BIN selects the binary. Unset uses this tree's debug binary.
# JSON_RPC_SRT_PASSPHRASE must be set: the full process opens srt.
# A kernel that answers `SCTP is not available` is started once more
# without `sctp` and `ws-sctp`. UDP-Lite and DCCP stay out.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

require_set() {
  local name="$1"
  local value
  if ! value="$(printenv "$name")"; then
    printf '%s is not set\n' "$name" >&2
    exit 1
  fi
  value="${value#"${value%%[![:space:]]*}"}"
  value="${value%"${value##*[![:space:]]}"}"
  if [[ -z "$value" ]]; then
    printf '%s is not set\n' "$name" >&2
    exit 1
  fi
}

require_set JSON_RPC_MQTT_URL
require_set JSON_RPC_AMQP_URL
require_set JSON_RPC_SRT_PASSPHRASE
require_set JSON_RPC_BIND

BIN="${JSON_RPC_BIN:-${ROOT}/target/debug/json-rpc-cli}"
if [[ ! -x "$BIN" ]]; then
  printf 'json-rpc-cli is not executable\n' >&2
  exit 1
fi

# UDP-Lite and DCCP stay out.
full=(
  http1 http3
  ws-tcp ws-http1 ws-tls ws-quic ws-http3
  srt ws-srt
  sctp ws-sctp
  rtp rudp
  ws-udp ws-rtp ws-rudp
  coap ws-coap
)
without_sctp=()
for name in "${full[@]}"; do
  if [[ "$name" != "sctp" && "$name" != "ws-sctp" ]]; then
    without_sctp+=("$name")
  fi
done

err="$(mktemp)"
set +e
"$BIN" server "${full[@]}" 2>"$err"
status=$?
set -e
if [[ "$status" -ne 0 ]] && grep -q -x 'SCTP is not available' "$err"; then
  rm -f "$err"
  exec "$BIN" server "${without_sctp[@]}"
fi
if grep -q '://' "$err"; then
  printf 'full server did not stay up\n' >&2
else
  cat "$err" >&2
fi
rm -f "$err"
exit "$status"
