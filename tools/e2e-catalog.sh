#!/usr/bin/env bash
# Walk the thirty catalog names on this machine.
# A name the kernel and the default features can open does one echo.
# A name that refuses before a socket is recorded and is not dialed again.
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

if [[ -z "${JSON_RPC_BIND+x}" ]]; then
  export JSON_RPC_BIND=127.0.0.1
fi
export JSON_RPC_SERVER_NAME=localhost

ALL=(
  http1 quic tcp tls
  ws-tcp ws-http1 ws-tls ws-quic ws-http3
  srt ws-srt sctp ws-sctp
  mqtt amqp ws-mqtt ws-amqp
  udp rtp rudp udplite dccp
  ws-udp ws-rtp ws-rudp ws-udplite ws-dccp
  http3 coap ws-coap
)

# These eight refuse inside the default binary before it opens a socket.
REFUSE=(srt ws-srt sctp ws-sctp mqtt amqp ws-mqtt ws-amqp)

LIVE=(
  http1 quic tcp tls
  ws-tcp ws-http1 ws-tls ws-quic ws-http3
  udp rtp rudp udplite dccp
  ws-udp ws-rtp ws-rudp ws-udplite ws-dccp
  http3 coap ws-coap
)

if [[ "${#ALL[@]}" -ne 30 ]]; then
  printf 'catalog is %s names\n' "${#ALL[@]}" >&2
  exit 1
fi

json_rpc_build

LOG="${ROOT}/target/e2e-catalog.log"
mkdir -p "${ROOT}/target"
: > "$LOG"

record() {
  printf '%s\n' "$*" | tee -a "$LOG"
}

cert_dir="$(mktemp -d "${TMPDIR:-/tmp}/json-rpc-catalog.XXXXXX")"
cleanup() {
  if [[ -n "${server_pid:-}" ]]; then
    kill -INT "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
    server_pid=""
  fi
  rm -rf "$cert_dir"
}
trap cleanup EXIT

openssl req -x509 -newkey rsa:2048 \
  -keyout "$cert_dir/key.pem" -out "$cert_dir/cert.pem" \
  -days 1 -nodes \
  -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost" \
  -addext "basicConstraints=critical,CA:FALSE" >/dev/null 2>&1
export JSON_RPC_CERT="$cert_dir/cert.pem"
export JSON_RPC_KEY="$cert_dir/key.pem"

record "probe refusals before a socket"
for name in "${REFUSE[@]}"; do
  set +e
  probe="$("$BIN" client "$name" "127.0.0.1:9" echo '["ok"]' 2>&1 >/dev/null)"
  status=$?
  set -e
  one_line="$(printf '%s' "$probe" | tr '\n' ' ' | sed 's/[[:space:]]*$//')"
  record "refuse ${name} exit=${status} ${one_line}"
done

: > "$ADDR_FILE"
"$ROOT/tools/server.sh" "${LIVE[@]}" >"${ROOT}/target/e2e-catalog.server" 2>&1 &
server_pid=$!

have_address() {
  local name="$1" line first rest
  [[ -f "$ADDR_FILE" ]] || return 1
  while IFS= read -r line; do
    line="${line%$'\r'}"
    [[ -z "$line" ]] && continue
    first="${line%% *}"
    rest="${line#* }"
    if [[ "$first" == "$name" && "$rest" != "$line" && -n "$rest" ]]; then
      return 0
    fi
  done < "$ADDR_FILE"
  return 1
}

deadline=$((SECONDS + 60))
ready=0
while (( SECONDS < deadline )); do
  if ! kill -0 "$server_pid" 2>/dev/null; then
    record "server exited before the address file was complete"
    cat "${ROOT}/target/e2e-catalog.server" >&2 || true
    exit 1
  fi
  ready=1
  for name in "${LIVE[@]}"; do
    if ! have_address "$name"; then
      ready=0
      break
    fi
  done
  if [[ "$ready" -eq 1 ]]; then
    break
  fi
  sleep 0.2
done
if [[ "$ready" -ne 1 ]]; then
  record "timed out waiting for listener addresses"
  exit 1
fi

failed=0
for name in "${LIVE[@]}"; do
  address="$(json_rpc_address "$name")"
  set +e
  out="$("$BIN" client "$name" "$address" echo '["ok"]' 2>&1)"
  status=$?
  set -e
  one_line="$(printf '%s' "$out" | tr '\n' ' ' | sed 's/[[:space:]]*$//')"
  record "echo ${name} exit=${status} ${one_line}"
  if [[ "$status" -ne 0 || "$out" != '["ok"]' ]]; then
    failed=1
  fi
done

if [[ "$failed" -ne 0 ]]; then
  record "one or more live echoes failed"
  exit 1
fi

record "tcp and http1 printed [\"ok\"]"
record "done"
