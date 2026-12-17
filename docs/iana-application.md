This text has not been submitted to IANA.

Contact: filled by the change controller at the time of submission.

Change controller: Victor Djurlyak.

The three templates below are the text for a later submission by that change controller. This file is the specification document they point at:

https://github.com/vsvictor/JSON-RPC/blob/main/docs/iana-application.md

## TLS Application-Layer Protocol Negotiation (ALPN) Protocol IDs

The template fields are Protocol, Identification Sequence, and Reference. The template does not ask for a Recommended column. If a form shows that column, the value is N.

RFC 7301 §3.1 forbids an empty identification sequence and a truncated one. Both sequences in this file are complete.

### `json-rpc`

Protocol: JSON-RPC over QUIC.

Identification Sequence: `0x6a 0x73 0x6f 0x6e 0x2d 0x72 0x70 0x63` (`json-rpc`).

Reference: https://github.com/vsvictor/JSON-RPC/blob/main/docs/iana-application.md

Recommended, if the form shows the column: N.

These octets are `QUIC_ALPN` in `json-rpc-quic/src/lib.rs`. One bidirectional stream carries the exchange. A unary `"2.0"` document ends at FIN. Several frames are JSON lines, each ending in `\n`, on that same stream. RFC 9221 datagrams remain a side channel and do not carry a JSON-RPC document.

### `json-rpc-ws`

Protocol: JSON-RPC WebSocket envelope over QUIC.

Identification Sequence: `0x6a 0x73 0x6f 0x6e 0x2d 0x72 0x70 0x63 0x2d 0x77 0x73` (`json-rpc-ws`).

Reference: https://github.com/vsvictor/JSON-RPC/blob/main/docs/iana-application.md

Recommended, if the form shows the column: N.

These octets are `WS_QUIC_ALPN`. The listener is `serve_ws_quic`. One bidirectional stream carries the `WSU2` envelope. That envelope is not an RFC 6455 frame and it is not an HTTP Upgrade.

## Well-Known URIs

URI suffix: `json-rpc`

Change controller: Victor Djurlyak

Specification document(s): https://github.com/vsvictor/JSON-RPC/blob/main/docs/iana-application.md

Status: provisional

Related information:

The suffix is the first segment after `/.well-known/`. It matches `segment-nz` from RFC 3986: the suffix contains no `/`. `ping` and `notify` are further path components. They are not separate suffixes.

RFC 8615 §3.1 gives status `permanent` to IETF standards and to open standards. This repository is not such a standard. The status of this suffix is `provisional`.

Where this document does not narrow the schemes, RFC 8615 takes `http` and `https`. The suffix path is `/.well-known/json-rpc/`. The `http1` listener (`serve_http1`) and the `http3` listener (`serve_http3`) already serve that suffix. This document does not add a separate HTTPS server.

`GET /.well-known/json-rpc/ping` returns 200 on the `http1` listener and on the `http3` listener. The body is the bytes `pong`. That response does not set `Content-Type: application/json`. The dispatcher is not called.

`GET /.well-known/json-rpc/notify` returns 200 on the `http1` listener and on the `http3` listener, with `Content-Type: application/json`, and holds one standing body through `bind_notify`. The dispatcher is not called. A second such GET on the same connection, while that body is open, returns 409 and does not replace the sender.

RFC 8615 §3 discourages a generic word. The expert instructions say that a common word, without broad community discussion, is one the expert is inclined to reject. The suffix stays `json-rpc` because the path in the code is already that. An expert refusal does not rename the path.
