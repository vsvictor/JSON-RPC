# Носії

`MessageFlow` для кожного імені каталогу. Сирий QUIC — `OrderedDuplex`. Варіант `Unary` лишається значенням трейта `RpcClientTransport::message_flow` за замовчуванням. Жоден із цих 30 носіїв на `Unary` не сідає.

| Ім'я | MessageFlow |
|---|---|
| `quic` | `OrderedDuplex` |
| `tcp` | `OrderedDuplex` |
| `tls` | `OrderedDuplex` |
| `ws-tcp` | `OrderedDuplex` |
| `ws-http1` | `OrderedDuplex` |
| `ws-tls` | `OrderedDuplex` |
| `ws-quic` | `OrderedDuplex` |
| `ws-http3` | `OrderedDuplex` |
| `srt` | `OrderedDuplex` |
| `ws-srt` | `OrderedDuplex` |
| `sctp` | `OrderedDuplex` |
| `ws-sctp` | `OrderedDuplex` |
| `mqtt` | `OrderedDuplex` |
| `amqp` | `OrderedDuplex` |
| `ws-mqtt` | `OrderedDuplex` |
| `ws-amqp` | `OrderedDuplex` |
| `http1` | `OrderedDuplex` |
| `http3` | `OrderedDuplex` |
| `coap` | `OrderedDuplex` |
| `ws-coap` | `OrderedDuplex` |
| `udp` | `UnorderedDuplex` |
| `rtp` | `UnorderedDuplex` |
| `rudp` | `UnorderedDuplex` |
| `udplite` | `UnorderedDuplex` |
| `dccp` | `UnorderedDuplex` |
| `ws-udp` | `UnorderedDuplex` |
| `ws-rtp` | `UnorderedDuplex` |
| `ws-rudp` | `UnorderedDuplex` |
| `ws-udplite` | `UnorderedDuplex` |
| `ws-dccp` | `UnorderedDuplex` |

`udplite`, `ws-udplite`, `dccp` і `ws-dccp` доступні лише на Linux і Android.

`http1` і `http3` несуть потік `"3.0"` і `"4.0"` рядками JSON в одному тілі. Датаграмні імена лишаються `UnorderedDuplex`: порядок кадрів там збирає `seq`, а не носій.
