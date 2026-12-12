# Документація JSON-RPC

Це вхід документів. Специфікація діалектів `"3.0"` і `"4.0"`: [JSON-RPC 3.0](JSON-RPC-3.md), [JSON-RPC 4.0](JSON-RPC-4.md).

Імена носіїв зібрані в [TRANSPORTS.md](TRANSPORTS.md). Вердикти RFC зібрані в [RFCS.md](../RFCS.md). Вердикти RFC і стовпець MessageFlow ця сторінка не копіює.

## Імена

Тридцять імен, у порядку таблиці носіїв. Це весь каталог:

`quic`, `tcp`, `tls`, `ws-tcp`, `ws-http1`, `ws-tls`, `ws-quic`, `ws-http3`, `srt`, `ws-srt`, `sctp`, `ws-sctp`, `mqtt`, `amqp`, `ws-mqtt`, `ws-amqp`, `http1`, `http3`, `coap`, `ws-coap`, `udp`, `rtp`, `rudp`, `udplite`, `dccp`, `ws-udp`, `ws-rtp`, `ws-rudp`, `ws-udplite`, `ws-dccp`.

## Фічі, вимкнені типово

`mqtt`, `amqp` і `srt` типово вимкнені. Відмова приходить до сокета:

- `rumqttc is not linked; json-rpc-iot was built without feature mqtt`
- `lapin is not linked; json-rpc-iot was built without feature amqp`
- `libsrt is not linked; json-rpc-datagram was built without feature srt`

## Де відкривається сокет

`udplite`, `ws-udplite`, `dccp` і `ws-dccp` відкривають сокет лише на Linux і Android. Поза цими двома системами текст є `UDP-Lite is not available` або `DCCP is not available`, і сокет не відкривається.

`sctp` і `ws-sctp` поза Unix відмовляють текстом `SCTP is not available` до сокета. На Unix ядро пробується; відмова ядра має той самий текст.

## Конверт

Одинадцять імен несуть конверт `WSU2`, і це не RFC 6455: `ws-tcp`, `ws-quic`, `ws-sctp`, `ws-srt`, `ws-mqtt`, `ws-amqp`, `ws-udp`, `ws-rtp`, `ws-rudp`, `ws-udplite`, `ws-dccp`.

RFC 6455 є на `ws-http1`, `ws-tls` і `ws-http3` як JSON. Ці три імені конверта `WSU2` не несуть. `ws-coap` — бінарний кадр із субпротоколом `coap`.

## QUIC

JSON-RPC на QUIC лишається одним потоком. До першої проби документ на path 0, далі серед перевірених шляхів — шлях із найменшим останнім RTT. Типовий профіль оголошує multipath. Path 1 відкривається після узгодження, коли друга адреса є. Сума ємностей не обіцяється.

## Ліцензія

Фіча `srt` лінкує дерево `vendor/tstrans-srt-sys/vendor/srt`, і це дерево є MPL-2.0. Решта коду workspace лишається `MIT OR Apache-2.0`.

`publish = false`, бо корінь підставляє path-патчі `vendor/quinn-proto` і `vendor/tstrans-srt-sys`. Обидва каталоги лишаються в `exclude` workspace.
