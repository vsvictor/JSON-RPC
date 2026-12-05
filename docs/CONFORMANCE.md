# Відповідність

Це матриця власного профілю діалектів. Нове з'єднання і клієнт jsonrpsee лишаються на `"2.0"`. Типовий сервер пропонує `"4.0"` через `rpc.negotiate`.

## Діалекти

| Діалект | Статус |
|---|---|
| `"3.0"` | власний профіль |
| `"4.0"` | власний профіль |

`enable_dialect_3` лишається вимкненим. `dialect_4` у типовому сервері увімкнений. `stay_dialect_2` вимикає його для нових сесій. Типове `DialectPreference` — `StayV2`. Поле `jsonrpc` сесії змінюється після успішного `rpc.negotiate`.

## Викат

Порядок увімкнення:

1. Діалект 3.0 на QUIC у тестовому контурі.
2. Negotiate 4.0 на тому самому QUIC.
3. Інші родини `OrderedDuplex` етапу 6. Їхні імена стоять у `docs/TRANSPORTS.md`.
4. Датаграми, тобто носії `UnorderedDuplex`, останніми.

Вимкнення прапора діє на нові сесії. Активна сесія доживає до `session_closed`. Гаряче перемикання діалекту посеред сесії не робиться. Сесія читає знімок дозволених діалектів у `session_opened` і тримає його до `session_closed`.

## Потік на HTTP

`http1` і `http3` лишаються `OrderedDuplex`. Сесійний потік `"3.0"` і `"4.0"` на них — рядки JSON в одному тілі. Це покривають `dialects_on_http` і `http1_session_carries_a_3_0_stream`.

`"2.0"` не має поля `options`. Кадр із `options` — `-32600`. Унарний `"2.0"` до методу, зареєстрованого лише як потік, дає один `-32005` з `data.reason = "stream_unsupported"`. Наступний унарний запит на тому самому HTTP/1 проходить. Це покриває `http1_v2_stream_method_is_32005_and_the_next_request_succeeds`.

Безсесійний `handle_message` не несе потік. Розібраний `"3.0"` з `options.stream` дає один `-32005`, і наступний унарний виклик того самого сервера проходить. Це покриває `stateless_stream_is_32005_and_the_next_unary_succeeds`. Цей шлях не є `serve_http1`.

## Де лежать перевірки

- `json-rpc-core/tests/wire_profiles.rs` тримає вектори `"2.0"`, `"3.0"` і `"4.0"`, включно з дробовим `id` `1.5`.
- `json-rpc-server/tests/interop_external.rs` тримає клієнт jsonrpsee на `"2.0"`. Сервер із `enable_dialect_3()` на такий запит відповідає `"jsonrpc":"2.0"`.
- `json-rpc/tests/transport_contract.rs` покриває QUIC-потік: `seq`, дірку `stream_gap` і скасування кодом `0x10c`.
- `docs/TRANSPORTS.md` дає `MessageFlow` кожному з 30 імен каталогу.
- `docs/RETRY-SEMANTICS.md` розділяє protocol ack і transport ack.
