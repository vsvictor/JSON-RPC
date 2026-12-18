# Аналіз цілісності дерева

Дата: 2026-12-13. Гілка `main`. HEAD — `1f77f6e413c958eb247bc8f9bf9cbedd84441f61`, прийняття кроку 5 плану `.ai/plane_hold.md`. Продуктові файли відносно цього HEAD не змінені. Брудні лише файли в `.ai/`. Черга порожня: у `.ai/task.md` немає рядка, що починається з «Відкрито».

Цей файл нічого не відкриває і продукт не змінює. Кожне твердження нижче має файл, рядок або вивід команди цього проходу. Те, що цей прохід не виконував, назване в кінці і висновком не є.

`.ai/full_analize.md` датований 2026-12-05 і комітом `46cca38`. Він не є станом цього дерева. Там ще названі Quinn і вимкнені типові фічі. Поточний рушій і поточні фічі записані нижче з маніфестів.

## Що прогнано

`python3 tools/check-architecture.py` завершився кодом 0: `Architecture boundaries verified for 20 workspace crates.`

Усі наявні замки завершились кодом 0:

| Скрипт | Вивід |
|---|---|
| `tools/lock-02-publish.py` | workspace `0.1.0`, `publish false`, 20 членів `publish.workspace true`, fuzz `publish false`, `tstrans-srt-sys` `0.8.0`, ліцензія `MIT OR Apache-2.0` |
| `tools/lock-03-rfcs.py` | `RFCS.md` SHA-256 `69a8ca2b97c9dd3e460630cb5f06a386f8cf0789d64378bb9974df7aa6944740` |
| `tools/lock-04-journals.py` | 12 журналів |
| `tools/lock-05-quic-frame.py` | 2 файли |
| `tools/lock-06-quic-tls.py` | 7 файлів |
| `tools/lock-07-quic-version.py` | 1 файл |
| `tools/lock-08-quic-grease.py` | 1 файл |
| `tools/lock-09-quic-path.py` | 1 файл |
| `tools/lock-10-cubic.py` | 1 файл |
| `tools/lock-11-goldens.py` | 11 файлів |
| `tools/lock-12-dialect.py` | 5 файлів |
| `tools/lock-13-idempotency.py` | 4 файли |
| `tools/lock-14-association.py` | 6 файлів |
| `tools/lock-15-events.py` | 9 файлів |
| `tools/lock-16-broker.py` | 18 файлів |
| `tools/lock-17-coap.py` | 2 файли |
| `tools/lock-18-block.py` | 2 файли |
| `tools/lock-19-observe.py` | 2 файли |
| `tools/lock-20-ws-coap.py` | 2 файли |
| `tools/lock-22-sctp.py` | 2 файли |
| `tools/lock-23-cli-log.py` | 1 файл |

Файла `tools/lock-21.py` у дереві немає. Це пропуск номера скрипта, не червоний замок.

Пошук `unimplemented!`, `todo!`, `FIXME` і `XXX` у `json-rpc*/src/**/*.rs` дав нуль збігів. Вендор у цей пошук не входив.

`cargo test --workspace` цим проходом не запускався.

## Граф і публікація

`Cargo.toml` називає 20 членів: `json-rpc-plugin`, `json-rpc`, `json-rpc-backend`, `json-rpc-callback`, `json-rpc-cli`, `json-rpc-client`, `json-rpc-config`, `json-rpc-core`, `json-rpc-datagram`, `json-rpc-ext`, `json-rpc-ffi`, `json-rpc-gateway`, `json-rpc-iot`, `json-rpc-macros`, `json-rpc-quic`, `json-rpc-runtime`, `json-rpc-server`, `json-rpc-tcp`, `json-rpc-transport`, `json-rpc-websockets`.

`exclude` — `vendor/s2n-quic`, `vendor/tstrans-srt-sys`, `vendor/webrtc-util`. Патч crates.io є для `tstrans-srt-sys` і `webrtc-util`. Workspace: `version = "0.1.0"`, `edition = "2024"`, `license = "MIT OR Apache-2.0"`, `publish = false`.

`tools/check-architecture.py` тримає ті самі 20 імен. Прямого ребра на `s2n-quic`, `quiche` або `quinn` у цьому списку немає. `json-rpc-quic/Cargo.toml` залежить від `s2n-quic` шляхом `../vendor/s2n-quic/quic/s2n-quic`, `default-features = false`, фічі `provider-address-token-default`, `provider-tls-rustls`, `unstable-provider-datagram`, `unstable_resumption`. Версія в `vendor/s2n-quic/quic/s2n-quic/Cargo.toml` — `1.92.0`.

Пошук `quinn` і `quiche` у маніфестах і `.rs` поза `vendor/` і `target/` дав два збіги, обидва забороняють ці імена: `json-rpc-quic/src/profile.rs` відхиляє рядок, що починається з `quinn `, і вимагає відсутність `quiche`; `json-rpc-quic/src/h3_engine.rs` каже, що `h3-quinn` не використовується.

Фасад, CLI, FFI і runtime мають `default = ["full"]`, а `full = ["mqtt", "amqp", "srt"]`. Це `json-rpc/Cargo.toml`, `json-rpc-cli/Cargo.toml`, `json-rpc-ffi/Cargo.toml`, `json-rpc-runtime/Cargo.toml`. Пошук `mqtt5` у `**/Cargo.toml` дав нуль збігів.

Перший рядок `docs/crates-publication.md`: `This text has not been submitted to crates.io.` Перший рядок `docs/iana-application.md`: `This text has not been submitted to IANA.`

## Журнали

`tools/lock-04-journals.py` тримає рівно ці дванадцять файлів і їхні дайджести. У списку є `tools/plan-after-9-windows.txt` з SHA-256 `8b47fa5893c01ace815d74573984620c6974ba064223aa27ddb1d6de10bbf9a9`. Файл має 810 байт і 18 рядків. Останній рядок: `Job check зеленим не є.`

`tools/plane-remain-windows.txt` у цей замок не входить. Цей прохід його дайджест не перечитував.

## Каталог `RFCS.md`

Файл має 497 рядків і 112024 байти. Підрахунок рядків тексту: `відповідає` — 56, `не профіль` — 43, `частково` — 1, згадки `немає RFC` разом із `немає чинного RFC` — 3. Дайджест збігається з lock-03.

Табличних рядків, що починаються з `|` і не є роздільником, — 118. Нижче кожен з них: номер рядка, перша клітинка, мітки, які в рядку реально є. Порожня мітка означає, що цих слів у рядку немає; хвіст такого рядка наведено окремо.

| Рядок | Перша клітинка | Мітки в рядку |
|---|---|---|
| 28 | Носій | заголовок таблиці |
| 30 | `quic`, `ws-quic`, `http3`, `ws-http3` | відповідає |
| 31 | `quic`, `ws-quic`, `http3`, `ws-http3` | відповідає |
| 32 | `rtp`, `ws-rtp` | відповідає, не профіль |
| 33 | `rudp`, `ws-rudp` | власний заголовок; див. хвіст |
| 34 | `srt`, `ws-srt` | Окремого RFC немає |
| 35 | `mqtt`, `ws-mqtt` | Окремого RFC немає |
| 36 | `amqp`, `ws-amqp` | Окремого RFC немає |
| 37 | `ws-coap` | відповідає, не профіль |
| 38 | `udplite`, `ws-udplite` | межа ядра |
| 39 | `dccp`, `ws-dccp` | межа ядра |
| 40 | усі `ws-*`, крім трьох | одинадцять імен `WSU2`; див. хвіст |
| 41 | `coap`, `ws-coap` | відповідає, не профіль |
| 42 | `coap`, `ws-coap` | відповідає, не профіль |
| 43 | `coap`, `ws-coap` | відповідає |
| 44 | `sctp`, `ws-sctp` | відповідає, не профіль |
| 48 | RFC | заголовок |
| 50 | RFC 8259 | відповідає |
| 51 | RFC 2119 | не дріт |
| 61 | RFC | заголовок |
| 63 | RFC 9000 | відповідає |
| 64 | RFC 9001 | відповідає |
| 65 | RFC 9002 | відповідає |
| 66 | RFC 9221 | відповідає |
| 67 | RFC 9287 | відповідає |
| 68 | RFC 9312 | відповідає |
| 69 | RFC 9438 | відповідає |
| 70 | — | немає RFC |
| 71 | — | немає чинного RFC |
| 72 | RFC 9369 | не профіль стоку |
| 73 | RFC 9368 | не профіль стоку |
| 74 | RFC 10069 | не профіль стоку |
| 80 | RFC | заголовок |
| 82 | RFC 9369 | відповідає |
| 83 | RFC 9368 | явні байти версії 2; слова «відповідає» в рядку немає |
| 84 | RFC 10069 | відповідає |
| 88 | Що додає крейт | заголовок |
| 90 | ALPN `json-rpc` | приватне ім’я; у реєстрі IANA `json-rpc` немає |
| 91 | Датаграми RFC 9221 | відповідає |
| 92 | Закриття `0` і скасування `0x10c` | цей крейт кличе `0` і `0x10c` |
| 93 | Ранні дані | відповідає |
| 105 | RFC | заголовок |
| 107 | RFC 9293 | відповідає |
| 108 | RFC 7323, RFC 2018, RFC 2883 | ядро пише kind |
| 109 | RFC 5482 | профіль уміє назвати kind 28 |
| 110 | RFC 5925 | не профіль |
| 111 | RFC 7413 і супутні | профіль уміє назвати kind; пише ядро |
| 112 | RFC 2385 | відповідає |
| 124 | RFC | заголовок |
| 126 | RFC 9293 | як `tcp` |
| 127 | RFC 8446 | відповідає |
| 128 | RFC 5246 | шлях передає лише TLS 1.3 |
| 150 | RFC | заголовок |
| 152 | RFC 6455 | відповідає |
| 153 | RFC 9110, RFC 9112 | відповідає |
| 154 | RFC 9111 | не профіль |
| 155 | RFC 9113, RFC 8441 | не профіль |
| 156 | RFC 7692 | не профіль |
| 178 | RFC | заголовок |
| 180 | RFC 9000 і супутні | як рушій |
| 181 | RFC 9369, RFC 9368 | як рушій у `vendor/s2n-quic` |
| 182 | RFC 10069 | відповідає |
| 183 | RFC 6455 | не профіль |
| 195 | RFC | заголовок |
| 197 | RFC 9114 | відповідає |
| 198 | RFC 9204 | відповідає |
| 199 | RFC 9220 | відповідає |
| 200 | RFC 6455 | відповідає |
| 201 | RFC 9000, RFC 9001, RFC 9002 | як `quic` |
| 202 | RFC 9369, RFC 9368 | як `quic` |
| 203 | RFC 10069 | відповідає |
| 204 | RFC 9218, RFC 9297 | не профіль |
| 236 | RFC | заголовок |
| 238 | RFC 9260 | відповідає |
| 239 | RFC 6458 | відповідає, не профіль |
| 240 | RFC 3309 | відповідає |
| 241 | RFC 3758 і супутні | профіль уміє назвати; чанк пише ядро |
| 242 | RFC 7053 | не профіль |
| 243 | RFC 8087 | лишається в ядрі |
| 244 | RFC 9653 | лише якщо номер опції є в заголовку платформи |
| 248 | RFC | заголовок |
| 250 | RFC 6083 | один запис у одне повідомлення DTLS |
| 251 | RFC 8261 | непрозорі байти; чанки крейт не розбирає |
| 252 | RFC 3436 | не профіль |
| 253 | RFC 9147, RFC 6347 | межа крейта `dtls`, не `serve_sctp` |
| 317 | RFC | заголовок |
| 319 | RFC 9110 | відповідає |
| 320 | RFC 9112 | відповідає |
| 321 | RFC 9111 | не профіль |
| 322 | RFC 8615 | відповідає, не профіль |
| 334 | RFC | заголовок |
| 336 | RFC 9114 | відповідає |
| 337 | RFC 9204 | відповідає |
| 338 | RFC 9110 | відповідає |
| 339 | RFC 9000, RFC 9001, RFC 9002 | як `quic` |
| 340 | RFC 9369, RFC 9368 | як `quic` |
| 341 | RFC 10069 | відповідає |
| 342 | RFC 9218, RFC 9297 | не профіль |
| 356 | RFC | заголовок |
| 358 | RFC 7252 | відповідає, не профіль |
| 359 | RFC 7959 | відповідає, не профіль |
| 360 | RFC 7641 | відповідає |
| 361 | RFC 9175 | відповідає |
| 362 | RFC 8613 | відповідає, не профіль |
| 363 | RFC 8323 | не профіль |
| 364 | RFC 768 | відповідає |
| 410 | RFC | заголовок |
| 412 | RFC 3550 | відповідає, не профіль |
| 413 | RFC 3551 | відповідає, не профіль |
| 414 | RFC 8866 | відповідає, не профіль |
| 415 | RFC 3711, RFC 8285 | не профіль |
| 416 | RFC 5761 | відповідає, не профіль |
| 452 | Платформа | заголовок |
| 454 | Linux, Android | межа ядра |
| 455 | macOS, Windows | імені немає |
| 477 | Платформа | заголовок |
| 479 | Linux, Android | межа ядра |
| 480 | macOS, Windows | імені немає |

Рядок 33 закінчується так: заголовок `RUDP` власний; RFC 908 і RFC 1151 описують інший протокол. Рядок 40 закінчується списком одинадцяти імен: `ws-tcp`, `ws-quic`, `ws-sctp`, `ws-srt`, `ws-mqtt`, `ws-amqp`, `ws-udp`, `ws-rtp`, `ws-rudp`, `ws-udplite`, `ws-dccp`. У клітинці `ws-coap` є речення `WSU2 відхиляється`.

Рядки 35 і 36 починаються в колонці відповідності з `Окремого RFC немає`. Далі в них є `OASIS MQTT 3.1.1` і `AMQP 0-9-1`. Окремі рядки 275 і 289 повторюють MQTT 3.1.1. Рядки 295 і 309 повторюють AMQP 0-9-1.

Код `RUDP`: `json-rpc-datagram/src/codec.rs` має `RUDP_VERSION` 1 і `RUDP_HEADER` 24. Код SCTP: `json-rpc-tcp/src/sctp_profile.rs` має `const SCTP_ECN_SUPPORTED: i32 = 130`.

Цей прохід не звіряв кожну клітинку «відповідає» з текстом RFC і з тілом функції. Мітка в таблиці є твердженням каталогу. Збіг мітки з байтами протоколу цим проходом не доводиться і не спростовується, крім меж, які вже тримають замки і які цей прохід перечитав у коді допуску.

## Допуск з’єднання

`ServerLimits.max_connections` типово 4096, `json-rpc-transport/src/server_transport.rs`. `RpcServer::new_with_limits` панікує, коли значення нуль, і кладе `Semaphore::new(limits.max_connections)` у `state.connections`, `json-rpc-server/src/lib.rs` рядки 292–310. `try_admit` бере дозвіл цього семафора, рядок 1330.

`AdmittedSession::open` кличе `try_admit` і лише потім `session_opened`, `json-rpc-transport/src/admission.rs` рядки 202–211. `drive_connection` іде через `AdmittedSession::open`, `json-rpc-tcp/src/duplex.rs` рядок 631. Через `drive_framed` або `serve_framed` допуск беруть TCP, `ws-tcp` і виклики `drive_framed`, зокрема `ws-quic` і `srt` у `json-rpc-websockets`. QUIC-слухач кличе `AdmittedSession::open` у `json-rpc-quic/src/server/transports/quic.rs` рядок 353. HTTP/1 і HTTP/3 кличуть `try_admit` самі. CoAP UDP, CoAP TCP і CoAP WS кличуть `try_admit`. MQTT і AMQP беруть дозвіл у `json-rpc-iot/src/broker_server.rs` рядок 198 на `Kind::Open`.

`ListenPlan.shutdown_deadline` копіюється в кожен слухач через `set_shutdown_deadline`. `ListenHandle::close` чекає слухачів послідовно: TCP, UDP, TLS, QUIC, потім додаткові. Коментар на рядку 152 каже, що кожен слухач чекає не довше за цей дедлайн. Код це робить. Спільного паралельного очікування в `close` немає, і коментар його не обіцяє.

## Недоопрацювання, яке видно в коді

Одне. У `json-rpc-datagram/src/pump.rs` рядки 1151–1173 дозвіл семафора береться лише коли `profile.wire == Wire::Dccp`. Для решти варіантів `Wire` — `Udp`, `Rtp`, `Rudp`, `codec.rs` рядки 62–70 — функція кличе `session_opened` без `try_admit`. Семафор `connections` ці сесії не тримає. DCCP у тій самій функції тримає.

Інших `unimplemented!`, порожніх тіл із `todo!` або `FIXME` у `json-rpc*/src` цей пошук не знайшов.

## Що цей прохід не робив

Не запускався `cargo test --workspace` і жоден окремий тест. Зеленість замків не є зеленим прогоном тестів.

Не читався текст RFC поруч із кожною клітинкою «відповідає». Не перечитувався дайджест `tools/plane-remain-windows.txt`. Не читався вендорний `s2n-quic` цілком: у пошук `unimplemented!` він не входив.

Старі файли `.ai/full_analize.md` і `.ai/analize.md` у цей висновок не підставлялись.
