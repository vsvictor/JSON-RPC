# повний прогон. 541f04855c63ab2abb36ec8502385af0337cb485

Це коло зібране з поточного `origin/main`. Бінарники цього `HEAD` вже стояли на клієнтах і на обох серверах, тож нова збірка не запускалась. `JSON_RPC_SCTP_BIND_REJECT` і `JSON_RPC_SCTP_CRATE_PATH` у середовищі клієнтів не було. `JSON_RPC_REQUEST_TIMEOUT_MS` — `12000`. `JSON_RPC_SERVER_NAME` і `JSON_RPC_HOST` — `localhost`. `JSON_RPC_CA` проти Ubuntu — `ca.pem` (566 байт), проти Windows — `ca-win.pem` (1123 байти). Довжина фрази SRT після зрізу префікса — 12. Сама фраза в звіт не входить. Порт 9 не набирався.

Типовий CLI `mqtt` і `ws-mqtt` говорив MQTT 5. Типовий CLI `amqp` і `ws-amqp` говорив AMQP 1.0. Клієнт на старий рівень не перемикався.

Оракул: два окремі процеси, payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло збігається з payload цього виклику. Перший виклик лишається. iPad і iPhone не тримали `--console` одночасно. Обрив Mercury, якби лишився після одного повтору, пішов би позначкою запуску, не відмовою транспорту. У цьому колі такої позначки немає.

Разом 572 клітинки: 572 `PASS`, 0 `FAIL`, 0 `BLOCKED`, 0 `поза клітинкою`.

Перед `echo` macOS відкрив TCP на надруковані рядки обох серверів. Процеси слухачів не перезапускались. Листочок процесу Windows — `win-cert.pem`.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | macOS | `HEAD 541f04855c63ab2abb36ec8502385af0337cb485`. Бінарник `target/debug/json-rpc-cli`, 132536416 байт. |
| Клієнт | Ubuntu Desktop `victor-ubuntu` | Ім’я `victor-ubuntu.local` не зібралось. Окрема оболонка відповіла `hostname` `victor-ubuntu`. Той самий `HEAD`. Бінарник 502503080 байт. |
| Клієнт | Huawei `DRA-LX9`, USB `9FT9K20613907508` | adb `device`, abi `armeabi-v7a`. Бінарник на пристрої 482962844 байти. Запуск `client` без імені транспорту надрукував `transport is missing`. |
| Клієнт | Tab A11 `SM-X135F`, serial `R8YYB04HB4F` | adb `device`, abi `arm64-v8a`. Той самий пристрій світиться двічі; у матриці один стовпець. Бінарник 526942976 байт. `transport is missing`. |
| Клієнт | SM-F761B, serial `R5CY725WQ8F` | adb `device`, abi `arm64-v8a`. Бінарник 526942976 байт. `transport is missing`. |
| Клієнт | REDMI 17, model `2606FRN72Y`, serial `GYDQMJIR5P6TN7KR` | adb `device`, abi `arm64-v8a`. Той самий пристрій світиться двічі; у матриці один стовпець. Бінарник 526942976 байт. `transport is missing`. |
| Клієнт | Galaxy A18 `SM-A185F`, serial `RFGL91N50SP` | adb `device`, abi `arm64-v8a`. Той самий пристрій світиться двічі; у матриці один стовпець. Бінарник 526942976 байт. `transport is missing`. |
| Клієнт | Galaxy A10 `SM-A105F`, serial `RZ8M62B9SFX` | adb `device`, abi `armeabi-v7a`. Той самий пристрій світиться двічі; у матриці один стовпець. Бінарник 482962844 байти. `transport is missing`. |
| Клієнт | iPad mini (A17 Pro), UDID `00008130-001A696134FA001C` | Застосунок лишився тим самим контейнером збірки цього `HEAD`. Бінарник тієї збірки 133994120 байт. `echo` повернув свій payload. |
| Клієнт | iPhone `iNew`, UDID `00008150-0006198A3613C01C` | Той самий бінарник 133994120 байт, контейнер не змінювався. `echo` повернув свій payload. |
| Клієнт | Victor-Windows | Той самий `HEAD`. Exe 50816000 байт. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. Журнал цього кола — 52 рядки `PASS`. |
| Сервер | Ubuntu `api.mobilespace.app`, `95.216.88.141` | Той самий `HEAD`. Бінарник 501511304 байти. Pid `296122`. У аргументах є `sctp` і `ws-sctp`. Повний рядок `tcp 95.216.88.141:35835`. TCP з macOS з’єднався. Слухачі: `udp` `40191`, `tls` `37679`, `quic` `44775`, `http1` `38839`, `http3` `43080`, `ws-tcp` `41237`, `ws-http1` `42331`, `ws-tls` `33099`, `ws-quic` `60855`, `ws-http3` `36029`, `srt`/`ws-srt` `42311`, `sctp` `55040`, `ws-sctp` `54198`, `rtp` `51589`, `rudp` `59316`, `ws-udp` `57553`, `ws-rtp` `35427`, `ws-rudp` `45158`, `coap` `55630`, `ws-coap` `58167`. |
| Сервер | Windows `149.5.209.27` | Той самий `HEAD`. Бінарник 50841600 байт. Pid `5168`. У аргументах є `sctp` і `ws-sctp`. Повний рядок `tcp 149.5.209.27:58568`. TCP з macOS з’єднався, `netstat` показує `LISTENING`. Слухачі: `udp` `62792`, `tls` `58569`, `quic` `62793`, `http1` `58570`, `http3` `62794`, `ws-tcp` `58571`, `ws-http1` `58572`, `ws-tls` `58573`, `ws-quic` `62795`, `ws-http3` `62796`, `srt`/`ws-srt` `62797`, `sctp` `62798`, `ws-sctp` `62799`, `rtp` `62800`, `rudp` `62801`, `ws-udp` `62802`, `ws-rtp` `62803`, `ws-rudp` `62804`, `coap` `62805`, `ws-coap` `62806`. |
| Брокер | MQTT | Два окремі слухачі. Клієнт говорив MQTT 5. Клітинки `mqtt` і `ws-mqtt` — `PASS`. |
| Брокер | AMQP | Два окремі слухачі, чергу `json-rpc.requests` сервери не ділять. Клієнт говорив AMQP 1.0. Клітинки `amqp` і `ws-amqp` — `PASS`. |
| Поза матрицею | `r32`, `DESKTOP-FFU15DE` | У це коло не входять. |

Хост Windows лишається тільки сервером. Адреси брокерів у цей звіт не записані. Симулятори Apple були вимкнені.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | Huawei | Tab A11 | SM-F761B | REDMI | A18 | A10 | iPad | iPhone | Victor |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-srt | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| sctp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-sctp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | Huawei | Tab A11 | SM-F761B | REDMI | A18 | A10 | iPad | iPhone | Victor |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-srt | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| sctp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-sctp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |

## Клітинки не PASS

Немає. 0 `FAIL`, 0 `BLOCKED`, 0 `поза клітинкою`.
