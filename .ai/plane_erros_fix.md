# Усунення трьох причин червоного `cargo test --workspace`

Дата: 2026-12-13. Дерево: `/Users/victor/Work/JSON-RPC`, `main`, `2543855759bd673eba2b233e1877dba0030410e6`. Продукт допуску датаграми — `5058889ed3a9dfc4c27e0ee72f75324bcb0555a1`. Той допуск лишається прийнятим. Цей файл не є кроком 6 `.ai/plane_hold.md` і не є наступним кроком жодного закритого плану.

Цей файл не відкриває `.ai/task.md` і сам продукт не змінює. Нумерація нижче належить лише цьому файлу. Кодер бере один крок лише після окремого рядка власника з його номером. Наступний не починається, доки попередній не прийнятий. Рядок «роби все» чергу не відкриває.

Прийняття кроку читає обидві відповіді і звіряє їх. Відповідь кодера — список файлів і вивід свідка. Відповідь рев’ювера — вердикт `[APPROVED]`, `[NEEDS REFACTORING]` або `[REJECTED]`, блокер, major, minor і патч за `.ai/reviewer.md`. Збіг двох текстів крок не приймає. Розбіжність, `[REJECTED]`, `[NEEDS REFACTORING]` і невиправлений блокер або major відправляють крок, навіть коли свідок зелений. `[APPROVED]` без списку кодера крок не закриває. Патч рев’ювера архітектор у дерево не кладе. Обидва тексти лишаються в `.ai/result.md`. `.ai/result.md` у коміт не входить.

Прогін, який цей план закриває: `cargo test --workspace --offline --no-fail-fast -- --test-threads=8` у цьому дереві, вихід 101, `error: 18 targets failed`. `vendor/s2n-quic` у `exclude` і членом прогону не був.

## Правило кроку

Крок або виконаний, або ні. Кожен крок тримає одну причину. Закриття чужої причини цей крок не вимагає і чужий файл не чіпає.

Історичні абзаци прийнятих кроків у `.ai/task.md` не переписуються. `RFCS.md` і `json-rpc-quic/src/profile.rs` цей план не редагує. Вендор `vendor/s2n-quic` цей план не редагує. `cargo fix` по попередженнях вендора не запускається.

Cargo 1.99 приймає одне ім’я тесту перед `--`. `--exact` з голим ім’ям збігається з нулем тестів і свідком не є. Парний рядок `0 passed` іншого бінарника свідком не є. `publish` лишається `false`. `cargo publish` не запускається. Хост `149.5.209.27` не чіпається. Паролі брокерів і ключі в репозиторій і в цей файл не записуються.

## Суть

Три кроки, три різні причини. Шістнадцять цілей падають від однієї паніки. Дві цілі падають від свого середовища і цим планом у код паніки не переписуються.

Паніка: `Cannot block the current thread from within a runtime`. Єдиний `blocking_lock` дерева — `json-rpc-quic/src/engine.rs:133`, `Endpoint::local_addr` на гілці сервера. `s2n_quic::Server::local_addr` лише копіює адресу, записану на `start`. `serve_with` кличе `endpoint.local_addr()` уже з runtime. У журналі прогону ця фраза стоїть 51 раз.

Цілі цієї паніки: `dialects_on_http`, `dialects_on_ordered`, `quic_echo`, `quic_notify`, `retry_dedup`, `transport_contract`, `unary_carriers`, `ws_quic`, бібліотеки `json-rpc-backend`, `json-rpc-ffi`, `json-rpc-quic`, `json-rpc-runtime`, тести `json-rpc-cli call`, `json-rpc-quic http3_notify`, `json-rpc-quic inbound_quic`, `json-rpc-runtime events_notify`.

Окремо `dialects_on_brokers`: демон Docker відповів `mkdir /tmp/containerd-mount…: input/output error` на `docker run`. Тест сам піднімає `eclipse-mosquitto:2.1.4-alpine` і `rabbitmq:3.13.7`. `docker_engine_absent` вважає рушій відсутнім лише коли демона немає. Помилка вводу-виводу живого демона цією відсутністю не є.

Окремо `json-rpc-iot --test brokers`: вісім тестів падають у `brokers.rs:43`, бо `JSON_RPC_TEST_MQTT_URL` і `JSON_RPC_TEST_AMQP_URL` не задані. `require_env` на не-Windows так і написаний: фразу паніки читає крок CI на Ubuntu. На Windows відсутність адреси пропуском лишається. Цей тест контейнер не піднімає. Зелений `dialects_on_brokers` ці вісім тестів не закриває.

У бібліотеці `json-rpc-quic` того прогону ще два таймаути під `--test-threads=8`: `ack_frequency_true_sends_the_draft_frame` (`engine.rs:1317`, `Elapsed`) і `validated_paths_share_one_document_by_capacity` (`path_one.rs:76`). Наодинці, без `--exact`, обидва зелені: 1 passed, 37 filtered. Дедлайни цей план не розширює.

## Структура

| Крок | Причина | Де живе зміна |
|---|---|---|
| 1 | `local_addr` сервера не кличе `blocking_lock` | `json-rpc-quic/src/engine.rs` і один свідок у цьому крейті |
| 2 | `dialects_on_brokers` проходить, коли демон вміє створити контейнер | порожній диф, якщо тест уже зелений після відновлення демона |
| 3 | вісім свідків брокерів проходять із заданими адресами | порожній диф; `require_env` лишається |

Наступного кроку цього плану немає.

## Крок 1. Адреса сервера читається без `blocking_lock`

Один власник на `Endpoint::local_addr`. Крок вендор, профіль, каталог і дедлайни двох таймаутів не чіпає.

`Endpoint::server` знімає `server.local_addr()` до того, як сервер лягає в `AsyncMutex`, і зберігає цю `SocketAddr` на `Endpoint`. Гілка сервера в `local_addr` повертає збережену копію і мутекс не бере. Сигнатура `local_addr` лишається `std::io::Result<SocketAddr>`. Гілка клієнта лишається викликом `client.local_addr()` без мутекса. `accept` далі бере `lock().await`.

`try_lock` замість збереженої адреси крок не ставить: `accept` тримає той самий мутекс, і відмова замка адресою не є. Обгортки `spawn_blocking` у вже зелених тестах крок не знімає. Другий стек QUIC не з’являється.

Новий свідок у `json-rpc-quic` кличе `local_addr` сервера з `#[tokio::test]` без `spawn_blocking` і отримує адресу прив’язки. Ім’я — `local_addr_from_the_runtime_returns_the_bound_address`.

Свідок, одне ім’я перед `--`:

`cargo test -p json-rpc-quic --offline local_addr_from_the_runtime_returns_the_bound_address -- --test-threads=1`

Поруч, кожен окремою командою:

`cargo test -p json-rpc-quic --offline --test inbound_quic -- --test-threads=1`

`cargo test -p json-rpc-backend --offline sctp_follows_kernel_availability -- --test-threads=1`

`cargo test -p json-rpc-quic --offline ack_frequency_true_sends_the_draft_frame -- --test-threads=1`

`cargo test -p json-rpc-quic --offline validated_paths_share_one_document_by_capacity -- --test-threads=1`

Виконаний, коли в `json-rpc-quic/src` немає `blocking_lock`, новий свідок зелений, `inbound_quic` і `sctp_follows_kernel_availability` зелені, два таймаути наодинці зелені, а список файлів містить лише `engine.rs` і файл нового свідка. Червоний `dialects_on_brokers` і червоні вісім брокерів цей крок не повертають.

## Крок 2. Демон Docker знову створює контейнер

Один власник на прогін `broker_carriers_carry_2_0_3_0_and_4_0_on_one_connection`. Крок текст тесту не змінює, доки падіння лишається `input/output error` демона.

`start_container` далі панікує на неуспішний `docker run`, крім рядка `no matching manifest`. `docker_engine_absent` далі покриває лише відсутній демон. Рядок `input/output error` у цю відсутність не додається. Пропуск тесту замість контейнера крок не додає.

Спочатку `docker info` завершується успіхом і коротке `docker run --rm` створює контейнер. Потім свідок:

`cargo test -p json-rpc --offline --test dialects_on_brokers -- --test-threads=1`

Виконаний, коли цей свідок зелений. Порожній список файлів є успіхом. Якщо короткий `docker run` усе ще падає на `mkdir /tmp/containerd-mount…: input/output error`, крок лишається відкритим: лагодиться демон, не твердження тесту.

## Крок 3. Вісім свідків брокерів ідуть на задані адреси

Один власник на `require_env` у `json-rpc-iot/tests/brokers.rs`. Крок цю функцію не змінює.

Порожнє і відсутнє `JSON_RPC_TEST_MQTT_URL` чи `JSON_RPC_TEST_AMQP_URL` на не-Windows далі панікує рядком `{name} is not set`. На Windows відсутність далі повертає `None`. Адреси в репозиторій не записуються.

Свідок запускається лише з обома непорожніми змінними:

`cargo test -p json-rpc-iot --offline --test brokers -- --test-threads=1`

Виконаний, коли вісім тестів цього бінарника зелені, а список файлів порожній. Запуск без змінних, який знову панікує в рядку 43, крок не закриває і функцію не «лагодить».

## Що цей план не бере

Каталог Quinn, клітинки «відповідає», маркери `unimplemented!` у вендорі і журнал `tools/plane-remain-windows.txt` цим планом не рухаються. Прогін `47695644531` зеленим не стає. Дедлайни `ack_frequency_true_sends_the_draft_frame` і `validated_paths_share_one_document_by_capacity` не збільшуються. Повний `cargo test --workspace` після кроку 1 ще може лишити червоними цілі кроків 2 і 3. Це не повертає крок 1.
