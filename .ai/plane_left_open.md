# П’ять пунктів поза `.ai/plane_erros_fix.md`

Дата: 2026-12-13. Дерево: `/Users/victor/Work/JSON-RPC`, `main`, `fcde5bc111007eafadd5249396d44eb1925bbcb0`. Кроки 1–3 плану `.ai/plane_erros_fix.md` прийняті. Перевірки Quinn зняті тим самим `fcde5bc`. Цей файл не є кроком 4 `.ai/plane_erros_fix.md`: того кроку немає. Це не крок 6 `.ai/plane_hold.md`, не крок 7 `.ai/plane_need.md`, не крок 4 `.ai/plane_left.md` і не крок 5 `.ai/plane_remain.md`.

Цей файл не відкриває `.ai/task.md` і сам продукт не змінює. Нумерація нижче належить лише цьому файлу. Кодер бере один крок лише після окремого рядка власника з його номером. Наступний не починається, доки попередній не прийнятий. Рядок «роби все» чергу не відкриває.

Прийняття кроку читає обидві відповіді і звіряє їх. Відповідь кодера — список файлів і вивід свідка. Відповідь рев’ювера — вердикт `[APPROVED]`, `[NEEDS REFACTORING]` або `[REJECTED]`, блокер, major, minor і патч за `.ai/reviewer.md`. Збіг двох текстів крок не приймає. Розбіжність, `[REJECTED]`, `[NEEDS REFACTORING]` і невиправлений блокер або major відправляють крок, навіть коли свідок зелений. `[APPROVED]` без списку кодера крок не закриває. Патч рев’ювера архітектор у дерево не кладе. Обидва тексти лишаються в `.ai/result.md`. `.ai/result.md` у коміт не входить.

## Правило кроку

Крок або виконаний, або ні. Кожен крок тримає один пункт. Закриття чужого пункту цей крок не вимагає і чужий файл не чіпає.

Історичні абзаци прийнятих кроків у `.ai/task.md` не переписуються. Порожній список файлів закриває крок 1, крок 2, крок 4 і крок 5. Крок 3 порожнім списком не закривається.

Cargo 1.99 приймає одне ім’я тесту перед `--`. `--exact` з голим ім’ям збігається з нулем тестів і свідком не є. Парний рядок `0 passed` іншого бінарника свідком не є. `publish` лишається `false`. `cargo publish` не запускається. Хост `149.5.209.27` не чіпається. Паролі брокерів і ключі в репозиторій і в цей файл не записуються. Сіль для `0x709a50c4` не вигадується. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Слово «відповідає» не пишеться. Прогін `47695644531` зеленим не називається.

## Крок 1. Маркери вендора лишаються без тіла

Вендор `vendor/s2n-quic` цей крок не редагує. `cargo fix` по його попередженнях не запускається. Жоден `unimplemented!` і `todo!` не замінюється тілом.

Класи, які кодер перечитує і пише в `.ai/result.md`:

- `todo!()` у прикладах документації `s2n-quic/src` — це текст коментаря, не шлях бібліотеки.
- Модулі під `#[cfg(test)]`, `#[cfg(any(test, feature = "testing"))]` і `fuzz_target` — тести вендора. Сюди входять `endpoint/mod.rs` рядки `context`, `connection_container/tests.rs`, `crypto/tls/testing.rs`, `sync/spsc/tests.rs` і `havoc.rs` `AckRanges`.
- `dc/disabled.rs`: `Endpoint::new_path` повертає `None`, `ENABLED` є `false`. `impl Path for ()` стоїть під коментарем, що цей шлях не використовується.
- `pktinfo_v4.rs` і `pktinfo_v6.rs`: `unimplemented!` стоїть у гілці `#[cfg(not(s2n_quic_platform_pktinfo))]`. `build.rs` ставить `pktinfo`, коли заголовок платформи є. Крок не стверджує, що вимкнена гілка виконується на цьому Mac.
- `path/manager.rs`: гілка `_` після `Allow` і `Deny`. `Outcome` у цьому дереві має ці два варіанти і позначений `non_exhaustive`. Новий варіант крок не додає.
- `PreferredAddress::default_value` і `Default` для connection id — заглушки трейта. Коментар каже, що значення не використовується. Крок не підставляє адресу і не підставляє нульовий ідентифікатор.
- `bpf/ebpf.rs` функція `len` має `todo!()` і виклику в вендорі не має. Довжину eBPF крок не вигадує.
- `crypto/tls/offload.rs` `on_tls_context` лишає `unimplemented!`. Контекст TLS offload крок не реалізує.

Виконаний, коли список файлів порожній, вендорний diff порожній, а класи вище стоять у `.ai/result.md`. Заміна маркера тілом крок не закриває.

## Крок 2. Журнал прогону `47695644531` лишається червоним

Запис цього прогону — `tools/plan-after-9-windows.txt`, не `tools/plane-remain-windows.txt`.

`tools/plan-after-9-windows.txt`: 810 байт, SHA-256 `8b47fa5893c01ace815d74573984620c6974ba064223aa27ddb1d6de10bbf9a9`, останній рядок `Job check зеленим не є.` Файл входить у `tools/lock-04-journals.py` як один із дванадцяти.

`tools/plane-remain-windows.txt`: 651 байт, SHA-256 `b07e42fef070288124b0c7a58177f3edcfb4eeed3559078065913ce8f7ad2af0`, прогін `48929151566`, висновок success. У lock-04 цього файлу немає. Крок його в lock не додає і текст не міняє. Останні рядки вже кажуть, що попередній журнал лишається записом `47695644531` і зеленим не є.

Обидва файли крок не переписує. Новий Actions-прогін не запускається. Хост `149.5.209.27` не чіпається.

Свідок:

`python3 tools/lock-04-journals.py`

Виконаний, коли свідок друкує `lock-04-journals: 12 journals SHA-256 held`, а список файлів порожній. Перепис журналу на зелений текст крок не закриває.

## Крок 3. Слот `Wrap::Raw` повертається, доки слухач живий

Прийнятий допуск датаграми не переробляється. `decode_app` для `Wrap::Raw` лишається `App::Document`. Кадр закриття для raw крок не додає. `App::Close` лишається шляхом WSU2. `Ping` лишає `open: None`. Відмова `try_admit` далі знімає піра в тій ітерації, не кличе `session_opened` і не везе документ того пакета. `Some` далі кладе дозвіл у `PeerState.permit` до `finish`.

Поки слухач не зупинений, пір із `Wrap::Raw` (udp, rtp, rudp, udplite, dccp), у якого дозвіл уже лежить, віддає слот тим самим `finish`, коли від цього піра немає наступної датаграми довше за одну локальну паузу. Пауза — константа `RAW_PEER_IDLE` у `json-rpc-datagram/src/pump.rs`, рівна 5 с. Це не опція сокета SRT і не поле на дроті. Пауза довша за двосекундні очікування вже прийнятих свідків, тож ті свідки не починають чекати закриття.

Новий свідок, одне ім’я перед `--`:

`cargo test -p json-rpc-datagram --offline raw_peer_idle_returns_the_slot_while_the_listener_runs -- --test-threads=1`

Він тримає слухач живим, ліміт з’єднань 1, перший raw UDP-документ займає слот, після паузи другий пір отримує слот, а `session_closed` першого стає перед `session_opened` другого.

Поруч, кожен окремою командою:

`cargo test -p json-rpc-datagram --offline refused_datagram_peer_takes_no_session_and_close_returns_the_slot -- --test-threads=1`

`cargo test -p json-rpc --offline a_datagram_into_an_open_session_does_not_take_a_slot -- --test-threads=1`

`cargo test -p json-rpc --offline one_connection_refuses_the_second_and_admits_the_next -- --test-threads=1`

Виконаний, коли новий свідок зелений, три старі зелені, а список файлів містить лише `json-rpc-datagram/src/pump.rs` і файл нового свідка, якщо свідок лежить окремо. Вендор, `RFCS.md`, `profile.rs`, `engine.rs`, `json-rpc-iot/tests/brokers.rs` і журнали не редагуються.

## Крок 4. Подання IANA і crates.io не відбувається

Перший рядок `docs/iana-application.md` лишається `This text has not been submitted to IANA.` Перший рядок `docs/crates-publication.md` лишається `This text has not been submitted to crates.io.` У кореневому `Cargo.toml` `publish` лишається `false`. `cargo publish` не запускається. Текст в IANA і на crates.io не надсилається.

Виконаний, коли ці три рядки ті самі, а список файлів порожній. Подання або `publish = true` крок не закриває.

## Крок 5. `quinn` у lock не стає залежністю

Жоден `Cargo.toml` не отримує `quinn`, `quinn-proto` чи фічу `http3`. `json-rpc-server` лишає `reqwest` із `default-features = false` і фічами `json` та `rustls-tls`. `Cargo.lock` рукою не редагується: перший рядок lock каже, що файл згенерований Cargo.

Свідок:

`cargo tree -i quinn --target all --prefix none`

Виконаний, коли ця команда нічого не друкує про крейт, а список файлів порожній. Ім’я `quinn` може лишатися в lock як неввімкнена опція `reqwest`. Увімкнення `http3`, щоб «прибрати» рядок, крок не закриває.

## Що цей план не бере

Повний `cargo test --workspace` цим планом не запускається. Червона ціль брокерів без `JSON_RPC_TEST_MQTT_URL` і `JSON_RPC_TEST_AMQP_URL` лишається панікою рядка 43 у `require_env`. Дедлайни `ack_frequency_true_sends_the_draft_frame` і `validated_paths_share_one_document_by_capacity` не збільшуються. Клітинки «відповідає» не рухаються. Наступного кроку після 5 немає.
