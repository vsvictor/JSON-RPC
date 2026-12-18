# Розширений звіт. Три клієнти, два сервери, ризики 1–328

Дата пробників: 2026-12-09. Адресат: архітектор. Журнал клітинок лишається в `.ai/rusk_result.md`. Старі розділи `T001`–`T328` там не переписувались. Продукт не редагувався. Коміту немає. Прогін `47695644531` зеленим не називається. `#[ignore]` не знімався. `cargo publish` не запускався. Заявка IANA не подавалась.

## Пара

| ID | Сервер | Клієнт |
| --- | --- | --- |
| P1 | Ubuntu Server | Android, Galaxy Tab A11 |
| P2 | Ubuntu Server | iPad mini (A17 Pro) |
| P3 | Ubuntu Server | Ubuntu Desktop |
| P4 | Windows Server 2025 | Android, Galaxy Tab A11 |
| P5 | Windows Server 2025 | iPad mini (A17 Pro) |
| P6 | Windows Server 2025 | Ubuntu Desktop |

Один хост не закриває дві ролі. `jsonrpc-ubuntu` не є Desktop. `jsonrpc-linux` (`192.168.0.173`) не є цим десктопом. Локальний macOS не є прогоном пари. Телефон `SM-F761B` (`R5CY725WQ8F`) у `adb devices` був і клієнтом не був.

## Пробники цього кола

Усі п’ять сторін відповіли.

| Сторона | Команда | Вивід |
| --- | --- | --- |
| Ubuntu Server | `ssh -o BatchMode=yes -o ConnectTimeout=8 jsonrpc-ubuntu 'echo QA_OK; id; hostname'` | `QA_OK`, `uid=0(root)`, `api.mobilespace.app`. Exit 0. |
| Windows Server 2025 | `ssh -o BatchMode=yes -o ConnectTimeout=8 jsonrpc-windows exit` | Попередження OpenSSH про post-quantum key exchange. Exit 0. |
| Ubuntu Desktop | `ssh -o BatchMode=yes -o ConnectTimeout=8 jsonrpc-desktop 'echo QA_OK; id; hostname'` | `QA_OK`, `uid=1001(dev)`, `installer-HP-EliteDesk-800-G2-SFF`. Exit 0. |
| Android | `adb -s 10.1.0.46:5555 shell getprop ro.serialno` | `R8YYB04HB4F`. Модель `SM-X135F`, ABI `arm64-v8a`, API 36. |
| iPad | `xcrun devicectl list devices`, `ping -c 1 -W 2000 10.1.0.167` | UDID `00008130-001A696134FA001C`, `available (paired)`, iPad mini (A17 Pro). Ping exit 0. |

Раніший пробник того самого дня двічі зупинявся на `Operation timed out` за 8 секунд для обох публічних серверів. Пізніший вхід тим самим ключем пройшов. У це коло той timeout не переносився.

## Як розкладені 328 ризиків

Класи з `.ai/risk_test.md` і позначок `.ai/risk_test_arch.md`:

| Клас | Кількість | Номери |
| --- | --- | --- |
| `дерево` | 315 | Усі, крім двох `пара` і одинадцяти `дірка` |
| `пара` | 2 | 239, 301 |
| `дірка` | 11 | 33, 41, 127, 153, 275, 302, 304, 315, 316, 321, 328 |

Усередині `дерево` дерево-вердикт `FAIL` мають 25 ризиків: 101, 103, 105, 121, 130, 136, 141, 147, 159, 171, 175, 196, 197, 218, 236, 240, 248, 266, 273, 276, 277, 283, 286, 288. Решта 290 ризиків класу `дерево` мають дерево-вердикт `PASS`. Дерево-вердикт не є вердиктом пари.

Наявний клієнт пари — бінарник `json-rpc-cli`. Його команди: `demo`, `server`, `client <транспорт> <адреса> <метод>`, позиційні `http1` і `tcp`. Іншого підкомандного входу немає. Новий клієнт і нова фіча не писались. `default = ["full"]` лишився в `json-rpc`, `json-rpc-runtime`, `json-rpc-cli`, `json-rpc-ffi`. `full = ["mqtt", "amqp", "srt"]`.

Правило класу `дерево`: шість клітинок пари — `немає симптому пари`. Це не `PASS` пари і не прогін пристрою. Вигаданий виклик не додається. Наявний `client` відтворює речення лише ризику 239 (імена транспортів і поведінка `connect`). Решта речень `дерево` і `дірка` цим викликом не відтворюються: вони про внутрішній стан бібліотеки, `Cargo.toml`, workflow, `RFCS.md` або відсутню зміну.

Тому для 326 ризиків кожна з шести клітинок цього кола — `немає симптому пари`. Сторони пари є. Вердикт не `BLOCKED`: пробник сторону дав. Вердикт не `PASS`: оракул пари не показаний. Разом 326 × 6 = 1956 клітинок.

## Матриця пари

| Ризики | P1 | P2 | P3 | P4 | P5 | P6 |
| --- | --- | --- | --- | --- | --- | --- |
| 1–32, 34–40, 42–100, 102, 104, 106–120, 122–126, 128–129, 131–135, 137–140, 142–146, 148–152, 154–158, 160–170, 172–174, 176–195, 198–217, 219–235, 237–238, 241–247, 249–265, 267–272, 274, 278–282, 284–285, 287, 289–300, 303, 305–314, 317–320, 322–327 | немає симптому пари | немає симптому пари | немає симптому пари | немає симптому пари | немає симптому пари | немає симптому пари |
| 101, 103, 105, 121, 130, 136, 141, 147, 159, 171, 175, 196, 197, 218, 236, 240, 248, 266, 273, 276, 277, 283, 286, 288 | немає симптому пари | немає симптому пари | немає симптому пари | немає симптому пари | немає симптому пари | немає симптому пари |
| 33, 41, 127, 153, 275, 302, 304, 315, 316, 321, 328 | немає симптому пари | немає симптому пари | немає симптому пари | немає симптому пари | немає симптому пари | немає симптому пари |
| 239 | FAIL | BLOCKED | немає симптому пари | FAIL | BLOCKED | немає симптому пари |
| 301 | немає симптому пари | немає симптому пари | немає симптому пари | немає симптому пари | немає симптому пари | немає симптому пари |

`PASS` пари немає ні в одній із 1968 клітинок.

Дерево-вердикт `FAIL` і зафіксована дірка живуть окремо від клітинки пари. Пара їх не підтверджує і не знімає. Нижче вони зібрані, щоб архітектор не шукав їх по журналу.

## Дерево FAIL. Пара їх не виконує

Ці 25 фактів прочитані з уже записаних розділів `.ai/rusk_result.md` і звірені з поточними `Cargo.toml`, де факт про `default`. У цьому колі тести бібліотеки наново не ганялись. Продукт не змінювався.

| Ризик | Факт, через який дерево лишається FAIL |
| --- | --- |
| 101 | `json-rpc/Cargo.toml`: `default = ["full"]`, `full = ["mqtt", "amqp", "srt"]`. Оракул вимагав вимкнені типові `mqtt` і `amqp`. |
| 103 | Порожній `broker_url` у `json-rpc-iot/src/amqp.rs` стає `amqp://guest:guest@127.0.0.1:5672/%2f`. |
| 105 | `json-rpc-runtime/Cargo.toml` має той самий `default = ["full"]`. |
| 121 | `.github/workflows/srt-live-transmit.yml` ганяє `cargo test` фічі `srt`. Журнал `tools/plan-after-9-srt.txt` пише job `live-transmit` прогону `47695644546` як success і сам каже, що це не проходження Windows, MQTT, UDP-Lite, DCCP, SRT на пристрої чи SCTP. |
| 130 | `json-rpc-ffi/Cargo.toml`: `default = ["full"]`. |
| 136 | Той самий замок FFI вмикає `mqtt`. |
| 141 | `json-rpc-cli/Cargo.toml`: `default = ["full"]`. |
| 147 | Той самий замок FFI вмикає `mqtt`, `amqp`, `srt`. |
| 159 | `handle_message_with_context` для `http1` і `http3` кладе `context.connection_id` у `cache_id`. Ключ ідемпотентності на пару `(connection_id, key)` не перейменовано. |
| 171 | `FileLock::acquire` у `json-rpc-server/src/idempotency.rs` бере файловий lock між процесами. |
| 175 | Крок `Mosquitto binary banner` у `.github/workflows/brokers.yml` закінчується на `\|\| true`. |
| 196 | `json-rpc-iot/src/coap_ws.rs` описує `ws-coap` як RFC 8323 і відхиляє `WSU2`. |
| 197 | `json-rpc-iot/src/coap.rs` задає опції 9, 252 і 292. `coap_ws.rs` має CSM-кодек. |
| 218 | Свідок `a_datagram_into_an_open_session_does_not_take_a_slot` приймає два UDP-виклики при `max_connections` 1. Цей тест у колі пари не запускався. |
| 236 | Той самий замок `default = ["full"]` у `json-rpc/Cargo.toml`, що в 101. |
| 240 | `multipath: true` ставить `initial_max_path_id` у 1 і не відкриває path 1. JSON-RPC лишається на path 0. Типовий `multipath` лишається `false`. |
| 248 | `.github/workflows/brokers.yml` виконує `docker compose up -d`. |
| 266 | Той самий `coap_ws.rs` лишається RFC 8323 і відхиляє `WSU2`. |
| 273 | Замок `default = ["full"]` стоїть у `json-rpc`, `json-rpc-runtime`, `json-rpc-cli` і `json-rpc-ffi`. |
| 276 | `ControlClient::new` у `json-rpc-gateway/src/lib.rs` ставить діалект `VERSION_4` (`"4.0"`). `"2.0"` вмикається лише окремим `stay_dialect_2`. |
| 277 | Той самий `FileLock::acquire`, що в 171. Типовий сервер файл відповіді цим рядком не створює. |
| 283 | `coap_ws.rs` лишається RFC 8323. У цьому колі файл не повертався на `WSU2`. |
| 286 | Рядок `ws-coap` у `RFCS.md` називає RFC 8323 і лишає слово `частково`. |
| 288 | Зведений рядок RFC 6455 у `RFCS.md` каже, що `ws-coap` є рядком RFC 8323. |

Позначка архітектора каже, що ярлик FAIL для 241 і 252 не прийнято: після звірки вони `PASS`. У матриці вони всередині діапазонів `PASS` дерева. 303 і 308 теж `PASS`: token лишається в ключі Request-Tag.

Спостереження з живого `client`, яке не міняє клітинку пари цих ризиків. На Desktop і на Android виклик `client mqtt` і `client amqp` не повернув `MQTT_NOT_LINKED` чи `AMQP_NOT_LINKED`. Клієнт пішов у брокер. Це наслідок замка `default = ["full"]` з ризиків 101, 105, 130, 136, 141, 147, 236 і 273. Окремим прогоном пари цих номерів це не є: у `json-rpc-cli` немає команди, яка читає типовий набір фіч. iPad цього виводу не має, бо iOS-збірка не вийшла.

## Дірки. Не закриті. Пара їх не виконує

| Ризик | Що зафіксовано |
| --- | --- |
| 33 | Перший QUIC Initial лишається `0x00000001`. `0x709a50c4` у `DEFAULT_SUPPORTED_VERSIONS` немає. |
| 41 | Типовий `multipath` лишається `false`. Автомат PATH_ACK зеленим не оголошено. |
| 127 | `publish` лишається `false`. Рядок `license` лишається `MIT OR Apache-2.0`. |
| 153 | `#[ignore]` на `second_client_delivers_seq_frames_and_echo_ok` у `json-rpc-iot/src/mqtt.rs` лишається. |
| 275 | Workspace `publish` лишається `false`. `tstrans-srt-sys` лишається `0.8.0`. |
| 302 | `QuicProfile::default` лишає `bbr: false`, `ack_frequency: false`, конгестію Cubic. |
| 304 | `publish` лишається `false`. Ліцензія `tstrans-srt-sys` лишається `MIT OR Apache-2.0`, дерево SRT лишається MPL-2.0 за NOTICE. Реліцензування не робилось. |
| 315 | `brokers.yml` стартує `docker compose up -d` до очікування портів. Крок банера має `\|\| true`. |
| 316 | `media` у `json-rpc-server/src/sdp.rs` приймає лише `RTP/AVP` і `RTP/SAVP`. SIP-діалогу там немає. |
| 321 | Список відомих опцій CoAP не містить опції 258 і hex Appendix B. No-Response не додано. |
| 328 | `tools/plan-after-9-windows.txt` пише прогін `47695644531` як failure. Job `check` впав, бо `json-rpc-tcp` не зібрався. |

## Ризик 239. Єдиний ризик, який наявний `client` викликає

Оракул: збірка під телефон або Windows містить імена `udplite`, `dccp`, `sctp`, `mqtt`, `amqp`, `srt` у типах і відмовляє під час `connect`.

Імена є в `ProcessConfig::transport_by_name`. Невідоме ім’я дає `unknown transport`. У виводі цього не було.

`refuse_before_socket` відмовляє `mqtt` і `amqp` лише без фічі. При `full` ця гілка не компілюється. `udplite` і `dccp` у функцію не входять. `sctp` і `srt` відмовляють лише якщо `sctp_unavailable` або `srt_unavailable` повернули причину.

Linux і Android відкривають UDP-Lite і DCCP через ядро. Інші ОС ідуть у `portable` і сокет не відкривають. Ця гілка на iPad не виконана. SCTP на не-Unix одразу повертає `SCTP is not available`. Android і iOS є Unix, тож цей шлях їх не стосується.

Windows-збірка клієнта не робилась. Слово Windows в оракулі без виводу клієнта. Windows у P4 і P6 був сервером.

Сервер `json-rpc-cli` не піднімався. Клієнт кликав порт 9. Типовий `JSON_RPC_BIND` — `127.0.0.1`. `JSON_RPC_REQUEST_TIMEOUT_MS=1500`. Метод `echo`.

### P1. Android проти Ubuntu Server. FAIL

```
udplite: remote error -32008: Request timeout
dccp: DCCP is not available
sctp: SCTP is not available
mqtt: MQTT connect or subscribe failed
amqp: AMQP broker connection failed
srt: SRT passphrase must be 10 to 79 bytes and contain no NUL
```

Очікувалось: відмова під час `connect` для всіх шести імен. Фактично `udplite` пішов у запит, `mqtt` і `amqp` пішли в брокер, `srt` зупинився на довжині passphrase. Відмовили лише `dccp` і `sctp`.

### P4. Android проти Windows. FAIL

Той самий бінарник `/data/local/tmp/json-rpc-cli`, адреса `149.5.209.27:9`.

```
udplite: remote error -32008: Request timeout
dccp: DCCP is not available
sctp: SCTP is not available
mqtt: MQTT connect or subscribe failed
amqp: broker operation timed out
      panic lapin-io-loop, tokio 1.54.1, time/entry.rs:534
srt: SRT passphrase must be 10 to 79 bytes and contain no NUL
```

Та сама дірка оракула. Паніка AMQP під час shutdown — окремий дефект, не текст відмови транспорту.

Збірка Android: `cargo build --locked -p json-rpc-cli --target aarch64-linux-android`, NDK 30, `aarch64-linux-android36-clang`, exit 0. ELF PIE, інтерпретатор `/system/bin/linker64`.

### P3 і P6. Ubuntu Desktop. немає симптому пари

Десктоп є Ubuntu Linux. Це не телефон і не Windows. Вивід записано як факт. Проходженням оракула він не є.

P3, `95.216.88.141:9`, бінарник `/home/dev/JSON-RPC-pair/target/debug/json-rpc-cli`, коміт джерела `a7f46c9cd003a442c61b244a9a1643bdfc811cd4`:

```
udplite: remote error -32008: Request timeout
dccp: DCCP is not available
sctp: Protocol not available (os error 92)
mqtt: MQTT connect or subscribe failed
amqp: AMQP broker connection failed
srt: SRT passphrase must be 10 to 79 bytes and contain no NUL
```

P6, `149.5.209.27:9`:

```
udplite: remote error -32008: Request timeout
dccp: DCCP is not available
sctp: порожній вивід, timeout 20 с, exit 124
mqtt: MQTT connect or subscribe failed
amqp: broker operation timed out і panic tokio під час shutdown
srt: SRT passphrase must be 10 to 79 bytes and contain no NUL
```

Код 92 — `ENOPROTOOPT`. На Android той самий `sctp` проти Windows-адреси одразу дав `SCTP is not available`.

У копії на десктопі лишилась уже наявна локальна правка `json-rpc-tcp/src/profile.rs` під `cfg` Windows. На цю Linux-збірку вона не діє. Поряд на десктопі є інший пакет `json-rpc-2-cli`. Він не запускався.

### P2 і P5. iPad. BLOCKED

iPad є. Сервери є. `bash tools/build-ios.sh` зупинився на `nix` 0.26.4: у `libc` для `aarch64-apple-ios` немає `sockaddr_ctl`, `AF_SYS_CONTROL`, `SYSPROTO_EVENT`, `SYSPROTO_CONTROL`. 11 помилок, exit 101. Бінарник на iPad не ставився. Виклику `client` немає. Продукт через це не лагодився. Гілка `portable` для UDP-Lite і DCCP на iOS не прочитана.

## Ризик 301. Виклику підміни немає

Оракул: замінити 24-байтовий UDP-заголовок на RDP. Сокет UDP мав би перестати говорити з поточним `rudp`. IP протокол 27 на macOS і Windows мав би не з’явитись.

У `json-rpc-cli` збігів `RUDP` і `RDP` немає. Кодек `json-rpc-datagram/src/codec.rs` тримає `RUDP_MAGIC = b"RUDP"` і `RUDP_HEADER = 24`. Клієнта підміни не писалось.

Усі шість клітинок — `немає симптому пари`. Це не `PASS`. Факт кодека означає, що зміни в дереві немає. Він не означає, що заміна була б безпечною, і не означає, що поточний `rudp` прогнаний проти живого піра. iOS-збірка для цього висновку не потрібна: виклику немає ще в джерелі.

## Що архітектору не варто вважати зробленим

- Жодна клітинка пари не `PASS`.
- 290 дерево-`PASS` не стають парою `PASS` від того, що планшети і десктоп увімкнені.
- 25 дерево-`FAIL` і 11 дірок цим колом не закриті і не перевідкриті.
- Echo не проходив. Слухача `server` не було.
- Windows як клієнт ризику 239 не збирався.
- iOS-клієнт не зібрався.
- `RFCS.md`, журнали `tools/phase-13-*.txt` і `tools/plan-after-9-windows.txt` не редагувались.
- Позначки в `.ai/risk_test_arch.md` лишаються старими: там 239 і 301 ще записані як `BLOCKED` на P1–P6. Чинний вивід пари — у цьому файлі і в пізніх розділах `.ai/rusk_result.md`.

## Рішення, які лишаються архітектору

1. Чи оракул 239 і далі вимагає відмови всіх шести імен на телефонній збірці з `default = ["full"]`. Android цьому суперечить.
2. Чи збирати Windows-клієнт. Без нього половина речення 239 не перевірена.
3. Чи лагодити `nix` 0.26.4 на `aarch64-apple-ios`. Поки збірка падає, P2/239 і P5/239 лишаються `BLOCKED`.
4. Чи ризик 301 лишається формулюванням «цю заміну не робити». Пара її не виконувала.
5. Чи потрібен живий `server` з `JSON_RPC_BIND` на зовнішню адресу. Для вже записаного `FAIL` по 239 це нічого не змінить: `-32008` уже показує, що `udplite` вийшов у мережу.

# повний прогон. 2026-12-14

Адресат: архітектор. Термін «повний прогон» — розділ `.ai/tester.md`. Продукт не редагувався. Коміту немає. `cargo publish` не запускався. Заявка IANA не подавалась. `#[ignore]` не знімався.

Оракул клітинки: два окремі процеси клієнта викликають `echo` з payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло відповіді збігається з payload цього виклику. `JSON_RPC_REQUEST_TIMEOUT_MS` цього кола — `12000`. `JSON_RPC_SERVER_NAME` і `JSON_RPC_HOST` — `localhost`. `JSON_RPC_SRT_PASSPHRASE` був виставлений з уже запущеного сервера Ubuntu і в цей звіт не входить.

## Учасники

Пробники зняті до обміну.

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | macOS `MacBook-Pro.local`, Darwin 27.2.0 arm64 | `QA_OK`. Бінарник `target/debug/json-rpc-cli` є. |
| Клієнт | Ubuntu Desktop `victor-ubuntu`, `192.168.0.173`, `ssh jsonrpc-linux`, uid 1000 | `QA_OK`. Бінарник `~/JSON-RPC-pair/target/debug/json-rpc-cli` є. |
| Клієнт | Ноутбук `LAPTOP-LRRKISTF`, `192.168.0.150`, користувач `r32` | `QA_OK`. `C:\\jsonrpc-qa\\client\\json-rpc-cli.exe` є. |
| Клієнт | Tab A11 `SM-X135F`, `192.168.0.91:41853`, `arm64-v8a` | adb `device`. Бінарник `/data/local/tmp/json-rpc-cli` і `ca.pem` є. |
| Клієнт | Huawei `DRA-LX9`, USB `9FT9K20613907508`, `armeabi-v7a` | adb `device`. Бінарник `/data/local/tmp/json-rpc-cli` і `ca.pem` є. |
| Клієнт | iPad mini (A17 Pro), UDID `00008130-001A696134FA001C` | `devicectl`: `available (paired)`, `booted`. Застосунок `com.mobilespace.xrnavi.XRNaviX9VB8434PD`. Ping `192.168.0.251` і `10.1.0.167` не відповів. Запуск ішов через `devicectl`. |
| Сервер | Ubuntu `api.mobilespace.app`, `95.216.88.141` | `QA_OK`, uid 0. Пара слухачів уже була: pid `131336`, лог `/root/jsonrpc-qa/server-pair.log`. |
| Сервер | Windows `WIN-99U07SI0MAK`, `149.5.209.27` | `QA_OK`. Пара слухачів уже була: pid `5732`, лог `C:\\jsonrpc-qa\\server.log`. |
| Брокер | MQTT `95.216.88.141:1883` | TCP-пробник відповів. Його читав сервер Ubuntu (`JSON_RPC_MQTT_URL` на `127.0.0.1:1883`). |
| Брокер | MQTT `95.216.88.141:1884` | TCP-пробник відповів. Його читав сервер Windows (з'єднання pid `5732` на `1884`). |
| Брокер | AMQP `95.216.88.141:5672` | TCP-пробник відповів. У першій фазі чергу `json-rpc.requests` тримав Windows. |

Поза складом: телефон `SM-F761B` був у `adb devices` і в прогін не входив. Хост Windows у ролі клієнта не був. `jsonrpc-ubuntu` роллю Desktop не був.

Другий процес Ubuntu pid `124549` слухав окремий `coap`/`ws-coap`. Клітинки йшли на порти pid `131336`, не на нього. На Windows окремий pid `2820` лишався поза цією парою і не зупинявся.

## Порядок

Фаза 1. Сокетні імена і `mqtt`/`ws-mqtt` проти обох серверів. `amqp`/`ws-amqp` лише проти Windows, бо процес Ubuntu не мав `JSON_RPC_AMQP_URL`. Два сервери чергу разом не тримали.

Фаза 2. Після фази 1 процес Windows pid `5732` зупинено. На Ubuntu піднято новий `json-rpc-cli server` pid `133554` з `JSON_RPC_AMQP_URL=amqp://127.0.0.1:5672/%2f` і без MQTT URL. Порти фази 1 у pid `131336` лишилися. Клітинки `amqp` і `ws-amqp` проти Ubuntu зняті вже з pid `133554`.

Адреса `sctp` і `ws-sctp` на Windows у логу pid `5732` відсутня. Виклик ішов на закритий порт `149.5.209.27:9`.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | Tab | Huawei | iPad | r32 |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-srt | PASS | PASS | PASS | PASS | PASS | PASS |
| sctp | FAIL | PASS | FAIL | FAIL | FAIL | FAIL |
| ws-sctp | FAIL | PASS | FAIL | FAIL | FAIL | FAIL |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | FAIL |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp (фаза 2) | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp (фаза 2) | PASS | PASS | PASS | PASS | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | Tab | Huawei | iPad | r32 |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-srt | PASS | PASS | PASS | PASS | PASS | PASS |
| sctp | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-sctp | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | FAIL |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Клітинки не PASS

`sctp` і `ws-sctp`, клієнти macOS, Tab A11, Huawei, iPad і `r32`, обидва сервери. Фактичний рядок: `SCTP is not available`. Код процесу не нуль. Очікуваний оракул — два payload. Це `FAIL`. Відмова стається до сокета.

`sctp` і `ws-sctp`, Desktop проти Ubuntu: `PASS`. Це єдина пара цього кола, де обидва payload пройшли по SCTP.

`sctp` і `ws-sctp`, Desktop проти Windows. Фактичний рядок: `SCTP connect timed out after 12000ms`. Очікуваний оракул — два payload. Серверний лог pid `5732` рядка `sctp` і `ws-sctp` не мав. Це `FAIL`.

`ws-coap`, ноутбук `r32` проти Ubuntu `95.216.88.141:45045`. Фактичний рядок: `No connection could be made because the target machine actively refused it. (os error 10061)`. Обидва payload. Після цього macOS на той самий порт отримав `["qa-a"]`, код 0. Слухач для macOS був живий. Клітинка `r32` — `FAIL`.

`ws-coap`, ноутбук `r32` проти Windows `149.5.209.27:53185`. Фактичний рядок: `A connection attempt failed because the connected party did not properly respond after a period of time, or established connection failed because connected host has failed to respond. (os error 10060)`. Контрольний macOS на той самий порт отримав `["qa-a"]`, код 0. Клітинка `r32` — `FAIL`.

Інші клітинки цього кола, включно з `coap` на всіх шести клієнтах і обох серверах, є `PASS`.

## Брокер

`mqtt` і `ws-mqtt` проти Ubuntu йдуть на `95.216.88.141:1883`. Проти Windows — на `95.216.88.141:1884`. Усі шість клієнтів на обох: `PASS`.

`amqp` і `ws-amqp` проти Windows, поки pid `5732` тримав `5672`: усі шість клієнтів `PASS`.

`amqp` і `ws-amqp` проти Ubuntu зняті у фазі 2, після зупинки pid `5732`. macOS, Desktop, Tab, Huawei і `r32`: обидва payload, `PASS`. iPad: ізольована пара після фази теж `PASS` (`["qa-a"]` і `["qa-b"]`, код 0). Під час одночасного заходу інших клієнтів на ту саму чергу перший виклик iPad `amqp` повернув код запуску 1 і рядок payload не надрукував. Повтор уже без сусідів payload повернув. У матриці стоїть `PASS` ізольованої пари.

## Що бачить архітектор

Порівняння з матрицею `.ai/test_final.md` від 2026-12-13: тоді `coap` був `FAIL` на всіх клієнтах обох серверів. У цьому колі `coap` є `PASS` на всіх шести клієнтах і обох серверах. `ws-coap` лишається `PASS`, крім двох клітинок `r32`, описаних вище.

SCTP як і 13 грудня проходить лише Desktop → Ubuntu. Решта клієнтів відмовляє рядком `SCTP is not available` ще до сокета. Windows-сервер слухача SCTP не піднімав, і Desktop на ньому зупиняється таймаутом з'єднання.

Наприкінці кола pid `5732` на Windows зупинений. Pid `131336` на Ubuntu зі старими портами фази 1 лишився. Pid `133554` тримає AMQP на `127.0.0.1:5672`. Чергу разом вони не тримали: `5732` уже був зупинений.


# повний прогон. 2026-12-15

Адресат: архітектор. Термін «повний прогон» — розділ `.ai/tester.md`. Продукт не редагувався. Коміту немає.

Оракул клітинки: два окремі процеси клієнта викликають `echo` з payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло відповіді збігається з payload цього виклику. `JSON_RPC_REQUEST_TIMEOUT_MS` цього кола — `12000`. `JSON_RPC_SERVER_NAME` і `JSON_RPC_HOST` — `localhost`. `JSON_RPC_SRT_PASSPHRASE` був виставлений і в цей звіт не входить.

Разом 312 клітинок: 250 `PASS`, 10 `FAIL`, 52 `BLOCKED`.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | macOS `MacBook-Pro.local`, Darwin 27.2.0 arm64 | `CLI_OK`. Бінарник `target/debug/json-rpc-cli`. |
| Клієнт | Ubuntu Desktop `victor-ubuntu`, `192.168.0.182`, uid 1000, Linux 7.0.0-48-generic | `CLI_OK`. Бінарник `~/JSON-RPC-pair/target/debug/json-rpc-cli`. |
| Клієнт | Windows `DESKTOP-FFU15DE`, адреса цього кола `192.168.0.204`, обліковий запис `admin`, порт 22 | Ключ відповів `WIN_OK`. Готового `json-rpc-cli.exe` на машині не було. Копія наявного бінарника не дійшла до кінця. |
| Клієнт | Tab A11 `SM-X135F`, adb `R8YYB04HB4F` | adb `device`, model `SM_X135F`. Бінарник `/data/local/tmp/json-rpc-cli`. |
| Клієнт | Huawei `DRA-LX9`, USB `9FT9K20613907508` | adb `device`, model `DRA_LX9`. Бінарник `/data/local/tmp/json-rpc-cli`. |
| Клієнт | iPad mini (A17 Pro), UDID `00008130-001A696134FA001C` | `devicectl`: `connected`. Застосунок `com.mobilespace.xrnavi.XRNaviX9VB8434PD`. |
| Сервер | Ubuntu `api.mobilespace.app`, `95.216.88.141` | `QA_OK`. Пара вже слухала: pid `174048`. |
| Сервер | Windows `WIN-99U07SI0MAK`, `149.5.209.27` | `hostname` повернув `WIN-99U07SI0MAK`. Пара вже слухала: pid `5656`, `json-rpc-cli.exe`. |
| Брокер | MQTT `95.216.88.141:1883` | Клітинки `mqtt` і `ws-mqtt` проти Ubuntu. Споживач — pid `174048`. |
| Брокер | MQTT `95.216.88.141:1884` | Клітинки `mqtt` і `ws-mqtt` проти Windows. Споживач — pid `5656`. |
| Брокер | AMQP `95.216.88.141:5672` | Клітинки `amqp` і `ws-amqp` проти Ubuntu. |
| Брокер | AMQP `95.216.88.141:5673` | Клітинки `amqp` і `ws-amqp` проти Windows. |

Поза складом: ноутбук r32, телефони `SM-F761B` і `SM-A185F`. Хост `149.5.209.27` лишається тільки сервером. Окремі процеси `server coap ws-coap` (Ubuntu pid `124549`, Windows pid `2820`) у клітинки не входили.

Команда pid `5656` не містить `sctp` і `ws-sctp`. Слухача SCTP немає. Клітинки йшли на закритий порт `149.5.209.27:9`.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | DESKTOP-FFU15DE | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| udp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| tls | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| quic | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| http1 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| http3 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-tls | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-quic | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| srt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-srt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| sctp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-sctp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| rtp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| rudp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-udp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| coap | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-coap | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| mqtt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| amqp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | BLOCKED | PASS | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | DESKTOP-FFU15DE | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| udp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| tls | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| quic | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| http1 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| http3 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-tls | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-quic | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| srt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-srt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| sctp | FAIL | FAIL | BLOCKED | FAIL | FAIL | FAIL |
| ws-sctp | FAIL | FAIL | BLOCKED | FAIL | FAIL | FAIL |
| rtp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| rudp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-udp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| coap | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-coap | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| mqtt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| amqp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | BLOCKED | PASS | PASS | PASS |

## Клітинки не PASS

| Транспорт | Клієнт | Сервер | Брокер | Фактичне | Очікуване |
| --- | --- | --- | --- | --- | --- |
| tcp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| mqtt | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` | 95.216.88.141:1883 | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-mqtt | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` | 95.216.88.141:1883 | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| amqp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` | 95.216.88.141:5672 | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-amqp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` | 95.216.88.141:5672 | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tcp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | macOS | Windows `149.5.209.27` |  | `SCTP association was not established`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Desktop | Windows `149.5.209.27` |  | `SCTP connect timed out after 12000ms`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Tab | Windows `149.5.209.27` |  | `SCTP association was not established`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Huawei | Windows `149.5.209.27` |  | `SCTP association was not established`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | iPad | Windows `149.5.209.27` |  | `SCTP association was not established`. Обидва виклики. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | macOS | Windows `149.5.209.27` |  | `SCTP association was not established`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Desktop | Windows `149.5.209.27` |  | `SCTP connect timed out after 12000ms`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Tab | Windows `149.5.209.27` |  | `SCTP association was not established`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Huawei | Windows `149.5.209.27` |  | `SCTP association was not established`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | iPad | Windows `149.5.209.27` |  | `SCTP association was not established`. Обидва виклики. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| mqtt | DESKTOP-FFU15DE | Windows `149.5.209.27` | 95.216.88.141:1884 | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-mqtt | DESKTOP-FFU15DE | Windows `149.5.209.27` | 95.216.88.141:1884 | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| amqp | DESKTOP-FFU15DE | Windows `149.5.209.27` | 95.216.88.141:5673 | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-amqp | DESKTOP-FFU15DE | Windows `149.5.209.27` | 95.216.88.141:5673 | пробник хоста відповів `WIN_OK`; копія `json-rpc-cli.exe` на клієнт не завершилась (обрив SSH і HTTP) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |

## Що бачить архітектор

П'ять клієнтів, які добігли до обміну, дали однакову матрицю: 50 `PASS` і 2 `FAIL`. Обидва `FAIL` — `sctp` і `ws-sctp` проти Windows, де слухача немає.

Проти Ubuntu `sctp` і `ws-sctp` є `PASS` на macOS, Desktop, Tab A11, Huawei і iPad. 14 грудня SCTP проти Ubuntu проходив лише з Desktop.

`coap`, `ws-coap`, `mqtt`, `ws-mqtt`, `amqp` і `ws-amqp` на цих п'яти клієнтах і обох серверах є `PASS`.

Перший захід TLS-сім'ї проти Windows (`tls`, `quic`, `http3`, `ws-tls`, `ws-quic`, `ws-http3`) ішов із CA Ubuntu (`CN=jsonrpc-qa-ca`). Фактичний рядок був `invalid peer certificate: UnknownIssuer` або `invalid certificate` на QUIC. Живий слухач pid `5656` показує інший сертифікат: self-signed `CN=rcgen self signed cert`. Повтор цих шести імен із цим сертифікатом як `JSON_RPC_CA` дав `PASS` на всіх п'яти клієнтах. У матриці стоїть цей повтор. Файл `C:\jsonrpc-qa\ca.pem` на сервері Windows — CA від 13 грудня, не сертифікат живого процесу.

iPad. Перший запуск указував на старий контейнер, і `tls` відповів `JSON_RPC_CA is missing`. Повний залік iPad знятий уже з контейнера `9D221398-06FA-4F1B-AE70-B4957AA48B23`, де лежать `ca.pem` (CA Ubuntu) і `ca-win.pem` (сертифікат живого Windows). Під час цього заліку другий виклик `udp` проти Windows повернув `request rpc.negotiate timed out after 12000 ms` при коді 0. Ізольований повтор того самого порту `62079` повернув `["qa-a"]` і `["qa-b"]`, код 0. У матриці стоїть `PASS` ізольованої пари.

`DESKTOP-FFU15DE` у складі є. Пробник ключем на порту 22 відповів. Бінарника на диску не було: взято наявний `json-rpc-cli.exe` сервера Windows (48 463 872 байти), не нова збірка. Перенесення на клієнт не закінчилось. Банер SSH часто обривався на `banner exchange`. HTTP-завантаження того самого файлу з Mac починалось і обривалось (`Broken pipe`) до `FETCH_OK`. Жодна з 52 клітинок цього клієнта не викликала `echo`. Вердикт клітинок — `BLOCKED`.

Обидва сервери лишились своїми pid: Ubuntu `174048`, Windows `5656`. Окремість черги `json-rpc.requests` між портами `5672` і `5673` цим колом повторно не відкривалась. Процеси не зупинилися.

# повний прогон. 2026-12-16

Адресат: архітектор. Термін «повний прогон» — розділ `.ai/tester.md`. Правила цього кола — `.ai/fix_tests.md`. Продукт, `.ai/task.md` і `tools/full-server.sh` не редагувались. Коміту немає.

Оракул клітинки: два окремі процеси клієнта викликають `echo` з payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло відповіді збігається з payload цього виклику. Перший виклик TLS-сім’ї проти Windows ішов із CA Ubuntu `ca.pem`. Повтор із сертифікатом живого процесу (`ca-win.pem`) записаний окремим рядком і перший рядок не замінює. `JSON_RPC_REQUEST_TIMEOUT_MS` — `12000`. `JSON_RPC_SRT_PASSPHRASE` був виставлений і в цей звіт не входить.

Разом 312 клітинок: 219 `PASS`, 31 `FAIL`, 52 `BLOCKED`, 10 `поза клітинкою`.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | macOS `MacBook-Pro`, Darwin 27.2.0 arm64 | На старті файлу `target/debug/json-rpc-cli` не було. Збірка наявного крейта `cargo build -p json-rpc-cli` завершилась, бінарник відповів. |
| Клієнт | Ubuntu Desktop `victor-ubuntu`, `192.168.0.182`, uid 1000 | `CLI_OK`. Бінарник `~/JSON-RPC-pair/target/debug/json-rpc-cli`. |
| Клієнт | Windows `DESKTOP-FFU15DE`, адреса цього кола `192.168.0.204`, обліковий запис `admin`, порт 22 | Ключ відповів `DESKTOP-FFU15DE` / `desktop-ffu15de\admin`, `WIN_OK`. Повний `json-rpc-cli.exe` (48 463 872 байти) ліг у `C:\jsonrpc-qa\client`. Далі TCP 22 відкривається, банер часто не приходить. Сесія, яка встигає пройти обмін ключами, не повертає вивід оболонки. |
| Клієнт | Tab A11 `SM-X135F`, adb `R8YYB04HB4F` | adb `device`, model `SM_X135F`. Бінарник `/data/local/tmp/json-rpc-cli`. |
| Клієнт | Huawei `DRA-LX9`, USB `9FT9K20613907508` | adb `device`, model `DRA_LX9`. Бінарник `/data/local/tmp/json-rpc-cli`. |
| Клієнт | iPad mini (A17 Pro), UDID `00008130-001A696134FA001C` | `devicectl`: `available (paired)`. Застосунок `com.mobilespace.xrnavi.XRNaviX9VB8434PD`. |
| Сервер | Ubuntu `api.mobilespace.app`, `95.216.88.141` | Пара вже слухала: pid `174048`, у аргументах є `sctp` і `ws-sctp`. |
| Сервер | Windows `WIN-99U07SI0MAK`, `149.5.209.27` | Пара вже слухала: pid `5656`. Імен `sctp` і `ws-sctp` у аргументах немає. |
| Брокер | MQTT `95.216.88.141:1883` | Порт відкритий. Споживач клітинок Ubuntu — pid `174048`. |
| Брокер | MQTT `95.216.88.141:1884` | Порт відкритий. Споживач клітинок Windows — pid `5656`. |
| Брокер | AMQP `95.216.88.141:5672` | Порт відкритий. Клітинки `amqp` і `ws-amqp` проти Ubuntu. |
| Брокер | AMQP `95.216.88.141:5673` | Порт відкритий. Клітинки `amqp` і `ws-amqp` проти Windows. |

Поза складом: ноутбук r32, телефони `SM-F761B` і `SM-A185F`, iPhone `iNew`. Хост `149.5.209.27` лишається тільки сервером. Окремі процеси `coap` (Ubuntu pid `124549`, Windows pid `2820`) у клітинки не входили. Другий споживач черги `json-rpc.requests` не запускався.

Команда pid `5656` не містить `sctp` і `ws-sctp`. Слухач не надрукований. `echo` на порт 9 не запускався.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | DESKTOP-FFU15DE | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | BLOCKED | PASS | PASS | FAIL |
| udp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| tls | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| quic | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| http1 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| http3 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-tls | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-quic | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| srt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-srt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| sctp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-sctp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| rtp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| rudp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-udp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| coap | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-coap | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| mqtt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| amqp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | BLOCKED | PASS | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | DESKTOP-FFU15DE | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| udp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| tls | FAIL | FAIL | BLOCKED | FAIL | FAIL | FAIL |
| quic | FAIL | FAIL | BLOCKED | FAIL | FAIL | FAIL |
| http1 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| http3 | FAIL | FAIL | BLOCKED | FAIL | FAIL | FAIL |
| ws-tcp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-tls | FAIL | FAIL | BLOCKED | FAIL | FAIL | FAIL |
| ws-quic | FAIL | FAIL | BLOCKED | FAIL | FAIL | FAIL |
| ws-http3 | FAIL | FAIL | BLOCKED | FAIL | FAIL | FAIL |
| srt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-srt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| sctp | поза клітинкою | поза клітинкою | BLOCKED | поза клітинкою | поза клітинкою | поза клітинкою |
| ws-sctp | поза клітинкою | поза клітинкою | BLOCKED | поза клітинкою | поза клітинкою | поза клітинкою |
| rtp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| rudp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-udp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| coap | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-coap | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| mqtt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| amqp | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | BLOCKED | PASS | PASS | PASS |

## Клітинки не PASS

| Транспорт | Клієнт | Сервер | Брокер | Фактичне | Очікуване |
| --- | --- | --- | --- | --- | --- |
| tcp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tcp | iPad | Ubuntu `95.216.88.141` |  | перший виклик `NSDescription = Connection reset by peer`, код 1. Другий виклик захопив фрагмент `)`, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| mqtt | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` | 95.216.88.141:1883 | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-mqtt | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` | 95.216.88.141:1883 | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| amqp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` | 95.216.88.141:5672 | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-amqp | DESKTOP-FFU15DE | Ubuntu `95.216.88.141` | 95.216.88.141:5672 | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tcp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | macOS | Windows `149.5.209.27` |  | `invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Desktop | Windows `149.5.209.27` |  | `invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Tab | Windows `149.5.209.27` |  | `invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Huawei | Windows `149.5.209.27` |  | `invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | iPad | Windows `149.5.209.27` |  | `invalid peer certificate: UnknownIssuer`. Обидва виклики | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | macOS | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Desktop | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Tab | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Huawei | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | iPad | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | macOS | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Desktop | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Tab | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Huawei | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | iPad | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | macOS | Windows `149.5.209.27` |  | `IO error: invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Desktop | Windows `149.5.209.27` |  | `IO error: invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Tab | Windows `149.5.209.27` |  | `IO error: invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Huawei | Windows `149.5.209.27` |  | `IO error: invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | iPad | Windows `149.5.209.27` |  | `IO error: invalid peer certificate: UnknownIssuer`. Обидва виклики | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | macOS | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Desktop | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Tab | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Huawei | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | iPad | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | macOS | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Desktop | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Tab | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Huawei | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | iPad | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | macOS | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Desktop | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Tab | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Huawei | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | iPad | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | macOS | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Desktop | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Tab | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Huawei | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | iPad | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | DESKTOP-FFU15DE | Windows `149.5.209.27` |  | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| mqtt | DESKTOP-FFU15DE | Windows `149.5.209.27` | 95.216.88.141:1884 | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-mqtt | DESKTOP-FFU15DE | Windows `149.5.209.27` | 95.216.88.141:1884 | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| amqp | DESKTOP-FFU15DE | Windows `149.5.209.27` | 95.216.88.141:5673 | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-amqp | DESKTOP-FFU15DE | Windows `149.5.209.27` | 95.216.88.141:5673 | ключ відповів `WIN_OK`, файл `json-rpc-cli.exe` на диску має 48 463 872 байти; далі банер SSH не приходить або сесія після входу не повертає вивід. `echo` не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |

Рядків не `PASS`: 93.

## Другий крок, який перший рядок не замінює

TLS-сім’я проти Windows із файлом `ca-win.pem` (сертифікат живого процесу, `CN=rcgen self signed cert`). У матриці вище лишається перший виклик із `ca.pem`.

| Транспорт | macOS | Desktop | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- |
| tls | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS |

Ізольований повтор iPad `tcp` проти Ubuntu `95.216.88.141:37067` повернув `["qa-a"]` і `["qa-b"]`, код 0. Цей повтор перший рядок `FAIL` не замінює.

## Що бачить архітектор

П’ять клієнтів дійшли до обміну: macOS, Desktop, Tab A11, Huawei, iPad. `DESKTOP-FFU15DE` у складі є. Ключ на порту 22 відповів, і на диск ліг цілий наявний `json-rpc-cli.exe` сервера Windows, не нова збірка. Після цього OpenSSH на клієнті перестав віддавати банер на новому TCP, а сесія, яка встигала пройти обмін ключами, не повертала вивід `cmd`. Пароль у команди і звіт не копіювався. Інший обліковий запис теж уперся в відсутній банер. 52 клітинки цього клієнта `echo` не викликали. Вердикт — `BLOCKED`.

`sctp` і `ws-sctp` проти Windows записані `поза клітинкою`. Pid `5656` цих імен не має, слухач не надрукований, виклику на порт 9 не було. Проти Ubuntu обидва імені є `PASS` на всіх п’ятьох клієнтах, які дійшли до обміну.

Перший захід `tls`, `quic`, `http3`, `ws-tls`, `ws-quic`, `ws-http3` проти Windows ішов із CA Ubuntu. Фактичний рядок — `UnknownIssuer` або `invalid certificate` на QUIC. Це `FAIL` матриці. Повтор із `ca-win.pem` дав `PASS` на всіх п’ятьох клієнтах і в матрицю першого кроку не підставлявся. Файл `C:\jsonrpc-qa\ca.pem` на сервері Windows лишається CA від 13 грудня, не сертифікатом живого процесу.

iPad `udp` проти Windows у цьому колі одразу повернув обидва payload, код 0. Окремого повтору не було. iPad `tcp` проти Ubuntu у хвилі дав `Connection reset by peer`. Ізольований повтор того самого порту дав обидва payload. У матриці стоїть `FAIL` хвилі.

`coap`, `ws-coap`, `mqtt`, `ws-mqtt`, `amqp` і `ws-amqp` на п’ятьох клієнтах і обох серверах є `PASS`. Типовий MQTT 3.1.1, типовий AMQP 0-9-1, `publish` false, заголовок `RUDP` і десять імен `WSU2` новим `FAIL` не записувались.

Обидва сервери лишилися своїми pid: Ubuntu `174048`, Windows `5656`. Процеси не зупинилися.

# повний прогон. 2026-12-16. друге коло

Адресат: архітектор. Термін «повний прогон» — розділ `.ai/tester.md`. Правила цього кола — `.ai/fix_tests.md`. Продукт, `.ai/task.md` і `tools/full-server.sh` не редагувались. Коміту немає. `DESKTOP-FFU15DE` у складі немає, клітинка за нього не писалась.

Оракул клітинки: два окремі процеси клієнта викликають `echo` з payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло відповіді збігається з payload цього виклику. Перший виклик TLS-сім’ї проти Windows ішов із CA, який клієнт уже тримав для Ubuntu (`ca.pem`). Повтор із сертифікатом живого процесу (`ca-win.pem`) записаний окремим рядком і перший рядок не замінює. `JSON_RPC_REQUEST_TIMEOUT_MS` — `12000`. `JSON_RPC_SRT_PASSPHRASE` був виставлений і в цей звіт не входить.

Разом 312 клітинок: 261 `PASS`, 39 `FAIL`, 0 `BLOCKED`, 12 `поза клітинкою`.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | macOS `MacBook-Pro`, macOS 27.2.1, `en0` `10.1.0.196` | Бінарник `target/debug/json-rpc-cli` є, `CLI_OK`. |
| Клієнт | Ubuntu Desktop `victor-ubuntu`, адреса цього пробника `10.1.0.87`, Ubuntu 26.04.1, користувач `victor` | `ssh` `jsonrpc-linux`: `CLI_OK`. Бінарник `~/JSON-RPC-pair/target/debug/json-rpc-cli`. |
| Клієнт | Windows `Victor-Windows`, адреса цього пробника `10.1.0.91`, MAC `38:87:d5:71:5c:82` | Ім’я `Victor-Windows.local` не зібралось. TCP 22 дав банер `OpenSSH_for_Windows_9.5`. Обліковий запис `dvictor74@gmail.com` повернув `Victor-Windows`, `victor-windows\dvict`, `WIN_OK`. Файл `C:\jsonrpc-qa\client\json-rpc-cli.exe` має 48 463 872 байти, дата 16.12.2026 06:21. `ca.pem` уже був на диску. |
| Клієнт | Tab A11 `SM-X135F` | adb `device`, model `SM_X135F`. Бінарник `/data/local/tmp/json-rpc-cli`, `ca.pem` і `ca-win.pem`. |
| Клієнт | Huawei `DRA-LX9`, USB `9FT9K20613907508` | adb `device`, model `DRA_LX9`. Бінарник `/data/local/tmp/json-rpc-cli`, `ca.pem` і `ca-win.pem`. |
| Клієнт | iPad mini (A17 Pro), UDID `00008130-001A696134FA001C` | `devicectl`: `connected`, `paired`, `booted`. Застосунок `com.mobilespace.xrnavi.XRNaviX9VB8434PD`. CA з контейнера `9D221398-06FA-4F1B-AE70-B4957AA48B23`. |
| Сервер | Ubuntu `api.mobilespace.app`, `95.216.88.141` | Пара вже слухала: pid `174048`, у аргументах є `sctp` і `ws-sctp`. |
| Сервер | Windows `WIN-99U07SI0MAK`, `149.5.209.27` | Пара вже слухала: pid `5656`. Імен `sctp` і `ws-sctp` у аргументах немає. |
| Брокер | MQTT `95.216.88.141:1883` | Порт відкритий. Споживач клітинок Ubuntu — pid `174048`. |
| Брокер | MQTT `95.216.88.141:1884` | Порт відкритий. Споживач клітинок Windows — pid `5656`. |
| Брокер | AMQP `95.216.88.141:5672` | Порт відкритий. Клітинки `amqp` і `ws-amqp` проти Ubuntu. |
| Брокер | AMQP `95.216.88.141:5673` | Порт відкритий. Клітинки `amqp` і `ws-amqp` проти Windows. |

Поза складом: ноутбук `r32`, `DESKTOP-FFU15DE`, телефони `SM-F761B` і `SM-A185F`, iPhone `iNew`. Хост `149.5.209.27` лишається тільки сервером. Окремі процеси `coap` у клітинки не входили. Другий споживач черги `json-rpc.requests` не запускався.

Команда pid `5656` не містить `sctp` і `ws-sctp`. Слухач не надрукований. `echo` на порт 9 не запускався.

Перший запуск Tab, Huawei і `Victor-Windows` віддав `parameters are not JSON`, бо лапки payload не дійшли до процесу. Ці рядки в матрицю не ввійшли. Нижче записаний повтор, де обидва payload дійшли як JSON.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-srt | PASS | PASS | PASS | PASS | PASS | PASS |
| sctp | PASS | PASS | FAIL | PASS | PASS | PASS |
| ws-sctp | PASS | PASS | FAIL | PASS | PASS | PASS |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| quic | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-quic | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-http3 | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| srt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-srt | PASS | PASS | PASS | PASS | PASS | PASS |
| sctp | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою |
| ws-sctp | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | FAIL | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Клітинки не PASS

| Транспорт | Клієнт | Сервер | Брокер | Фактичне | Очікуване |
| --- | --- | --- | --- | --- | --- |
| tls | macOS | Windows `149.5.209.27` |  | `invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Desktop | Windows `149.5.209.27` |  | `invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Victor-Windows | Windows `149.5.209.27` |  | `invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Tab | Windows `149.5.209.27` |  | `invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Huawei | Windows `149.5.209.27` |  | `invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | iPad | Windows `149.5.209.27` |  | `invalid peer certificate: UnknownIssuer`. Обидва виклики, код 124. Очікування `devicectl` зупинилось на 45 с після цього рядка, код обгортки 124. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | macOS | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Desktop | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Victor-Windows | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Tab | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Huawei | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | iPad | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 124. Очікування `devicectl` зупинилось на 45 с після цього рядка, код обгортки 124. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | macOS | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Desktop | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Victor-Windows | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Tab | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Huawei | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | iPad | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 124. Очікування `devicectl` зупинилось на 45 с після цього рядка, код обгортки 124. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | macOS | Windows `149.5.209.27` |  | `IO error: invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Desktop | Windows `149.5.209.27` |  | `IO error: invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Victor-Windows | Windows `149.5.209.27` |  | `IO error: invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Tab | Windows `149.5.209.27` |  | `IO error: invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Huawei | Windows `149.5.209.27` |  | `IO error: invalid peer certificate: UnknownIssuer`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | iPad | Windows `149.5.209.27` |  | `IO error: invalid peer certificate: UnknownIssuer`. Обидва виклики, код 124. Очікування `devicectl` зупинилось на 45 с після цього рядка, код обгортки 124. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | macOS | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Desktop | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Victor-Windows | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Tab | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Huawei | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | iPad | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 124. Очікування `devicectl` зупинилось на 45 с після цього рядка, код обгортки 124. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | macOS | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Desktop | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Victor-Windows | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Tab | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Huawei | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 1. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | iPad | Windows `149.5.209.27` |  | `invalid certificate by the local endpoint`. Обидва виклики, код 124. Очікування `devicectl` зупинилось на 45 с після цього рядка, код обгортки 124. | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Victor-Windows | Ubuntu `95.216.88.141` |  | `SCTP is not available`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | macOS | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Desktop | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Victor-Windows | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Tab | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Huawei | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | iPad | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Victor-Windows | Ubuntu `95.216.88.141` |  | `SCTP is not available`. Обидва виклики, код 1 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | macOS | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Desktop | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Victor-Windows | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Tab | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Huawei | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | iPad | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `5656` немає, слухач не надрукований. `echo` не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | Victor-Windows | Windows `149.5.209.27` |  | перший виклик код 1 `remote error -32008: Request timeout`, другий код 0 `["qa-b"]` | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |

Рядків не `PASS`: 51.

## Другий крок, який перший рядок не замінює

TLS-сім’я проти Windows із файлом `ca-win.pem` (сертифікат живого процесу). У матриці вище лишається перший виклик із `ca.pem`. На `Victor-Windows` свій `ca.pem` уже лежав у `C:\jsonrpc-qa\client`. Файл `ca-win.pem` покладений для цього повтору.

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |

iPad `udp` проти Windows у першій парі повернув обидва payload, код 0. Окремого повтору не було.

## Що бачить архітектор

Шість клієнтів дійшли до обміну: macOS, Desktop, `Victor-Windows`, Tab A11, Huawei, iPad. `DESKTOP-FFU15DE` поза складом. Пробник за старе ім’я не запускався.

`sctp` і `ws-sctp` проти Windows записані `поза клітинкою` на всіх шістьох клієнтах. Pid `5656` цих імен не має, слухач не надрукований, виклику на порт 9 не було. Проти Ubuntu ці імена є `PASS` на macOS, Desktop, Tab A11, Huawei та iPad. `Victor-Windows` на тих самих портах Ubuntu повернув `SCTP is not available`, код 1. Це `FAIL`: слухач Ubuntu є, клієнт Windows асоціацію не відкрив.

Перший захід `tls`, `quic`, `http3`, `ws-tls`, `ws-quic` і `ws-http3` проти Windows ішов із CA Ubuntu. Фактичний рядок — `UnknownIssuer` або `invalid certificate` на QUIC. Це `FAIL` матриці. Повтор із `ca-win.pem` дав `PASS` на всіх шістьох клієнтах і в матрицю першого кроку не підставлявся.

`Victor-Windows` `ws-udp` проти Windows: перший виклик код 1 `remote error -32008: Request timeout`, другий код 0 `["qa-b"]`. Клітинка `FAIL`. Окремий повтор цей рядок не замінював.

`coap`, `ws-coap`, `mqtt`, `ws-mqtt`, `amqp` і `ws-amqp` на шістьох клієнтах і обох серверах є `PASS`. Типовий MQTT 3.1.1, типовий AMQP 0-9-1, `publish` false, заголовок `RUDP` і десять імен `WSU2` новим `FAIL` не записувались.

Обидва сервери лишилися своїми pid: Ubuntu `174048`, Windows `5656`. Процеси не зупинилися. Додатковий файл парольної фрази SRT на Ubuntu після прогону знято.

# пари CA. 2026-12-16

Два сервери тримають дві різні пари. Клієнт міняє `JSON_RPC_CA` разом із сервером: проти Ubuntu файл `ca.pem` (`CN=jsonrpc-qa-ca`, `CA:TRUE`), проти Windows файл `ca-win.pem` (`CN=jsonrpc-qa-ca-windows`, `CA:TRUE`). Приватний ключ CA на клієнти не копіювався. На сервері лежить лише лист `CN=localhost`, `CA:FALSE`, SAN `DNS:localhost`, EKU serverAuth, підписаний CA цього сервера.

Ubuntu pid `174048` уже слухав свій лист. Живий процес Windows не мав `JSON_RPC_CERT` і `JSON_RPC_KEY`, тому сам випускав `CN=rcgen self signed cert`. Його зупинено і піднято знову з парою Windows. Новий pid `4356`. Окремий `coap` pid `2820` не чіпався. Слухачі TLS-сім’ї Windows тепер: `tls` `53788`, `quic` `60672`, `http3` `60673`, `ws-tls` `53792`, `ws-quic` `60674`, `ws-http3` `60675`.

Разом 72 клітинок TLS-сім’ї: 60 `PASS`, 0 `FAIL`, 12 `BLOCKED`.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tls | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| quic | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| http3 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-tls | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-quic | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | BLOCKED | PASS | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tls | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| quic | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| http3 | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-tls | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-quic | PASS | PASS | BLOCKED | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | BLOCKED | PASS | PASS | PASS |

## Клітинки не PASS

| Транспорт | Клієнт | Сервер | Брокер | Фактичне | Очікуване |
| --- | --- | --- | --- | --- | --- |
| tls | Victor-Windows | Ubuntu `95.216.88.141` |  | файл CA не ліг: SSH банер є, `scp` обривається. `echo` не зібрано. Очікуваний CA — ca.pem `CN=jsonrpc-qa-ca` | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Victor-Windows | Windows `149.5.209.27` |  | файл CA не ліг: SSH банер є, `scp` обривається. `echo` не зібрано. Очікуваний CA — ca-win.pem `CN=jsonrpc-qa-ca-windows` | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Victor-Windows | Ubuntu `95.216.88.141` |  | файл CA не ліг: SSH банер є, `scp` обривається. `echo` не зібрано. Очікуваний CA — ca.pem `CN=jsonrpc-qa-ca` | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Victor-Windows | Windows `149.5.209.27` |  | файл CA не ліг: SSH банер є, `scp` обривається. `echo` не зібрано. Очікуваний CA — ca-win.pem `CN=jsonrpc-qa-ca-windows` | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Victor-Windows | Ubuntu `95.216.88.141` |  | файл CA не ліг: SSH банер є, `scp` обривається. `echo` не зібрано. Очікуваний CA — ca.pem `CN=jsonrpc-qa-ca` | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Victor-Windows | Windows `149.5.209.27` |  | файл CA не ліг: SSH банер є, `scp` обривається. `echo` не зібрано. Очікуваний CA — ca-win.pem `CN=jsonrpc-qa-ca-windows` | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Victor-Windows | Ubuntu `95.216.88.141` |  | файл CA не ліг: SSH банер є, `scp` обривається. `echo` не зібрано. Очікуваний CA — ca.pem `CN=jsonrpc-qa-ca` | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Victor-Windows | Windows `149.5.209.27` |  | файл CA не ліг: SSH банер є, `scp` обривається. `echo` не зібрано. Очікуваний CA — ca-win.pem `CN=jsonrpc-qa-ca-windows` | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Victor-Windows | Ubuntu `95.216.88.141` |  | файл CA не ліг: SSH банер є, `scp` обривається. `echo` не зібрано. Очікуваний CA — ca.pem `CN=jsonrpc-qa-ca` | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Victor-Windows | Windows `149.5.209.27` |  | файл CA не ліг: SSH банер є, `scp` обривається. `echo` не зібрано. Очікуваний CA — ca-win.pem `CN=jsonrpc-qa-ca-windows` | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Victor-Windows | Ubuntu `95.216.88.141` |  | файл CA не ліг: SSH банер є, `scp` обривається. `echo` не зібрано. Очікуваний CA — ca.pem `CN=jsonrpc-qa-ca` | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Victor-Windows | Windows `149.5.209.27` |  | файл CA не ліг: SSH банер є, `scp` обривається. `echo` не зібрано. Очікуваний CA — ca-win.pem `CN=jsonrpc-qa-ca-windows` | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |

# Victor-Windows CA. 2026-12-16

Адреса цього пробника `10.1.0.91`. Банер `OpenSSH_for_Windows_9.5`. На `C:\jsonrpc-qa\client` покладено два CA: `ca.pem` (`CN=jsonrpc-qa-ca`, `CA:TRUE`, 566 байт) і `ca-win.pem` (`CN=jsonrpc-qa-ca-windows`, `CA:TRUE`, 1123 байти). Приватні ключі не копіювались. Проти Ubuntu клієнт читав `ca.pem`, проти Windows — `ca-win.pem`.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | Windows `Victor-Windows`, адреса цього пробника `10.1.0.91` | Банер `OpenSSH_for_Windows_9.5`. На `C:\jsonrpc-qa\client` лежать `ca.pem` (566 байт) і `ca-win.pem` (1123 байти). 24 виклики `echo` зібрані, усі з кодом 0. |
| Сервер | Ubuntu `95.216.88.141` | Pid `174048` не перезапускався. TLS-сім’я: `tls` `33351`, `quic` `33139`, `http3` `52609`, `ws-tls` `45365`, `ws-quic` `42160`, `ws-http3` `57609`. |
| Сервер | Windows `149.5.209.27` | Pid `4356`. TLS-сім’я: `tls` `53788`, `quic` `60672`, `http3` `60673`, `ws-tls` `53792`, `ws-quic` `60674`, `ws-http3` `60675`. |

Оракул: два окремі `echo`, payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло збігається з payload цього виклику.

12 клітинок: 12 `PASS`, 0 `FAIL`, 0 `BLOCKED`.

## Матриця проти Ubuntu

| Транспорт | Victor-Windows |
| --- | --- |
| tls | PASS |
| quic | PASS |
| http3 | PASS |
| ws-tls | PASS |
| ws-quic | PASS |
| ws-http3 | PASS |

## Матриця проти Windows

| Транспорт | Victor-Windows |
| --- | --- |
| tls | PASS |
| quic | PASS |
| http3 | PASS |
| ws-tls | PASS |
| ws-quic | PASS |
| ws-http3 | PASS |

Клітинок не `PASS` немає. Попередній розділ `# пари CA. 2026-12-16` лишає ті 12 рядків `BLOCKED`: тоді файл CA не ліг. Цей залік їх замінює.

# повний прогон. 2026-12-16. третє коло

Клієнт міняє `JSON_RPC_CA` разом із сервером. Проти Ubuntu файл `ca.pem` (`CN=jsonrpc-qa-ca`, `CA:TRUE`). Проти Windows файл `ca-win.pem` (`CN=jsonrpc-qa-ca-windows`, `CA:TRUE`). Приватний ключ на клієнти не копіювався. `JSON_RPC_REQUEST_TIMEOUT_MS` — `12000`. `JSON_RPC_SERVER_NAME` і `JSON_RPC_HOST` — `localhost`. `JSON_RPC_SRT_PASSPHRASE` був виставлений і в цей звіт не входить.

Оракул: два окремі процеси клієнта викликають `echo` з payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло збігається з payload цього виклику.

Разом 312 клітинок: 200 `PASS`, 0 `FAIL`, 104 `BLOCKED`, 8 `поза клітинкою`.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | macOS `MacBook-Pro`, macOS 27.2.1, `en0` `10.1.0.196` | Бінарник `target/debug/json-rpc-cli` є. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | Ubuntu Desktop `victor-ubuntu`, адреса цього пробника `10.1.0.87`, Ubuntu 26.04.1, користувач `victor` | `ssh` `jsonrpc-linux`: `DESK_CLI_OK`. Бінарник `~/JSON-RPC-pair/target/debug/json-rpc-cli`. Обидва CA на місці, 566 і 1123 байти. |
| Клієнт | Windows `Victor-Windows`, адреса цього пробника `10.1.0.91`, MAC `38:87:d5:71:5c:82` | Ім'я `Victor-Windows.local` не зібралось. ARP знайшов MAC. Один сирий банер: `SSH-2.0-OpenSSH_for_Windows_9.5`. Далі банер не відкрився: `TimeoutError`, `Connection timed out during banner exchange`. echo не зібрано. |
| Клієнт | Tab A11 `SM-X135F` | adb цей пристрій не показав. mDNS `_adb-tls-connect` показав лише `adb-RFGL91N50SP` (`SM-A185F`, поза складом). echo не зібрано. |
| Клієнт | Huawei `DRA-LX9`, USB `9FT9K20613907508` | adb `device`, model `DRA-LX9`. Бінарник `/data/local/tmp/json-rpc-cli`. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | iPad mini (A17 Pro), UDID `00008130-001A696134FA001C` | `devicectl`: `available (paired)`. Застосунок `com.mobilespace.xrnavi.XRNaviX9VB8434PD`. У `Documents` є `ca.pem` і `ca-win.pem`. |
| Сервер | Ubuntu `api.mobilespace.app`, `95.216.88.141` | Pid `174048` живий, у аргументах є `sctp` і `ws-sctp`. Слухачі ті самі: `tcp` `37067`, `udp` `33736`, `tls` `33351`, `quic` `33139`, `http1` `43583`, `http3` `52609`, `ws-tcp` `46039`, `ws-http1` `46111`, `ws-tls` `45365`, `ws-quic` `42160`, `ws-http3` `57609`, `srt`/`ws-srt` `49191`, `sctp` `52204`, `ws-sctp` `58397`, `rtp` `39141`, `rudp` `52037`, `ws-udp` `51661`, `ws-rtp` `39630`, `ws-rudp` `54431`, `coap` `58193`, `ws-coap` `51097`. |
| Сервер | Windows `149.5.209.27` | Pid `4356` живий. Імен `sctp` і `ws-sctp` у аргументах немає, слухач не надрукований. Слухачі: `tcp` `53787`, `udp` `60671`, `tls` `53788`, `quic` `60672`, `http1` `53789`, `http3` `60673`, `ws-tcp` `53790`, `ws-http1` `53791`, `ws-tls` `53792`, `ws-quic` `60674`, `ws-http3` `60675`, `srt`/`ws-srt` `60676`, `rtp` `60677`, `rudp` `60678`, `ws-udp` `60679`, `ws-rtp` `60680`, `ws-rudp` `60681`, `coap` `60682`, `ws-coap` `60683`. |
| Брокер | MQTT `95.216.88.141:1883` | Порт відкритий. Споживач клітинок Ubuntu — pid `174048`, стан `ESTAB`. |
| Брокер | MQTT `95.216.88.141:1884` | Порт відкритий. Споживач клітинок Windows — pid `4356`, стан `Established`. |
| Брокер | AMQP `95.216.88.141:5672` | Порт відкритий. Споживач клітинок Ubuntu — pid `174048`, стан `ESTAB`. |
| Брокер | AMQP `95.216.88.141:5673` | Порт відкритий. Споживач клітинок Windows — pid `4356`, стан `Established`. |

Поза складом: ноутбук `r32`, `DESKTOP-FFU15DE`, телефони `SM-F761B` і `SM-A185F`, iPhone `iNew`. Хост `149.5.209.27` лишається тільки сервером. Окремі процеси `coap` (Ubuntu pid `124549`, Windows pid `2820`) у клітинки не входили.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| udp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| tls | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| quic | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| http1 | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| http3 | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-tcp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-http1 | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-tls | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-quic | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-http3 | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| srt | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-srt | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| sctp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-sctp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| rtp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| rudp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-udp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-rtp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-rudp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| coap | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-coap | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| mqtt | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-mqtt | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| amqp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-amqp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| udp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| tls | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| quic | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| http1 | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| http3 | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-tcp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-http1 | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-tls | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-quic | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-http3 | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| srt | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-srt | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| sctp | поза клітинкою | поза клітинкою | BLOCKED | BLOCKED | поза клітинкою | поза клітинкою |
| ws-sctp | поза клітинкою | поза клітинкою | BLOCKED | BLOCKED | поза клітинкою | поза клітинкою |
| rtp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| rudp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-udp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-rtp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-rudp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| coap | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-coap | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| mqtt | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-mqtt | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| amqp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |
| ws-amqp | PASS | PASS | BLOCKED | BLOCKED | PASS | PASS |

## Клітинки не PASS

| Транспорт | Клієнт | Сервер | Брокер | Фактичне | Очікуване |
| --- | --- | --- | --- | --- | --- |
| tcp | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tcp | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tcp | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tcp | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | macOS | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Desktop | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Huawei | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | iPad | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | macOS | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Desktop | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Huawei | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | iPad | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | Victor-Windows | Ubuntu `95.216.88.141` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | Victor-Windows | Windows `149.5.209.27` |  | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | Tab | Ubuntu `95.216.88.141` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | Tab | Windows `149.5.209.27` |  | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| mqtt | Victor-Windows | Ubuntu `95.216.88.141` | 95.216.88.141:1883 | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| mqtt | Victor-Windows | Windows `149.5.209.27` | 95.216.88.141:1884 | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| mqtt | Tab | Ubuntu `95.216.88.141` | 95.216.88.141:1883 | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| mqtt | Tab | Windows `149.5.209.27` | 95.216.88.141:1884 | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-mqtt | Victor-Windows | Ubuntu `95.216.88.141` | 95.216.88.141:1883 | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-mqtt | Victor-Windows | Windows `149.5.209.27` | 95.216.88.141:1884 | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-mqtt | Tab | Ubuntu `95.216.88.141` | 95.216.88.141:1883 | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-mqtt | Tab | Windows `149.5.209.27` | 95.216.88.141:1884 | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| amqp | Victor-Windows | Ubuntu `95.216.88.141` | 95.216.88.141:5672 | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| amqp | Victor-Windows | Windows `149.5.209.27` | 95.216.88.141:5673 | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| amqp | Tab | Ubuntu `95.216.88.141` | 95.216.88.141:5672 | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| amqp | Tab | Windows `149.5.209.27` | 95.216.88.141:5673 | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-amqp | Victor-Windows | Ubuntu `95.216.88.141` | 95.216.88.141:5672 | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-amqp | Victor-Windows | Windows `149.5.209.27` | 95.216.88.141:5673 | Ім'я Victor-Windows.local не зібралось. ARP дав `10.1.0.91`, MAC `38:87:d5:71:5c:82`. Один сирий банер був `SSH-2.0-OpenSSH_for_Windows_9.5`. Наступні банери: `TimeoutError` і `Connection timed out during banner exchange`. echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-amqp | Tab | Ubuntu `95.216.88.141` | 95.216.88.141:5672 | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-amqp | Tab | Windows `149.5.209.27` | 95.216.88.141:5673 | adb не показав SM-X135F. mDNS `_adb-tls-connect` показав лише adb-RFGL91N50SP (SM-A185F, поза складом). echo не зібрано | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |

Клітинок `FAIL` немає. `Tab` і `Victor-Windows` до обміну не дійшли: їхні 104 клітинки `BLOCKED`. `sctp` і `ws-sctp` проти Windows у чотирьох клієнтів, які дійшли, записані `поза клітинкою`: pid `4356` цих імен не має і слухач не надрукований, виклику на порт 9 не було. Проти Ubuntu ці два імені є `PASS` на macOS, Desktop, Huawei та iPad.

# повний прогон. 2026-12-16. четверте коло

Клієнт міняє `JSON_RPC_CA` разом із сервером. Проти Ubuntu файл `ca.pem` (`CN=jsonrpc-qa-ca`, `CA:TRUE`). Проти Windows файл `ca-win.pem` (`CN=jsonrpc-qa-ca-windows`, `CA:TRUE`). Приватний ключ на клієнти не копіювався. `JSON_RPC_REQUEST_TIMEOUT_MS` — `12000`. `JSON_RPC_SERVER_NAME` і `JSON_RPC_HOST` — `localhost`. `JSON_RPC_SRT_PASSPHRASE` був виставлений і в цей звіт не входить.

Оракул: два окремі процеси клієнта викликають `echo` з payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло збігається з payload цього виклику.

Разом 312 клітинок: 292 `PASS`, 8 `FAIL`, 0 `BLOCKED`, 12 `поза клітинкою`. Усі шість клієнтів дійшли до обміну.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | macOS `MacBook-Pro`, macOS 27.2.1, `en0` `10.1.0.196` | Бінарник `target/debug/json-rpc-cli` запускається. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | Ubuntu Desktop `victor-ubuntu`, адреса цього пробника `10.1.0.87`, Ubuntu 26.04.1, користувач `victor` | `ssh` `jsonrpc-linux`: `DESK_CLI_OK`. Бінарник `~/JSON-RPC-pair/target/debug/json-rpc-cli`. Обидва CA на місці, 566 і 1123 байти. |
| Клієнт | Windows `Victor-Windows`, адреса цього пробника `10.1.0.91` | `Victor-Windows.local` зібралось в `10.1.0.91`. Банер `SSH-2.0-OpenSSH_for_Windows_9.5`. Оболонка: hostname `Victor-Windows`, `victor-windows\dvict`, `WIN_CLI_OK`. У прогоні `PROBE` дав CA 566 і 1123 байти, бінарник 48463872 байти. |
| Клієнт | Tab A11 `SM-X135F`, serial `R8YYB04HB4F`, адреса цього пробника `10.1.0.46:43571` | Після спарювання adb `device`, model `SM_X135F`. `TAB_OK`. Бінарник `/data/local/tmp/json-rpc-cli` 525355944 байти. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | Huawei `DRA-LX9`, USB `9FT9K20613907508` | adb `device`, model `DRA-LX9`, `HUA_CLI_OK`. Бінарник `/data/local/tmp/json-rpc-cli` 482050444 байти. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | iPad mini (A17 Pro), UDID `00008130-001A696134FA001C` | `devicectl`: `available (paired)`. Застосунок `com.mobilespace.xrnavi.XRNaviX9VB8434PD`. У `Documents` є `ca.pem` (566 байт) і `ca-win.pem`. |
| Сервер | Ubuntu `api.mobilespace.app`, `95.216.88.141` | Pid `174048` живий, у аргументах є `sctp` і `ws-sctp`. Слухачі: `tcp` `37067`, `udp` `33736`, `tls` `33351`, `quic` `33139`, `http1` `43583`, `http3` `52609`, `ws-tcp` `46039`, `ws-http1` `46111`, `ws-tls` `45365`, `ws-quic` `42160`, `ws-http3` `57609`, `srt`/`ws-srt` `49191`, `sctp` `52204`, `ws-sctp` `58397`, `rtp` `39141`, `rudp` `52037`, `ws-udp` `51661`, `ws-rtp` `39630`, `ws-rudp` `54431`, `coap` `58193`, `ws-coap` `51097`. |
| Сервер | Windows `149.5.209.27` | Pid `4356` живий. Імен `sctp` і `ws-sctp` у аргументах немає, слухач не надрукований. Слухачі: `tcp` `53787`, `udp` `60671`, `tls` `53788`, `quic` `60672`, `http1` `53789`, `http3` `60673`, `ws-tcp` `53790`, `ws-http1` `53791`, `ws-tls` `53792`, `ws-quic` `60674`, `ws-http3` `60675`, `srt`/`ws-srt` `60676`, `rtp` `60677`, `rudp` `60678`, `ws-udp` `60679`, `ws-rtp` `60680`, `ws-rudp` `60681`, `coap` `60682`, `ws-coap` `60683`. |
| Брокер | MQTT `95.216.88.141:1883` | MQTT CONNACK `20 02 00 00`. Споживач клітинок Ubuntu — pid `174048`, стан `ESTAB` на `127.0.0.1:1883`. |
| Брокер | MQTT `95.216.88.141:1884` | MQTT CONNACK `20 02 00 00`. Споживач клітинок Windows — pid `4356`, стан `Established` на `95.216.88.141:1884`. |
| Брокер | AMQP `95.216.88.141:5672` | Відповідь на заголовок AMQP 0-9-1. Споживач клітинок Ubuntu — pid `174048`, стан `ESTAB` на `127.0.0.1:5672`. |
| Брокер | AMQP `95.216.88.141:5673` | Відповідь на заголовок AMQP 0-9-1. Споживач клітинок Windows — pid `4356`, стан `Established` на `95.216.88.141:5673`. |

Поза складом: ноутбук `r32`, `DESKTOP-FFU15DE`, телефони `SM-F761B` і `SM-A185F`, iPhone `iNew`. Хост `149.5.209.27` лишається тільки сервером. Окремі процеси `coap` (Ubuntu pid `124549`, Windows pid `2820`) у клітинки не входили. До обміну не дійшов ніхто зі складу.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | FAIL | PASS | PASS | PASS |
| ws-srt | PASS | PASS | FAIL | PASS | PASS | PASS |
| sctp | PASS | PASS | FAIL | PASS | FAIL | PASS |
| ws-sctp | PASS | PASS | FAIL | PASS | PASS | PASS |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | FAIL |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | FAIL | PASS | PASS | PASS |
| ws-srt | PASS | PASS | FAIL | PASS | PASS | PASS |
| sctp | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою |
| ws-sctp | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Клітинки не PASS

| Транспорт | Клієнт | Сервер | Брокер | Фактичне | Очікуване |
| --- | --- | --- | --- | --- | --- |
| srt | Victor-Windows | Ubuntu `95.216.88.141` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | Victor-Windows | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Victor-Windows | Ubuntu `95.216.88.141` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Victor-Windows | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | macOS | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Desktop | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Victor-Windows | Ubuntu `95.216.88.141` |  | a=1:SCTP is not available b=1:SCTP is not available | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Victor-Windows | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Tab | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Huawei | Ubuntu `95.216.88.141` |  | a=1:remote error -32603: Internal error b=0:["qa-b"] | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Huawei | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | iPad | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | macOS | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Desktop | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Victor-Windows | Ubuntu `95.216.88.141` |  | a=1:SCTP is not available b=1:SCTP is not available | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Victor-Windows | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Tab | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Huawei | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | iPad | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | iPad | Ubuntu `95.216.88.141` |  | a=0:remote error -32008: Request timeout b=0:["qa-b"] | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |

`sctp` і `ws-sctp` проти Windows у всіх шести клієнтів — `поза клітинкою`: pid `4356` цих імен не має і слухач не надрукований, виклику на порт 9 не було. Проти Ubuntu `sctp` і `ws-sctp` є `PASS` на macOS, Desktop, Tab та iPad. Huawei `sctp` проти Ubuntu — `FAIL`: перший виклик `remote error -32603: Internal error`, другий повернув `["qa-b"]`. Victor-Windows проти Ubuntu на `sctp` і `ws-sctp` відповів `SCTP is not available`. `srt` і `ws-srt` на Victor-Windows проти обох серверів — `libsrt handshake failed (socket state 6)` на обох викликах; решта UDP-імен цього клієнта `PASS`. iPad `ws-rudp` проти Ubuntu: перший виклик має код 0 і тіло `remote error -32008: Request timeout`, другий повернув `["qa-b"]`.

# повний прогон. 2026-12-16. п'яте коло

Клієнт міняє `JSON_RPC_CA` разом із сервером. Проти Ubuntu файл `ca.pem` (`CN=jsonrpc-qa-ca`, `CA:TRUE`). Проти Windows файл `ca-win.pem` (`CN=jsonrpc-qa-ca-windows`, `CA:TRUE`). Приватний ключ на клієнти не копіювався. `JSON_RPC_REQUEST_TIMEOUT_MS` — `12000`. `JSON_RPC_SERVER_NAME` і `JSON_RPC_HOST` — `localhost`. `JSON_RPC_SRT_PASSPHRASE` був виставлений і в цей звіт не входить.

Оракул: два окремі процеси клієнта викликають `echo` з payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло збігається з payload цього виклику.

Разом 312 клітинок: 290 `PASS`, 10 `FAIL`, 0 `BLOCKED`, 12 `поза клітинкою`. Усі шість клієнтів дійшли до обміну.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | macOS `MacBook-Pro`, macOS 27.2.1, `en0` `192.168.0.99` | Бінарник `target/debug/json-rpc-cli` запускається. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | Ubuntu Desktop `victor-ubuntu`, адреса цього пробника `192.168.0.182` | `ssh` `jsonrpc-linux`: `DESK_CLI_OK`, `BIN_OK`. CA 566 і 1123 байти. |
| Клієнт | Windows `Victor-Windows`, адреса цього пробника `192.168.0.205` | `Victor-Windows.local` зібралось в `192.168.0.205`. Банер `SSH-2.0-OpenSSH_for_Windows_9.5`. `PROBE` дав CA 566 і 1123 байти, бінарник 48463872 байти. |
| Клієнт | Tab A11 `SM-X135F`, serial `R8YYB04HB4F` | adb `device` `adb-R8YYB04HB4F-MWBmM1._adb-tls-connect._tcp`, model `SM_X135F`. Оболонка відповіла. Бінарник 525355944 байти, `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | Huawei `DRA-LX9`, USB `9FT9K20613907508` | adb USB `device`, model `DRA_LX9`. Оболонка відповіла. Бінарник 482050444 байти, `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | iPad mini (A17 Pro), UDID `00008130-001A696134FA001C` | `devicectl`: `connected`. Застосунок `com.mobilespace.xrnavi.XRNaviX9VB8434PD` запустився і дійшов до `echo`. |
| Сервер | Ubuntu `api.mobilespace.app`, `95.216.88.141` | Pid `174048` живий, у аргументах є `sctp` і `ws-sctp`. Слухачі: `tcp` `37067`, `udp` `33736`, `tls` `33351`, `quic` `33139`, `http1` `43583`, `http3` `52609`, `ws-tcp` `46039`, `ws-http1` `46111`, `ws-tls` `45365`, `ws-quic` `42160`, `ws-http3` `57609`, `srt`/`ws-srt` `49191`, `sctp` `52204`, `ws-sctp` `58397`, `rtp` `39141`, `rudp` `52037`, `ws-udp` `51661`, `ws-rtp` `39630`, `ws-rudp` `54431`, `coap` `58193`, `ws-coap` `51097`. |
| Сервер | Windows `149.5.209.27` | Pid `4356` живий. Імен `sctp` і `ws-sctp` у аргументах немає, слухач не надрукований. Слухачі: `tcp` `53787`, `udp` `60671`, `tls` `53788`, `quic` `60672`, `http1` `53789`, `http3` `60673`, `ws-tcp` `53790`, `ws-http1` `53791`, `ws-tls` `53792`, `ws-quic` `60674`, `ws-http3` `60675`, `srt`/`ws-srt` `60676`, `rtp` `60677`, `rudp` `60678`, `ws-udp` `60679`, `ws-rtp` `60680`, `ws-rudp` `60681`, `coap` `60682`, `ws-coap` `60683`. |
| Брокер | MQTT `95.216.88.141:1883` | MQTT CONNACK `20 02 00 00`. Споживач клітинок Ubuntu — pid `174048`, стан `ESTAB` на `127.0.0.1:1883`. |
| Брокер | MQTT `95.216.88.141:1884` | MQTT CONNACK `20 02 00 00`. Споживач клітинок Windows — pid `4356`, стан `Established` на `95.216.88.141:1884`. |
| Брокер | AMQP `95.216.88.141:5672` | Відповідь на заголовок AMQP 0-9-1. Споживач клітинок Ubuntu — pid `174048`, стан `ESTAB` на `127.0.0.1:5672`. |
| Брокер | AMQP `95.216.88.141:5673` | Відповідь на заголовок AMQP 0-9-1. Споживач клітинок Windows — pid `4356`, стан `Established` на `95.216.88.141:5673`. |

Поза складом: ноутбук `r32`, `DESKTOP-FFU15DE`, телефони `SM-F761B` і `SM-A185F`, iPhone `iNew`. Хост `149.5.209.27` лишається тільки сервером. Окремі процеси `coap` (Ubuntu pid `124549`, Windows pid `2820`) у клітинки не входили. До обміну не дійшов ніхто зі складу.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | FAIL | PASS | PASS | PASS |
| ws-srt | PASS | PASS | FAIL | PASS | PASS | PASS |
| sctp | PASS | PASS | FAIL | PASS | PASS | PASS |
| ws-sctp | PASS | PASS | FAIL | FAIL | PASS | PASS |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | FAIL | PASS | FAIL | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | FAIL | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | FAIL | PASS | PASS | PASS |
| ws-srt | PASS | PASS | FAIL | PASS | PASS | PASS |
| sctp | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою |
| ws-sctp | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Клітинки не PASS

| Транспорт | Клієнт | Сервер | Брокер | Фактичне | Очікуване |
| --- | --- | --- | --- | --- | --- |
| srt | Victor-Windows | Ubuntu `95.216.88.141` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | Victor-Windows | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Victor-Windows | Ubuntu `95.216.88.141` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Victor-Windows | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | macOS | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Desktop | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Victor-Windows | Ubuntu `95.216.88.141` |  | a=1:SCTP is not available b=1:SCTP is not available | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Victor-Windows | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Tab | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Huawei | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | iPad | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | macOS | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Desktop | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Victor-Windows | Ubuntu `95.216.88.141` |  | a=1:SCTP is not available b=1:SCTP is not available | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Victor-Windows | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Tab | Ubuntu `95.216.88.141` |  | a=0:["qa-a"] b=1:remote error -32603: Internal error | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Tab | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Huawei | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | iPad | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | Desktop | Ubuntu `95.216.88.141` |  | a=0:["qa-a"] b=1:remote error -32008: Request timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | Tab | Ubuntu `95.216.88.141` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=0:["qa-b"] | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | Huawei | Ubuntu `95.216.88.141` |  | a=0:["qa-a"] b=1:remote error -32008: Request timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |

`sctp` і `ws-sctp` проти Windows у всіх шести клієнтів — `поза клітинкою`: pid `4356` цих імен не має і слухач не надрукований, виклику на порт 9 не було. Victor-Windows проти обох серверів на `srt` і `ws-srt` — `libsrt handshake failed (socket state 6)` на обох викликах. Проти Ubuntu `sctp` і `ws-sctp` на Victor-Windows — `SCTP is not available`. Tab `ws-sctp` проти Ubuntu: перший виклик повернув `["qa-a"]`, другий — `remote error -32603: Internal error`. Tab `ws-rtp` проти Ubuntu: перший виклик `request rpc.negotiate timed out after 12000 ms`, другий повернув `["qa-b"]`. Desktop `ws-rtp` проти Ubuntu: перший повернув `["qa-a"]`, другий — `remote error -32008: Request timeout`. Huawei `ws-rudp` проти Ubuntu: перший повернув `["qa-a"]`, другий — `remote error -32008: Request timeout`.

# повний прогон. 2026-12-16. шосте коло

Клієнт міняє `JSON_RPC_CA` разом із сервером. Проти Ubuntu файл `ca.pem` (`CN=jsonrpc-qa-ca`, `CA:TRUE`). Проти Windows файл `ca-win.pem` (`CN=jsonrpc-qa-ca-windows`, `CA:TRUE`). Приватний ключ на клієнти не копіювався. `JSON_RPC_REQUEST_TIMEOUT_MS` — `12000`. `JSON_RPC_SERVER_NAME` і `JSON_RPC_HOST` — `localhost`. `JSON_RPC_SRT_PASSPHRASE` був виставлений і в цей звіт не входить. На Victor-Windows фраза береться після префікса цілком, без зрізу двох символів.

Оракул: два окремі процеси клієнта викликають `echo` з payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло збігається з payload цього виклику.

Разом 312 клітинок: 298 `PASS`, 2 `FAIL`, 0 `BLOCKED`, 12 `поза клітинкою`. Усі шість клієнтів дійшли до обміну.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | macOS `MacBook-Pro`, macOS 27.2.1, `en0` `192.168.0.99` | Бінарник `target/debug/json-rpc-cli` запускається. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | Ubuntu Desktop `victor-ubuntu`, адреса цього пробника `192.168.0.182` | `ssh` `jsonrpc-linux`: `DESK_CLI_OK`, `BIN_OK`. |
| Клієнт | Windows `Victor-Windows`, адреса цього пробника `192.168.0.205` | `Victor-Windows.local` зібралось в `192.168.0.205`. Банер `SSH-2.0-OpenSSH_for_Windows_9.5`. `PROBE` дав CA 566 і 1123 байти, бінарник 48463872 байти. |
| Клієнт | Tab A11 `SM-X135F`, serial `R8YYB04HB4F` | adb `device`, `TAB_OK`. Бінарник 525355944 байти, `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | Huawei `DRA-LX9`, USB `9FT9K20613907508` | adb USB `device`, model `DRA_LX9`, `HUA_OK`. Бінарник 482050444 байти, `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | iPad mini (A17 Pro), UDID `00008130-001A696134FA001C` | `devicectl`: `available (paired)`. Застосунок дійшов до `echo`. |
| Сервер | Ubuntu `api.mobilespace.app`, `95.216.88.141` | Pid `174048` живий, у аргументах є `sctp` і `ws-sctp`. Слухачі: `tcp` `37067`, `udp` `33736`, `tls` `33351`, `quic` `33139`, `http1` `43583`, `http3` `52609`, `ws-tcp` `46039`, `ws-http1` `46111`, `ws-tls` `45365`, `ws-quic` `42160`, `ws-http3` `57609`, `srt`/`ws-srt` `49191`, `sctp` `52204`, `ws-sctp` `58397`, `rtp` `39141`, `rudp` `52037`, `ws-udp` `51661`, `ws-rtp` `39630`, `ws-rudp` `54431`, `coap` `58193`, `ws-coap` `51097`. |
| Сервер | Windows `149.5.209.27` | Pid `4356` живий. Імен `sctp` і `ws-sctp` у аргументах немає, слухач не надрукований. Слухачі: `tcp` `53787`, `udp` `60671`, `tls` `53788`, `quic` `60672`, `http1` `53789`, `http3` `60673`, `ws-tcp` `53790`, `ws-http1` `53791`, `ws-tls` `53792`, `ws-quic` `60674`, `ws-http3` `60675`, `srt`/`ws-srt` `60676`, `rtp` `60677`, `rudp` `60678`, `ws-udp` `60679`, `ws-rtp` `60680`, `ws-rudp` `60681`, `coap` `60682`, `ws-coap` `60683`. |
| Брокер | MQTT `95.216.88.141:1883` | MQTT CONNACK `20 02 00 00`. Споживач клітинок Ubuntu — pid `174048`, стан `ESTAB` на `127.0.0.1:1883`. |
| Брокер | MQTT `95.216.88.141:1884` | MQTT CONNACK `20 02 00 00`. Споживач клітинок Windows — pid `4356`, стан `Established` на `95.216.88.141:1884`. |
| Брокер | AMQP `95.216.88.141:5672` | Відповідь на заголовок AMQP 0-9-1. Споживач клітинок Ubuntu — pid `174048`, стан `ESTAB` на `127.0.0.1:5672`. |
| Брокер | AMQP `95.216.88.141:5673` | Відповідь на заголовок AMQP 0-9-1. Споживач клітинок Windows — pid `4356`, стан `Established` на `95.216.88.141:5673`. |

Поза складом: ноутбук `r32`, `DESKTOP-FFU15DE`, телефони `SM-F761B` і `SM-A185F`, iPhone `iNew`. Хост `149.5.209.27` лишається тільки сервером. Окремі процеси `coap` (Ubuntu pid `124549`, Windows pid `2820`) у клітинки не входили. До обміну не дійшов ніхто зі складу.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-srt | PASS | PASS | PASS | PASS | PASS | PASS |
| sctp | PASS | PASS | FAIL | PASS | PASS | PASS |
| ws-sctp | PASS | PASS | FAIL | PASS | PASS | PASS |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-srt | PASS | PASS | PASS | PASS | PASS | PASS |
| sctp | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою |
| ws-sctp | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Клітинки не PASS

| Транспорт | Клієнт | Сервер | Брокер | Фактичне | Очікуване |
| --- | --- | --- | --- | --- | --- |
| sctp | macOS | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Desktop | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Victor-Windows | Ubuntu `95.216.88.141` |  | a=1:SCTP is not available b=1:SCTP is not available | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Victor-Windows | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Tab | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Huawei | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | iPad | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | macOS | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Desktop | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Victor-Windows | Ubuntu `95.216.88.141` |  | a=1:SCTP is not available b=1:SCTP is not available | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Victor-Windows | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Tab | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Huawei | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | iPad | Windows `149.5.209.27` |  | імен `sctp` і `ws-sctp` у аргументах pid `4356` немає, слухач не надрукований. echo не запускався | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |

`srt` і `ws-srt` на Victor-Windows проти обох серверів у цьому колі `PASS`. `sctp` і `ws-sctp` проти Windows у всіх шести клієнтів — `поза клітинкою`: pid `4356` цих імен не має і слухач не надрукований, виклику на порт 9 не було. Проти Ubuntu ці два імені на Victor-Windows — `FAIL`: `SCTP is not available` на обох викликах. На macOS, Desktop, Tab, Huawei та iPad проти Ubuntu вони `PASS`.

# повний прогон. 2026-12-17

Клієнт міняє `JSON_RPC_CA` разом із сервером. Проти Ubuntu файл `ca.pem` (`CN=jsonrpc-qa-ca`, `CA:TRUE`). Проти Windows файл `ca-win.pem` (`CN=jsonrpc-qa-ca-windows`, `CA:TRUE`). Приватний ключ на клієнти не копіювався. `JSON_RPC_REQUEST_TIMEOUT_MS` — `12000`. `JSON_RPC_SERVER_NAME` і `JSON_RPC_HOST` — `localhost`. `JSON_RPC_SRT_PASSPHRASE` був виставлений цілком, без зрізу двох символів, і в цей звіт не входить.

Оракул: два окремі процеси клієнта викликають `echo` з payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло збігається з payload цього виклику.

Разом 312 клітинок: 177 `PASS`, 135 `FAIL`, 0 `BLOCKED`, 0 `поза клітинкою`. Усі шість клієнтів дійшли до обміну.

Victor-Windows і сервер Windows зібрані з `origin` `2306c61bf4c382198dd8dca47a5ee60eddcc2ddc`. Інші клієнти і сервер Ubuntu лишились на бінарнику шостого кола. Сесія SSH Victor-Windows обірвалась після `ws-http1` проти Windows. Решта 18 імен проти Windows — перший виклик окремої сесії, не заміна вже записаного рядка.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | macOS `MacBook-Pro`, macOS 27.2.1, `en0` `192.168.0.99` | Бінарник `target/debug/json-rpc-cli` 131274960 байт. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | Ubuntu Desktop `victor-ubuntu`, адреса цього пробника `192.168.0.182` | `ssh` `jsonrpc-linux`: `DESK_OK`. Бінарник 482556496 байт. Каталог не є git-репозиторієм, коміт не зчитаний. |
| Клієнт | Windows `Victor-Windows`, адреса цього пробника `192.168.0.205` | Банер `SSH-2.0-OpenSSH_for_Windows_9.5`. Коміт `2306c61bf4c382198dd8dca47a5ee60eddcc2ddc`, бінарник 50193408 байт. `PROBE` дав CA 566 і 1123 байти. |
| Клієнт | Tab A11 `SM-X135F`, serial `R8YYB04HB4F` | adb `device`, `OK`. Бінарник 525355944 байти, `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | Huawei `DRA-LX9`, USB `9FT9K20613907508` | adb USB `device`, model `DRA_LX9`, `OK`. Бінарник 482050444 байти, `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | iPad mini (A17 Pro), UDID `00008130-001A696134FA001C` | `devicectl`: `available (paired)`. Застосунок дійшов до `echo`. |
| Сервер | Ubuntu `api.mobilespace.app`, `95.216.88.141` | Pid `174048` живий, бінарник 499124096 байт. Слухачі: `tcp` `37067`, `udp` `33736`, `tls` `33351`, `quic` `33139`, `http1` `43583`, `http3` `52609`, `ws-tcp` `46039`, `ws-http1` `46111`, `ws-tls` `45365`, `ws-quic` `42160`, `ws-http3` `57609`, `srt`/`ws-srt` `49191`, `sctp` `52204`, `ws-sctp` `58397`, `rtp` `39141`, `rudp` `52037`, `ws-udp` `51661`, `ws-rtp` `39630`, `ws-rudp` `54431`, `coap` `58193`, `ws-coap` `51097`. |
| Сервер | Windows `149.5.209.27` | Коміт `2306c61bf4c382198dd8dca47a5ee60eddcc2ddc`, бінарник 50216448 байт. Pid `2604` живий, у аргументах є `sctp` і `ws-sctp`. Слухачі: `tcp` `54144`, `udp` `55199`, `tls` `54145`, `quic` `55200`, `http1` `54146`, `http3` `55201`, `ws-tcp` `54147`, `ws-http1` `54148`, `ws-tls` `54149`, `ws-quic` `55202`, `ws-http3` `55203`, `srt`/`ws-srt` `55204`, `rtp` `55205`, `rudp` `55206`, `ws-udp` `55207`, `ws-rtp` `55208`, `ws-rudp` `55209`, `coap` `55210`, `ws-coap` `55211`, `sctp` `55212`, `ws-sctp` `55213`. TCP з macOS на `54144`, `54145`, `55204` і `55212` — `TimeoutError`. |
| Брокер | MQTT `95.216.88.141:1883` | MQTT CONNACK `20 02 00 00`. Споживач клітинок Ubuntu — pid `174048`. |
| Брокер | MQTT `95.216.88.141:1884` | MQTT CONNACK `20 02 00 00`. Споживач клітинок Windows — pid `2604`, стан `Established` на `95.216.88.141:1884`. |
| Брокер | AMQP `95.216.88.141:5672` | Відповідь на заголовок AMQP 0-9-1. Споживач клітинок Ubuntu — pid `174048`. |
| Брокер | AMQP `95.216.88.141:5673` | Відповідь на заголовок AMQP 0-9-1. Споживач клітинок Windows — pid `2604`, стан `Established` на `95.216.88.141:5673`. |

Поза складом: ноутбук `r32`, `DESKTOP-FFU15DE`, телефони `SM-F761B` і `SM-A185F`, iPhone `iNew`. Хост `149.5.209.27` лишається тільки сервером. Окремий процес `coap` Windows pid `2820` у клітинки не входив. Порт 9 не набирався.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | FAIL |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | PASS | PASS | FAIL | PASS |
| ws-srt | PASS | PASS | PASS | PASS | FAIL | PASS |
| sctp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-sctp | PASS | PASS | PASS | PASS | PASS | PASS |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| udp | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| tls | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| quic | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| http1 | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| http3 | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-tcp | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-http1 | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-tls | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-quic | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-http3 | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| srt | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-srt | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| sctp | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-sctp | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| rtp | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| rudp | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-udp | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-rtp | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-rudp | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| coap | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-coap | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Клітинки не `PASS`

| Транспорт | Клієнт | Сервер | Брокер | Фактичне | Очікуване |
| --- | --- | --- | --- | --- | --- |
| tcp | iPad | Ubuntu `95.216.88.141` |  | a=1:NSDescription = Connection reset by peer b=0:["qa-b"] | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tcp | macOS | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tcp | Desktop | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tcp | Victor-Windows | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tcp | Tab | Windows `149.5.209.27` |  | a=124:adb timeout b=124:adb timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tcp | Huawei | Windows `149.5.209.27` |  | a=1:Connection timed out (os error 110) b=1:Connection timed out (os error 110) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tcp | iPad | Windows `149.5.209.27` |  | a=124:nw state 2 code 0 b=1:XPCConnectionDescription = <RemoteXPCPeerConnection 0x7a84448060> { <remote connection: 0x7a84e00f00> { type = preconnected, state = canceled, remote service name = (null), server mode = 0, protocol version number = 1, protocol feature flags = 0x6, local service version = 0, remote service version = 0, traffic class = 0, (root, reply) helo received = (1, 1), next msg id | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | macOS | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | Desktop | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | Victor-Windows | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | Tab | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | Huawei | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| udp | iPad | Windows `149.5.209.27` |  | a=1:XPCConnectionDescription = <RemoteXPCPeerConnection 0x7700c80ae0> { <remote connection: 0x7700dc8f00> { type = preconnected, state = canceled, remote service name = (null), server mode = 0, protocol version number = 1, protocol feature flags = 0x6, local service version = 0, remote service version = 0, traffic class = 0, (root, reply) helo received = (1, 1), next msg id = 3, first msg id = 1, | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | macOS | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Desktop | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Victor-Windows | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Tab | Windows `149.5.209.27` |  | a=124:adb timeout b=124:adb timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | Huawei | Windows `149.5.209.27` |  | a=1:Connection timed out (os error 110) b=1:Connection timed out (os error 110) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| tls | iPad | Windows `149.5.209.27` |  | a=124:nw state 2 code 0 b=124:nw state 2 code 0 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | macOS | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Desktop | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Victor-Windows | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Tab | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | Huawei | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| quic | iPad | Windows `149.5.209.27` |  | a=124:The connection was closed because the handshake took longer than the max handshake duration of 10s b=124:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | macOS | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | Desktop | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | Victor-Windows | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | Tab | Windows `149.5.209.27` |  | a=124:adb timeout b=124:adb timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | Huawei | Windows `149.5.209.27` |  | a=1:Connection timed out (os error 110) b=1:Connection timed out (os error 110) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http1 | iPad | Windows `149.5.209.27` |  | a=124:nw state 2 code 0 b=124:nw state 2 code 0 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | macOS | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Desktop | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Victor-Windows | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Tab | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | Huawei | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| http3 | iPad | Windows `149.5.209.27` |  | a=124:The connection was closed because the handshake took longer than the max handshake duration of 10s b=124:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | macOS | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | Desktop | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | Victor-Windows | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | Tab | Windows `149.5.209.27` |  | a=124:adb timeout b=124:adb timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | Huawei | Windows `149.5.209.27` |  | a=1:Connection timed out (os error 110) b=1:Connection timed out (os error 110) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tcp | iPad | Windows `149.5.209.27` |  | a=124:nw state 2 code 0 b=124:nw state 2 code 0 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | macOS | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | Desktop | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | Victor-Windows | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | Tab | Windows `149.5.209.27` |  | a=124:adb timeout b=124:adb timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | Huawei | Windows `149.5.209.27` |  | a=1:Connection timed out (os error 110) b=1:Connection timed out (os error 110) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http1 | iPad | Windows `149.5.209.27` |  | a=124:nw state 2 code 0 b=124:nw state 2 code 0 | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | macOS | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Desktop | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Victor-Windows | Windows `149.5.209.27` |  | a=124:client timeout b=124:client timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Tab | Windows `149.5.209.27` |  | a=124:adb timeout b=124:adb timeout | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | Huawei | Windows `149.5.209.27` |  | a=1:Connection timed out (os error 110) b=1:Connection timed out (os error 110) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-tls | iPad | Windows `149.5.209.27` |  | a=1:XPCConnectionDescription = <RemoteXPCPeerConnection 0x7b588f0120> { <remote connection: 0x7b58da0dc0> { type = preconnected, state = canceled, remote service name = (null), server mode = 0, protocol version number = 1, protocol feature flags = 0x6, local service version = 0, remote service version = 0, traffic class = 0, (root, reply) helo received = (1, 1), next msg id = 3, first msg id = 1, | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | macOS | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Desktop | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Victor-Windows | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Tab | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | Huawei | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-quic | iPad | Windows `149.5.209.27` |  | a=124:The connection was closed because the handshake took longer than the max handshake duration of 10s b=124:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | macOS | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Desktop | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Victor-Windows | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Tab | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | Huawei | Windows `149.5.209.27` |  | a=1:The connection was closed because the handshake took longer than the max handshake duration of 10s b=1:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-http3 | iPad | Windows `149.5.209.27` |  | a=124:The connection was closed because the handshake took longer than the max handshake duration of 10s b=124:The connection was closed because the handshake took longer than the max handshake duration of 10s | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | Huawei | Ubuntu `95.216.88.141` |  | a=1:remote error -32008: Request timeout b=0:["qa-b"] | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | macOS | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | Desktop | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | Victor-Windows | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | Tab | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | Huawei | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| srt | iPad | Windows `149.5.209.27` |  | a=124:libsrt handshake failed (socket state 6) b=124:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Huawei | Ubuntu `95.216.88.141` |  | a=1:remote error -32008: Request timeout b=0:["qa-b"] | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | macOS | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Desktop | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Victor-Windows | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Tab | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Huawei | Windows `149.5.209.27` |  | a=1:libsrt handshake failed (socket state 6) b=1:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | iPad | Windows `149.5.209.27` |  | a=124:libsrt handshake failed (socket state 6) b=124:libsrt handshake failed (socket state 6) | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | macOS | Windows `149.5.209.27` |  | a=1:SCTP association was not established b=1:SCTP association was not established | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Desktop | Windows `149.5.209.27` |  | a=1:SCTP connect timed out after 12000ms b=1:SCTP connect timed out after 12000ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Victor-Windows | Windows `149.5.209.27` |  | a=1:SCTP association was not established b=1:SCTP association was not established | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Tab | Windows `149.5.209.27` |  | a=1:SCTP association was not established b=1:SCTP association was not established | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Huawei | Windows `149.5.209.27` |  | a=1:SCTP association was not established b=1:SCTP association was not established | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | iPad | Windows `149.5.209.27` |  | a=124:SCTP association was not established b=124:SCTP association was not established | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | macOS | Windows `149.5.209.27` |  | a=1:SCTP association was not established b=1:SCTP association was not established | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Desktop | Windows `149.5.209.27` |  | a=1:SCTP connect timed out after 12000ms b=1:SCTP connect timed out after 12000ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Victor-Windows | Windows `149.5.209.27` |  | a=1:SCTP association was not established b=1:SCTP association was not established | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Tab | Windows `149.5.209.27` |  | a=1:SCTP association was not established b=1:SCTP association was not established | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Huawei | Windows `149.5.209.27` |  | a=1:SCTP association was not established b=1:SCTP association was not established | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | iPad | Windows `149.5.209.27` |  | a=124:SCTP association was not established b=124:SCTP association was not established | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | macOS | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | Desktop | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | Victor-Windows | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | Tab | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | Huawei | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rtp | iPad | Windows `149.5.209.27` |  | a=124:request `rpc.negotiate` timed out after 12000 ms b=124:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | macOS | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | Desktop | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | Victor-Windows | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | Tab | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | Huawei | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| rudp | iPad | Windows `149.5.209.27` |  | a=1:The operation couldn’t be completed. Device error (NSPOSIXErrorDomain error 83 (0x53)) b=124:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | macOS | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | Desktop | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | Victor-Windows | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | Tab | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | Huawei | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-udp | iPad | Windows `149.5.209.27` |  | a=124:request `rpc.negotiate` timed out after 12000 ms b=124:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | macOS | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | Desktop | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | Victor-Windows | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | Tab | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | Huawei | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rtp | iPad | Windows `149.5.209.27` |  | a=124:request `rpc.negotiate` timed out after 12000 ms b=124:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | macOS | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | Desktop | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | Victor-Windows | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | Tab | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | Huawei | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-rudp | iPad | Windows `149.5.209.27` |  | a=124:request `rpc.negotiate` timed out after 12000 ms b=124:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | macOS | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | Desktop | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | Victor-Windows | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | Tab | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | Huawei | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| coap | iPad | Windows `149.5.209.27` |  | a=124:request `rpc.negotiate` timed out after 12000 ms b=124:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | macOS | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | Desktop | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | Victor-Windows | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | Tab | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | Huawei | Windows `149.5.209.27` |  | a=1:request `rpc.negotiate` timed out after 12000 ms b=1:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-coap | iPad | Windows `149.5.209.27` |  | a=124:request `rpc.negotiate` timed out after 12000 ms b=124:request `rpc.negotiate` timed out after 12000 ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |

`sctp` і `ws-sctp` Victor-Windows проти Ubuntu — `PASS`: обидва виклики повернули свій payload, рядка `SCTP is not available` немає. Проти Windows ці імена викликались. Слухач надрукований, порт 9 не набирався. Усі сокетні клітинки проти Windows — `FAIL`. Чотири брокерні імена проти Windows — `PASS` у всіх шести клієнтів. Проти Ubuntu три `FAIL`: iPad `tcp` (перший виклик `Connection reset by peer`, другий `PASS` не замінює рядок), Huawei `srt` і `ws-srt` (перший виклик `Request timeout`, другий повернув `["qa-b"]`).

# Вхід сервера Windows і три клітинки Ubuntu. 2026-12-17

Клієнт міняє `JSON_RPC_CA` разом із сервером. Три клітинки проти Ubuntu йдуть з `ca.pem`. Матриця Windows іде з `ca-win.pem` з першого виклику. Приватний ключ на клієнти не копіювався. `JSON_RPC_REQUEST_TIMEOUT_MS` — `12000`. `JSON_RPC_SERVER_NAME` і `JSON_RPC_HOST` — `localhost`. `JSON_RPC_SRT_PASSPHRASE` у звіт не входить.

Оракул: два окремі процеси клієнта викликають `echo` з payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло збігається з payload цього виклику. Перший виклик лишається в таблиці.

Разом 159 клітинок: 155 `PASS`, 4 `FAIL`, 0 `BLOCKED`, 0 `поза клітинкою`. Усі шість клієнтів дійшли до обміну. Сервер Ubuntu не перезапускався. Решта клітинок проти Ubuntu з кола `# повний прогон. 2026-12-17` не переганялась.

Процес Windows кола 2026-12-17, pid `2604`, зупинений. Новий процес — той самий бінарник коміту `2306c61bf4c382198dd8dca47a5ee60eddcc2ddc`, 50216448 байт. `JSON_RPC_BIND` — `149.5.209.27`. У аргументах є `sctp` і `ws-sctp`. Порт 9 не набирався.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | macOS, 27.2.1, `en0` `10.1.0.196` | Бінарник 131274960 байт. Запуск надрукував `transport is missing`. |
| Клієнт | Ubuntu Desktop `victor-ubuntu`, адреса цього пробника `10.1.0.87` | `DESK_OK`. Бінарник 482556496 байт. Запуск надрукував `transport is missing`. |
| Клієнт | Windows `Victor-Windows`, адреса цього пробника `10.1.0.91` | SSH код 0. `PROBE VICTOR-WINDOWS 566 1123 50193408`. |
| Клієнт | Tab A11 `SM-X135F`, serial `R8YYB04HB4F` | adb `device`, оболонка `OK`. Бінарник 525355944 байти. |
| Клієнт | Huawei `DRA-LX9`, USB `9FT9K20613907508` | adb `device`, оболонка `OK`. Бінарник 482050444 байти. |
| Клієнт | iPad mini (A17 Pro), UDID `00008130-001A696134FA001C` | `devicectl`: `available (paired)`. Застосунок дійшов до `echo`. |
| Сервер | Ubuntu `api.mobilespace.app`, `95.216.88.141` | `UBUNTU_OK`. Pid `174048` живий, 21 слухач. Процес не перезапускався. |
| Сервер | Windows `149.5.209.27` | Коміт `2306c61bf4c382198dd8dca47a5ee60eddcc2ddc`, бінарник 50216448 байт. Pid `2588`, у аргументах є `sctp`. Повний рядок `tcp 149.5.209.27:54971`. TCP з macOS на цю адресу і порт: `CONNECTED`. |
| Брокер | MQTT `95.216.88.141:1883` | CONNACK `20020000`. У ці клітинки не входив: матриця Ubuntu, крім трьох названих, не переганялась. |
| Брокер | MQTT `95.216.88.141:1884` | CONNACK `20020000`. Споживач клітинок Windows — pid `2588`. |
| Брокер | AMQP `95.216.88.141:5672` | `0100000000020d00`. У ці клітинки не входив. |
| Брокер | AMQP `95.216.88.141:5673` | `0100000000021000`. Споживач клітинок Windows — pid `2588`. |

Поза складом: ноутбук `r32`, `DESKTOP-FFU15DE`, телефони `SM-F761B` і `SM-A185F`, iPhone `iNew`. Хост `149.5.209.27` лишається тільки сервером.

## Матриця проти Windows

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | FAIL | PASS | PASS | PASS |
| ws-srt | PASS | PASS | FAIL | PASS | PASS | PASS |
| sctp | PASS | FAIL | PASS | PASS | PASS | PASS |
| ws-sctp | PASS | FAIL | PASS | PASS | PASS | PASS |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Три клітинки проти Ubuntu

| Транспорт | Клієнт | Сервер | Вердикт |
| --- | --- | --- | --- |
| tcp | iPad | Ubuntu `95.216.88.141` | PASS |
| srt | Huawei | Ubuntu `95.216.88.141` | PASS |
| ws-srt | Huawei | Ubuntu `95.216.88.141` | PASS |

## Клітинки не `PASS`

| Транспорт | Клієнт | Сервер | Брокер | Фактичне | Очікуване |
| --- | --- | --- | --- | --- | --- |
| srt | Victor-Windows | Windows `149.5.209.27` |  | a=1:SRT passphrase must be 10 to 79 bytes and contain no NUL b=1:SRT passphrase must be 10 to 79 bytes and contain no NUL | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-srt | Victor-Windows | Windows `149.5.209.27` |  | a=1:SRT passphrase must be 10 to 79 bytes and contain no NUL b=1:SRT passphrase must be 10 to 79 bytes and contain no NUL | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| sctp | Desktop | Windows `149.5.209.27` |  | a=1:SCTP connect timed out after 12000ms b=1:SCTP connect timed out after 12000ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Desktop | Windows `149.5.209.27` |  | a=1:SCTP connect timed out after 12000ms b=1:SCTP connect timed out after 12000ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |

Три клітинки проти Ubuntu — `PASS`. П’ять клієнтів на `srt` і `ws-srt` проти цього процесу Windows — `PASS`. Два виклики Victor-Windows надрукували перевірку довжини фрази; той самий текст клієнт друкує, коли `JSON_RPC_SRT_PASSPHRASE` порожня. `sctp` і `ws-sctp` проти Windows — `PASS` у п’яти клієнтів. Desktop на обох іменах вичерпав `12000` мс. Перший виклик лишається. Порт 9 не набирався.

# Чотири клітинки після входу Windows. 2026-12-17

Переганялись лише чотири клітинки розділу `# Вхід сервера Windows і три клітинки Ubuntu. 2026-12-17`. Три клітинки проти Ubuntu і решта зеленої матриці не переганялись. Новий бінарник не збирався. `JSON_RPC_BIND` не змінювався. `tools/full-server.sh` не редагувався. Порт 9 не набирався. `JSON_RPC_CA` — `ca-win.pem`. `JSON_RPC_REQUEST_TIMEOUT_MS` — `12000`. Значення `JSON_RPC_SRT_PASSPHRASE` у звіт не входить.

Оракул: два окремі процеси, payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло цього виклику. Перший виклик лишається.

Разом 4 клітинки: 2 `PASS`, 2 `FAIL`, 0 `BLOCKED`.

Процес Windows, який надрукував публічний рядок `tcp`, лишився. Повний рядок: `tcp 149.5.209.27:54971`. TCP з macOS перед викликами: `TCP_PROBE CONNECTED ('149.5.209.27', 54971)`. З того самого журналу: `srt 149.5.209.27:52351`, `sctp 149.5.209.27:52359`, `ws-sctp 149.5.209.27:52360`.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | Victor-Windows, адреса цього пробника `10.1.0.91` | SSH код 0. `PROBE VICTOR-WINDOWS 566 1123 50193408`. Перед `echo` скрипт надрукував `PHRASE_LEN 12` і вийшов у виклики лише після цього. |
| Клієнт | Ubuntu Desktop `victor-ubuntu`, адреса цього пробника `10.1.0.87` | `DESK_OK`. Бінарник 482556496 байт. `BIND_REJECT_NO`: рядок `JSON_RPC_SCTP_BIND_REJECT` у бінарнику відсутній. `ca-win.pem` 1123 байти. У виклику змінна все одно була задана: `DESK_ENV 1`. |
| Сервер | Windows `149.5.209.27` | `tcp 149.5.209.27:54971`. `TCP_PROBE CONNECTED ('149.5.209.27', 54971)`. |

Поза цими чотирма клітинками: macOS, Tab A11, Huawei, iPad, сервер Ubuntu, брокери. Ноутбук `r32`, `DESKTOP-FFU15DE`, телефони `SM-F761B` і `SM-A185F`, iPhone `iNew` лишаються поза складом.

## Чотири клітинки

| Транспорт | Клієнт | Сервер | Вердикт |
| --- | --- | --- | --- |
| srt | Victor-Windows | Windows `149.5.209.27:52351` | PASS |
| ws-srt | Victor-Windows | Windows `149.5.209.27:52351` | PASS |
| sctp | Desktop | Windows `149.5.209.27:52359` | FAIL |
| ws-sctp | Desktop | Windows `149.5.209.27:52360` | FAIL |

## Клітинки не `PASS`

| Транспорт | Клієнт | Сервер | Брокер | Фактичне | Очікуване |
| --- | --- | --- | --- | --- | --- |
| sctp | Desktop | Windows `149.5.209.27` |  | a=1:SCTP connect timed out after 12000ms b=1:SCTP connect timed out after 12000ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |
| ws-sctp | Desktop | Windows `149.5.209.27` |  | a=1:SCTP connect timed out after 12000ms b=1:SCTP connect timed out after 12000ms | код 0 і `["qa-a"]`, потім код 0 і `["qa-b"]` |

`srt` і `ws-srt` на Victor-Windows — `PASS`. Фраза в сесії мала довжину 12 і була задана на процесі клієнта. `sctp` і `ws-sctp` на Desktop вичерпали `12000` мс при `JSON_RPC_SCTP_BIND_REJECT=1`. Живий бінарник цього рядка не містить, тож гілка UDP SCTP цим викликом не вмикалась. Перший виклик лишається. Черга кодера не відкривалась.

# Дві клітинки sctp з бінарника поточного origin. 2026-12-17

Переганялись лише `sctp` і `ws-sctp` клієнта Ubuntu Desktop проти Windows. Решта матриці не переганялась. Сервер Windows не збирався. `JSON_RPC_BIND` не змінювався. Порт 9 не набирався. `JSON_RPC_CA` — `ca-win.pem`. `JSON_RPC_REQUEST_TIMEOUT_MS` — `12000`. У середовищі процесу клієнта задано `JSON_RPC_SCTP_BIND_REJECT`.

Оракул: два окремі процеси, payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло цього виклику. Перший виклик лишається.

Разом 2 клітинки: 2 `PASS`, 0 `FAIL`, 0 `BLOCKED`.

Клієнт зібраний на Desktop з `origin/main`. Коміт `dbcbcb0dadf0df8398a834bc501ff9bd4d3ec792`. Файл `/home/victor/json-rpc-origin/target/debug/json-rpc-cli`, 500129760 байт. Перед `echo` у файлі є рядок `JSON_RPC_SCTP_BIND_REJECT` (`BIND_REJECT_YES`). Файл на 482556496 байт не викликався. Для збірки на хості поставлено `cmake` 4.2.3.

Процес Windows лишився. Повний рядок: `tcp 149.5.209.27:54971`. TCP з macOS перед викликами: `TCP_PROBE CONNECTED ('149.5.209.27', 54971)`. Порти цього процесу: `sctp 149.5.209.27:52359`, `ws-sctp 149.5.209.27:52360`.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | Ubuntu Desktop `victor-ubuntu`, адреса цього пробника `10.1.0.87` | `DESK_OK`. `HEAD dbcbcb0dadf0df8398a834bc501ff9bd4d3ec792`. Бінарник 500129760 байт. `BIND_REJECT_YES`. `ca-win.pem` 1123 байти. У виклику `DESK_ENV 1`. |
| Сервер | Windows `149.5.209.27` | `tcp 149.5.209.27:54971`. `TCP_PROBE CONNECTED ('149.5.209.27', 54971)`. |

## Дві клітинки

| Транспорт | Клієнт | Сервер | Вердикт |
| --- | --- | --- | --- |
| sctp | Desktop | Windows `149.5.209.27:52359` | PASS |
| ws-sctp | Desktop | Windows `149.5.209.27:52360` | PASS |

Клітинок не `PASS` немає. Обидва імені пройшли з бінарника, у якому є `JSON_RPC_SCTP_BIND_REJECT`. Черга кодера не відкривалась.

# повний прогон. 9f759c76e1eefe389fa3e7a15301b0046c5cd033

Шість клієнтів і обидва сервери зібрані з поточного `origin/main`. `git merge-base --is-ancestor 292b076699a07ef4518379e6a5fcef68043986ae HEAD` на зібраних деревах вийшов з кодом 0. `JSON_RPC_SCTP_BIND_REJECT` і `JSON_RPC_SCTP_CRATE_PATH` у середовищі клієнтів не було. `JSON_RPC_REQUEST_TIMEOUT_MS` — `12000`. `JSON_RPC_SERVER_NAME` і `JSON_RPC_HOST` — `localhost`. `JSON_RPC_CA` проти Ubuntu — `ca.pem`, проти Windows — `ca-win.pem`. Довжина фрази SRT після зрізу префікса — 12. Сама фраза в звіт не входить. Порт 9 не набирався.

Оракул: два окремі процеси, payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло збігається з payload цього виклику. Перший виклик лишається.

Разом 312 клітинок: 310 `PASS`, 2 `FAIL`, 0 `BLOCKED`, 0 `поза клітинкою`.

Перший процес Windows віддав листочок з видавцем `CN=jsonrpc-qa-ca`. `ca-win.pem` його не приймав. Той процес зупинено, у звіт його клітинки не входять. Зарахований процес піднято з `win-cert.pem`: видавець `CN=jsonrpc-qa-ca-windows`, перевірка ланцюжка пройшла. Перед `echo` macOS відкрив TCP на надрукований рядок.

Сесія SSH Victor-Windows двічі обірвалась уже після старту клієнта. Недобіглі імена добрано тією самою збіркою проти того самого процесу. Це не `BLOCKED`. Для iPad `amqp` проти Windows перша сесія `devicectl` обірвалась текстом XPC без тіла `echo`. Повторна пара дала код 0 і свої payload. У матриці ця клітинка `PASS`.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | macOS | `HEAD 9f759c76e1eefe389fa3e7a15301b0046c5cd033`. Бінарник `target/debug/json-rpc-cli`, 131399280 байт. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | Ubuntu Desktop `victor-ubuntu` | `HEAD 9f759c76e1eefe389fa3e7a15301b0046c5cd033`. Бінарник `/home/victor/json-rpc-origin/target/debug/json-rpc-cli`, 500224872 байти. |
| Клієнт | Windows `Victor-Windows` | `HEAD 9f759c76e1eefe389fa3e7a15301b0046c5cd033`. Бінарник 50207744 байти. `PROBE` дав CA 566 і 1123 байти. `PHRASE_LEN 12`. |
| Клієнт | Tab A11 `SM-X135F`, serial `R8YYB04HB4F` | adb `device`, model `SM_X135F`. Бінарник на пристрої 526369032 байти, зібраний з того самого `HEAD`. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | Huawei `DRA-LX9`, USB `9FT9K20613907508` | adb USB `device`, model `DRA_LX9`. Бінарник на пристрої 482317456 байт, зібраний з того самого `HEAD`. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | iPad mini (A17 Pro), UDID `00008130-001A696134FA001C` | `devicectl`: `available (paired)`. Застосунок `com.mobilespace.xrnavi.XRNaviX9VB8434PD` поставлено з бінарника 132824312 байт того самого `HEAD`. |
| Сервер | Ubuntu `api.mobilespace.app`, `95.216.88.141` | `HEAD 9f759c76e1eefe389fa3e7a15301b0046c5cd033`. Бінарник 499234600 байт. Pid `260282`. Повний рядок `tcp 95.216.88.141:39041`. TCP з macOS з’єднався. Слухачі: `udp` `47995`, `tls` `41619`, `quic` `58428`, `http1` `45227`, `http3` `33277`, `ws-tcp` `45303`, `ws-http1` `45873`, `ws-tls` `41333`, `ws-quic` `47202`, `ws-http3` `48678`, `srt`/`ws-srt` `58669`, `sctp` `60655`, `ws-sctp` `40844`, `rtp` `50556`, `rudp` `43934`, `ws-udp` `56755`, `ws-rtp` `53030`, `ws-rudp` `51437`, `coap` `33737`, `ws-coap` `52279`. |
| Сервер | Windows `149.5.209.27` | `HEAD 9f759c76e1eefe389fa3e7a15301b0046c5cd033`. Бінарник 50233344 байти. У аргументах є `sctp` і `ws-sctp`. Повний рядок `tcp 149.5.209.27:55682`. TCP з macOS з’єднався. Слухачі: `udp` `54190`, `tls` `55683`, `quic` `54191`, `http1` `55684`, `http3` `54192`, `ws-tcp` `55685`, `ws-http1` `55686`, `ws-tls` `55687`, `ws-quic` `54193`, `ws-http3` `54194`, `srt`/`ws-srt` `54195`, `sctp` `54196`, `ws-sctp` `54197`, `rtp` `54198`, `rudp` `54199`, `ws-udp` `54200`, `ws-rtp` `54201`, `ws-rudp` `54202`, `coap` `54203`, `ws-coap` `54204`. |
| Брокер | MQTT | Два окремі процеси відповіли кадром протоколу. Сервери JSON-RPC читають різні слухачі. |
| Брокер | AMQP | Два окремі процеси відповіли на заголовок AMQP 0-9-1. Чергу `json-rpc.requests` сервери не ділять. |

Поза складом: `r32`, `DESKTOP-FFU15DE`, `SM-F761B`, `SM-A185F`, iPhone `iNew`. Хост Windows лишається тільки сервером. Адреси брокерів у цей розділ не записані.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | FAIL |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-srt | PASS | PASS | PASS | PASS | PASS | PASS |
| sctp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-sctp | PASS | PASS | PASS | PASS | PASS | PASS |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | Victor-Windows | Tab | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| udp | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS | PASS |
| http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS | FAIL |
| ws-quic | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-srt | PASS | PASS | PASS | PASS | PASS | PASS |
| sctp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-sctp | PASS | PASS | PASS | PASS | PASS | PASS |
| rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Клітинки не PASS

| Транспорт | Клієнт | Сервер | Брокер | Фактичне | Очікуване |
| --- | --- | --- | --- | --- | --- |
| ws-tls | iPad | Ubuntu |  | a=1:App terminated due to signal 10. b=1:App terminated due to signal 10. | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| ws-tls | iPad | Windows |  | a=1:App terminated due to signal 10. b=1:App terminated due to signal 10. | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |

`sctp` і `ws-sctp` на всіх шести клієнтах проти обох серверів — `PASS`, без `JSON_RPC_SCTP_BIND_REJECT`. Черга кодера не відкривалась. Кроки 2–5 плану не виконувались.

# повний прогон. a66cbaf98c149e403665a1fe41f8c8c6a7ca54d7

Власник включив у це коло кожного, до кого пробник дотягнувся. У матриці п’ять клієнтів, які зібрали і запустили бінарник поточного `origin/main`, і обидва сервери. `git merge-base --is-ancestor a66cbaf98c149e403665a1fe41f8c8c6a7ca54d7 HEAD` на зібраних деревах вийшов з кодом 0. `JSON_RPC_SCTP_BIND_REJECT` і `JSON_RPC_SCTP_CRATE_PATH` у середовищі клієнтів не було. `JSON_RPC_REQUEST_TIMEOUT_MS` — `12000`. `JSON_RPC_SERVER_NAME` і `JSON_RPC_HOST` — `localhost`. `JSON_RPC_CA` проти Ubuntu — `ca.pem`, проти Windows — `ca-win.pem`. Довжина фрази SRT після зрізу префікса — 12. Сама фраза в звіт не входить. Порт 9 не набирався.

Типовий CLI `mqtt` і `ws-mqtt` говорив MQTT 5. Типовий CLI `amqp` і `ws-amqp` говорив AMQP 1.0. Клієнт на старий рівень не перемикався.

Оракул: два окремі процеси, payload `["qa-a"]` і `["qa-b"]`. `PASS` — код 0 на обох і тіло збігається з payload цього виклику. Перший виклик лишається.

Разом 260 клітинок: 240 `PASS`, 20 `FAIL`, 0 `BLOCKED`, 0 `поза клітинкою`.

Перед `echo` macOS відкрив TCP на надруковані рядки обох серверів. Листочок процесу Windows — `win-cert.pem`, видавець `CN=jsonrpc-qa-ca-windows`. Файл `cert.pem` на тому хості має видавця `CN=jsonrpc-qa-ca` і процесом не був.

## Учасники

| Роль | Учасник | Пробник |
| --- | --- | --- |
| Клієнт | macOS | `HEAD a66cbaf98c149e403665a1fe41f8c8c6a7ca54d7`. Бінарник `target/debug/json-rpc-cli`, 132517392 байти. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | Ubuntu Desktop `victor-ubuntu` | `HEAD a66cbaf98c149e403665a1fe41f8c8c6a7ca54d7`. Бінарник `/home/victor/json-rpc-origin/target/debug/json-rpc-cli`, 502333696 байт. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. |
| Клієнт | Huawei `DRA-LX9`, USB `9FT9K20613907508` | adb USB `device`, abi `armeabi-v7a`. Бінарник на пристрої 482774692 байти, зібраний з того самого `HEAD`. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. Запуск `client` без імені транспорту надрукував відмову CLI. |
| Клієнт | SM-F761B, serial `R5CY725WQ8F` | adb `device`, model `SM_F761B`, abi `arm64-v8a`. Бінарник на пристрої 526751840 байт, зібраний з того самого `HEAD`. `ca.pem` 566 байт, `ca-win.pem` 1123 байти. `--help` надрукував `unknown transport`. |
| Клієнт | iPad mini (A17 Pro), UDID `00008130-001A696134FA001C` | `devicectl`: `available (paired)`. Застосунок `com.mobilespace.xrnavi.XRNaviX9VB8434PD` поставлено з бінарника `target/aarch64-apple-ios/debug/json-rpc-cli`, 133974848 байт, того самого `HEAD`. Запуск `client` без імені транспорту надрукував `transport is missing`. |
| Сервер | Ubuntu `api.mobilespace.app`, `95.216.88.141` | `HEAD a66cbaf98c149e403665a1fe41f8c8c6a7ca54d7`. Бінарник 501341840 байт. Pid `286256`. У аргументах є `sctp` і `ws-sctp`. Повний рядок `tcp 95.216.88.141:34905`. TCP з macOS з’єднався. Слухачі: `udp` `51321`, `tls` `32905`, `quic` `55569`, `http1` `45535`, `http3` `39411`, `ws-tcp` `33541`, `ws-http1` `34785`, `ws-tls` `43999`, `ws-quic` `51422`, `ws-http3` `46473`, `srt`/`ws-srt` `37696`, `sctp` `41412`, `ws-sctp` `58938`, `rtp` `59350`, `rudp` `45142`, `ws-udp` `46481`, `ws-rtp` `59254`, `ws-rudp` `58578`, `coap` `57926`, `ws-coap` `57982`. |
| Сервер | Windows `149.5.209.27` | `HEAD a66cbaf98c149e403665a1fe41f8c8c6a7ca54d7`. Бінарник 50835968 байт. Pid `5712`. У аргументах є `sctp` і `ws-sctp`. Повний рядок `tcp 149.5.209.27:58087`. TCP з macOS з’єднався. Слухачі: `udp` `65033`, `tls` `58088`, `quic` `65034`, `http1` `58089`, `http3` `65035`, `ws-tcp` `58090`, `ws-http1` `58091`, `ws-tls` `58092`, `ws-quic` `65036`, `ws-http3` `65037`, `srt`/`ws-srt` `65038`, `sctp` `65039`, `ws-sctp` `65040`, `rtp` `65041`, `rudp` `65042`, `ws-udp` `65043`, `ws-rtp` `65044`, `ws-rudp` `65045`, `coap` `65046`, `ws-coap` `65047`. |
| Брокер | MQTT | Два окремі слухачі відповіли кадром MQTT 5 з кодом причини 0. Сервери JSON-RPC читають різні слухачі. |
| Брокер | AMQP | Два окремі слухачі відповіли на заголовок AMQP 1.0 кадром протоколу. Чергу `json-rpc.requests` сервери не ділять. |
| Поза матрицею | Tab A11 `SM-X135F`, serial `R8YYB04HB4F` | Немає в `adb devices` і в `adb mdns`. На USB не з’явився. Оболонки немає. |
| Поза матрицею | REDMI 17, serial `GYDQMJIR5P6TN7KR`, model `2606FRN72Y` | mDNS відповів. `adb connect` не вдався. Пристрій не спарений. Оболонки немає. |
| Поза матрицею | Galaxy A18 `SM-A185F`, serial `RFGL91N50SP` | mDNS відповів. `adb connect` не вдався. Пристрій не спарений. Оболонки немає. |
| Поза матрицею | Victor-Windows | Раніше в цьому колі оболонка відповіла `hostname` `Victor-Windows`, `whoami` `victor-windows\dvict`. Наступні SSH обірвались на обміні банером. Збірка не стартувала. |
| Поза матрицею | iPhone `iNew`, UDID `00008150-0006198A3613C01C` | `devicectl`: `available (paired)`. Той самий застосунок поставлено. Запуск відхилено: профіль не довірений на самому пристрої. |
| Поза матрицею | `r32`, `DESKTOP-FFU15DE` | На підмережі їхнього SSH/22 не було. |

Хост Windows лишається тільки сервером. Адреси брокерів у цей розділ не записані. Симулятори Apple були вимкнені і в коло не входили.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | Huawei | SM-F761B | iPad |
| --- | --- | --- | --- | --- | --- |
| http1 | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS |
| tcp | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | PASS | PASS | PASS |
| ws-srt | PASS | PASS | PASS | PASS | PASS |
| sctp | PASS | PASS | PASS | PASS | PASS |
| ws-sctp | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS |
| amqp | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | FAIL | FAIL | FAIL | FAIL | FAIL |
| udp | PASS | PASS | PASS | PASS | PASS |
| rtp | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | Huawei | SM-F761B | iPad |
| --- | --- | --- | --- | --- | --- |
| http1 | PASS | PASS | PASS | PASS | PASS |
| quic | PASS | PASS | PASS | PASS | PASS |
| tcp | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | PASS | PASS | PASS | PASS | PASS |
| ws-tls | PASS | PASS | PASS | PASS | PASS |
| ws-quic | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | PASS | PASS | PASS | PASS | PASS |
| srt | PASS | PASS | PASS | PASS | PASS |
| ws-srt | PASS | PASS | PASS | PASS | PASS |
| sctp | PASS | PASS | PASS | PASS | PASS |
| ws-sctp | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS |
| amqp | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | FAIL | FAIL | FAIL | FAIL | FAIL |
| udp | PASS | PASS | PASS | PASS | PASS |
| rtp | PASS | PASS | PASS | PASS | PASS |
| rudp | PASS | PASS | PASS | PASS | PASS |
| ws-udp | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | PASS | PASS | PASS | PASS | PASS |
| http3 | PASS | PASS | PASS | PASS | PASS |
| coap | PASS | PASS | PASS | PASS | PASS |
| ws-coap | PASS | PASS | PASS | PASS | PASS |

## Клітинки не PASS

| Транспорт | Клієнт | Сервер | Брокер | Фактичне | Очікуване |
| --- | --- | --- | --- | --- | --- |
| amqp | macOS | Ubuntu | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| amqp | macOS | Windows | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| amqp | Desktop | Ubuntu | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| amqp | Desktop | Windows | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| amqp | Huawei | Ubuntu | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| amqp | Huawei | Windows | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| amqp | SM-F761B | Ubuntu | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| amqp | SM-F761B | Windows | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| amqp | iPad | Ubuntu | AMQP | a=124:AMQP header is rejected b=124:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| amqp | iPad | Windows | AMQP | a=124:AMQP header is rejected b=124:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| ws-amqp | macOS | Ubuntu | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| ws-amqp | macOS | Windows | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| ws-amqp | Desktop | Ubuntu | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| ws-amqp | Desktop | Windows | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| ws-amqp | Huawei | Ubuntu | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| ws-amqp | Huawei | Windows | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| ws-amqp | SM-F761B | Ubuntu | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| ws-amqp | SM-F761B | Windows | AMQP | a=1:AMQP header is rejected b=1:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| ws-amqp | iPad | Ubuntu | AMQP | a=124:AMQP header is rejected b=124:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |
| ws-amqp | iPad | Windows | AMQP | a=124:AMQP header is rejected b=124:AMQP header is rejected | код 0 і тіло `["qa-a"]`, потім `["qa-b"]` |

`sctp` і `ws-sctp` на всіх п’яти клієнтах проти обох серверів — `PASS`, без `JSON_RPC_SCTP_BIND_REJECT`. На iPad код `124` у чотирьох клітинках `amqp` і `ws-amqp` — це очікування `devicectl`, поки застосунок не завершився; у консолі вже був рядок `AMQP header is rejected` на обох payload. Черга кодера не відкривалась.
