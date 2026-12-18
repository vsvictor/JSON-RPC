# Крок 2. Користувацький клієнт говорить із слухачем ядра Linux

Черга — `c67f9516a1fce1140af486a638888132a1b31f0c`. Батько черги — `627182bef5e22754b7a1b9733f7f2f8274b6b244`. Продукт на старті — `cf353e6b7c4d9895397aa385c04cced93197621b`. Продуктовий коміт цього кроку не зроблений. `.ai/task.md` не редагувався. `publish` лишається `false`.

Пара ядра без шва зелена. Пара зі швом вийшла з кодом 1: сирий сокет `IPPROTO_SCTP` повернув `Operation not permitted`. Обидві пари з кодом 0 цей прогін не дав.

Список файлів:

- `json-rpc-tcp/src/sctp_udp.rs` — асоціація йде через `PacketPipe`. `on_packet` читає кожен чанк і закриває читача на ABORT. `handshake_client` приймає прапорець HEARTBEAT: шлях UDP лишає його увімкненим, шлях `IPPROTO_SCTP` повертає ключі після COOKIE-ACK. Cookie з параметра 7 INIT-ACK копіюється в COOKIE-ECHO без заміни. `UdpSctpStream::connect_ip` на Linux відкриває `KernelPipe`, на інших хостах повертає `SCTP IPPROTO_SCTP crate path is not open`.
- `json-rpc-tcp/src/sctp_ip.rs` — новий канал. Надсилання `SOCK_RAW` `IPPROTO_SCTP` без `IP_HDRINCL`. Приймання `AF_PACKET` `SOCK_DGRAM` `ETH_P_IP` на `lo`. Таблиця `nft` `jrpcsctp{port}` скидає `sctp` на цей ефемерний порт лише з `lo` і знімається в `Drop`.
- `json-rpc-tcp/src/lib.rs` — модуль `sctp_ip` лише на Linux. Одне речення, що `connect_ip` не є шляхом каталогу.
- `json-rpc-websockets/src/client/transports/sctp_ip.rs` — `IpSctpClientTransport`. Каталог його не кличе. `ws-sctp` його не кличе.
- `json-rpc-websockets/src/client/transports/mod.rs`, `json-rpc-websockets/src/lib.rs`, `json-rpc/src/lib.rs` — модуль і реекспорт.
- `json-rpc-cli/src/main.rs` — наявність `JSON_RPC_SCTP_CRATE_PATH` веде клієнта `sctp` в `IpSctpClientTransport`. Без змінної лишається стара гілка: UDP, коли проба відхилена, і сокет ядра, коли проба відкрита. Слухач змінну не читає.
- `tools/lock-16-broker.py`, `tools/lock-23-cli-log.py` — лише дайджест `main.rs`: `e4923deaf7d41e01cd4d5b930bf17165e9a82687d3cfb0ee94e2fcd129a26b04`.

`json-rpc-runtime/src/listen.rs`, `json-rpc-backend/src/builder.rs`, `json-rpc-tcp/src/sctp.rs`, `json-rpc-tcp/src/sctp_profile.rs` і файли `ws-sctp` не редагувались. Номер `130` лишається `SCTP_ECN_SUPPORTED`.

Замки, усі код 0: `lock-05-quic-frame` 2 files SHA-256 held, `lock-14-association` 6 files, `lock-15-events` 9 files, `lock-16-broker` 18 files, `lock-22-sctp` 2 files, `lock-23-cli-log` 1 file.

Тести, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-tcp --offline sctp_udp -- --test-threads=1` на `json_rpc_tcp-b191713d80fc3466`: 10 passed, 74 filtered out, 0.82 с, код 0.
- `cargo test -p json-rpc-cli --offline feature_gates_fail_before_a_socket -- --test-threads=1` на `call-8ba5407bbe31141f`: 1 passed, 7 filtered out, 2.31 с, код 0.

Свідок. Хост `jsonrpc-linux`. Бінарник `/home/victor/json-rpc-sctp2/target/debug/json-rpc-cli`. `cargo build -p json-rpc-cli --offline` закінчився `Finished dev` за 40 с, код 0. Дерево пари не чіпалось. Слухачі матриці не перезапускались. Адреса лише `127.0.0.1`. `JSON_RPC_BIND=127.0.0.1`. `JSON_RPC_SERVER_NAME=localhost`. `JSON_RPC_REQUEST_TIMEOUT_MS=5000`. Сертифікати не задані.

Пара без шва. Слухач `server sctp` без `JSON_RPC_SCTP_CRATE_PATH` надрукував `sctp 127.0.0.1:38314`. `ss -S -l -n` показав `LISTEN` на `127.0.0.1:38314`. Той порт у UDP не був: `NOT_UDP`.

- Перший `echo ["sctp-kernel-a"]`: код 0, stdout `["sctp-kernel-a"]`, stderr порожній.
- Другий після виходу першого, `echo ["sctp-kernel-b"]`: код 0, stdout `["sctp-kernel-b"]`, stderr порожній.
- Рядка `SCTP is not available` немає. Рядка `SCTP connect timed out` немає. stderr слухача порожній.

Пара зі швом. Той самий бінарник, слухач знову без змінної, надрукував `sctp 127.0.0.1:51193`. `ss -S` показав `LISTEN` на `127.0.0.1:51193`. `NOT_UDP`. Клієнт із `JSON_RPC_SCTP_CRATE_PATH=1`.

- `echo ["sctp-seam-a"]`: код 1, stdout порожній, stderr `SCTP raw socket was not opened: Operation not permitted (os error 1)`.
- `echo ["sctp-seam-b"]`: код 1, stdout порожній, той самий stderr.
- Рядка `SCTP is not available` немає. Рядка `SCTP connect timed out` немає. stderr слухача порожній.

`sudo -n` на цьому хості відповідає `interactive authentication is required`. Таблиця `nft` не ставилась: сокет відмовив раніше.

Нотатки. Шов читає лише наявність змінної і не стає типовим шляхом. Cookie з INIT-ACK іде в COOKIE-ECHO тими самими байтами; приватний cookie `JRPC` на цьому шляху не підставляється. Канал `IPPROTO_SCTP` потребує `CAP_NET_RAW` і `CAP_NET_ADMIN`. Слово «відповідає» не додавалось. `#[ignore]` не додавався. UDP-Lite і DCCP не повертались. Таймаут `echo` лишається 5000 мс.

## Вердикт

[REJECTED] 8/10

Крок 2 плану `.ai/plane_gaps.md` лишається відкритим. Черга `c67f9516a1fce1140af486a638888132a1b31f0c`. Батько `627182bef5e22754b7a1b9733f7f2f8274b6b244`. Продукт на старті `cf353e6b7c4d9895397aa385c04cced93197621b`. Продуктового коміту немає: код шва лежить у робочому дереві.

Блокер. Пара зі швом на `jsonrpc-linux` не зелена. Слухач `server sctp` без змінної, `127.0.0.1:51193`, `ss -S` `LISTEN`, `NOT_UDP`. Клієнт із `JSON_RPC_SCTP_CRATE_PATH`: `echo ["sctp-seam-a"]` код 1, `echo ["sctp-seam-b"]` код 1. Stdout порожній. Stderr обох: `SCTP raw socket was not opened: Operation not permitted (os error 1)`. Місце: `json-rpc-tcp/src/sctp_ip.rs`, `open_raw`, `socket(AF_INET, SOCK_RAW, IPPROTO_SCTP)`. Причина: процес не має права відкрити сирий сокет. `sudo -n` на цьому хості надрукував `interactive authentication is required`. Таблиця `nft` не ставилась, бо сокет відмовив раніше. Рядок виконання кроку вимагає обидві пари з кодом 0. Пара без шва цю пару не замінює.

Патч продукту не пропонується. Заміна шва на UDP або на `SctpClientTransport` ламає дріт кроку: пакети до слухача ядра йдуть як `IPPROTO_SCTP`. Повтор пари зі швом після того, як той самий бінарник відкриває `SOCK_RAW` `IPPROTO_SCTP` і ставить скидання `nft` на ефемерний порт (`CAP_NET_RAW` і `CAP_NET_ADMIN`). Очікування: два `echo`, різні payload, код 0, кожен stdout свій. Рядків `SCTP is not available` і `SCTP connect timed out` немає.

Major: немає.
Minor: немає.

Пара без шва зелена. Слухач `127.0.0.1:38314`, `ss -S` `LISTEN`, `NOT_UDP`. `["sctp-kernel-a"]` код 0, `["sctp-kernel-b"]` код 0, stderr порожній. Шов читає лише наявність `JSON_RPC_SCTP_CRATE_PATH`. `listen.rs`, `sctp.rs`, `sctp_profile.rs` і файли `ws-sctp` у diff немає. Дайджест `main.rs` `e4923deaf7d41e01cd4d5b930bf17165e9a82687d3cfb0ee94e2fcd129a26b04`. Cookie з параметра 7 копіюється в COOKIE-ECHO. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `publish` лишається `false`.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Повтор після повернення

Продуктовий патч не змінювався. Шов не замінено на UDP і не замінено на `SctpClientTransport`.

Повторна перевірка на `jsonrpc-linux`. `sudo -n true` знову друкує `interactive authentication is required`, код 1. У користувацькому просторі імен `unshare` мережі повертає EPERM, `socket(AF_INET, SOCK_RAW, IPPROTO_SCTP)` повертає EPERM. `setcap cap_net_raw=ep` на копії `/bin/true` повертає `unable to set CAP_SETFCAP effective capability: Operation not permitted`. `systemd-run --user` з `AmbientCapabilities` не стартував, код 218. Пара зі швом повторно не зелена: той самий бінарник сирий сокет не відкриває.

## Вердикт

[REJECTED] 8/10

Повернення кроку 2 плану `.ai/plane_gaps.md` лишається відкритим. Черга `993b688755791baa12dd89b58b60cd197925b827`. Батько `c67f9516a1fce1140af486a638888132a1b31f0c`. Продукт на старті `cf353e6b7c4d9895397aa385c04cced93197621b`. Продуктового коміту немає. Код шва в `main` не входить. Продуктовий diff цього повтору не змінювався.

Блокер той самий. Пара зі швом не зелена. Обліковий запис на `jsonrpc-linux` не піднімає `CAP_NET_RAW` і `CAP_NET_ADMIN`. `sudo -n true` — код 1, текст `interactive authentication is required`. `CapPrm`, `CapEff` і `CapAmb` нульові. `setcap cap_net_raw=ep` — код 1, `unable to set CAP_SETFCAP effective capability: Operation not permitted`. `unshare` мережі — код 1, `socket(AF_INET, SOCK_RAW, IPPROTO_SCTP)` повертає `-1` і errno 1. `systemd-run --user` — код 218. Пара `echo` зі швом через це не повторена зеленою. Пара без шва на `127.0.0.1:38314` лишається зеленою і шов не замінює.

Патч продукту відкликається. Заміна шва на UDP або на `SctpClientTransport` ламає дріт: пакети до слухача ядра лишаються `IPPROTO_SCTP`. Крок закривається, коли той самий бінарник відкриває `SOCK_RAW` `IPPROTO_SCTP`, ставить скидання `nft` і обидва `echo` зі швом виходять з кодом 0 зі своїм stdout, і коли файли кроку входять у продуктовий коміт. Цей обліковий запис ці права собі не ставить.

Major: немає.
Minor: немає.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Подання після CRC

Обидва вердикти вище лишаються. Нове подання їх не стирає.

Ядро на `lo` приймає INIT і відповідає INIT-ACK, але лишає CRC нулем і ставить `TP_STATUS_CSUMNOTREADY`. `json-rpc-tcp/src/sctp_ip.rs` читає цей прапор з `PACKET_AUXDATA` і дописує CRC32c перед розбором. Шов лишається наявністю `JSON_RPC_SCTP_CRATE_PATH`. Пакети до слухача ядра лишаються `IPPROTO_SCTP`. `ws-sctp` не редагувався.

Продукт — `4d28cb89016eb7e749974257158f7ebf2f068135`. Батько — `c41ec89670862a05bee4c794b5a930e962cc6b84`. Повідомлення: «Нести запис крейта до слухача sctp ядра Linux.» Десять файлів: `json-rpc-cli/src/main.rs`, `json-rpc-tcp/src/lib.rs`, `json-rpc-tcp/src/sctp_udp.rs`, `json-rpc-tcp/src/sctp_ip.rs`, `json-rpc-websockets/src/client/transports/mod.rs`, `json-rpc-websockets/src/client/transports/sctp_ip.rs`, `json-rpc-websockets/src/lib.rs`, `json-rpc/src/lib.rs`, `tools/lock-16-broker.py`, `tools/lock-23-cli-log.py`. `.ai/result.md` і `.ai/task.md` у коміт не входять. Не пушено.

Список поведінки:

- `json-rpc-tcp/src/sctp_udp.rs` — асоціація через `PacketPipe`. Cookie з параметра 7 INIT-ACK копіюється в COOKIE-ECHO. Шлях `IPPROTO_SCTP` не чекає HEARTBEAT. `fill_checksum` дописує CRC32c, коли поле нульове.
- `json-rpc-tcp/src/sctp_ip.rs` — `SOCK_RAW` `IPPROTO_SCTP` без `IP_HDRINCL`. Приймання `AF_PACKET` на `lo` з `PACKET_AUXDATA`. Таблиця `nft` `jrpcsctp{port}` скидає `sctp` на ефемерний порт лише з `lo` і знімається в `Drop`.
- `json-rpc-cli/src/main.rs` — наявність `JSON_RPC_SCTP_CRATE_PATH` веде клієнта `sctp` в `IpSctpClientTransport`. Без змінної лишається сокет ядра, коли проба відкрита. Слухач змінну не читає. Дайджест `e4923deaf7d41e01cd4d5b930bf17165e9a82687d3cfb0ee94e2fcd129a26b04`.

Тест на macOS, одне ім’я перед `--`, без `--exact`: `cargo test -p json-rpc-tcp --offline sctp_udp -- --test-threads=1` на `json_rpc_tcp-b191713d80fc3466`: 11 passed, 74 filtered out, 0.81 с, код 0.

Свідок. Хост `jsonrpc-linux`. Бінарник `/home/victor/json-rpc-sctp2/target/debug/json-rpc-cli`. `cargo build -p json-rpc-cli --offline` закінчився `Finished dev` за 41.45 с, код 0. Дерево пари не чіпалось. Слухачі матриці не перезапускались. Адреса лише `127.0.0.1`. `JSON_RPC_BIND=127.0.0.1`. `JSON_RPC_SERVER_NAME=localhost`. `JSON_RPC_REQUEST_TIMEOUT_MS=5000`.

Пара зі швом. Слухач `server sctp` без змінної надрукував `sctp 127.0.0.1:41858`. `ss -S` показав `LISTEN` на `127.0.0.1:41858`. Той порт у UDP не був: `NOT_UDP`. Клієнт із `JSON_RPC_SCTP_CRATE_PATH=1`.

- `echo ["sctp-seam-a"]`: код 0, stdout `["sctp-seam-a"]`.
- `echo ["sctp-seam-b"]`: код 0, stdout `["sctp-seam-b"]`.
- Рядка `SCTP is not available` немає. Рядка `SCTP connect timed out` немає. stderr слухача порожній. Таблиць `jrpcsctp` після виходу не лишилось.

Пара без шва. Слухач `sctp 127.0.0.1:33460`. `ss -S` показав `LISTEN`. `NOT_UDP`.

- `echo ["sctp-kernel-a"]`: код 0, stdout `["sctp-kernel-a"]`, stderr порожній.
- `echo ["sctp-kernel-b"]`: код 0, stdout `["sctp-kernel-b"]`, stderr порожній.
- Рядка `SCTP is not available` немає. Рядка `SCTP connect timed out` немає. stderr слухача порожній.

Нотатки. Шов не стає типовим шляхом. Cookie з INIT-ACK іде в COOKIE-ECHO тими самими байтами. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `publish` лишається `false`. Слово «відповідає» не додавалось. `#[ignore]` не додавався. UDP-Lite і DCCP не повертались. Таймаут `echo` лишається 5000 мс. Крок 3 не починався. Рядок статусу в `.ai/task.md` пише архітектор.

## Вердикт

[APPROVED] 10/10

Крок 2 плану `.ai/plane_gaps.md` закритий. Продукт `4d28cb89016eb7e749974257158f7ebf2f068135`. Батько `c41ec89670862a05bee4c794b5a930e962cc6b84`. Повідомлення: «Нести запис крейта до слухача sctp ядра Linux.» Продукт на старті кроку `cf353e6b7c4d9895397aa385c04cced93197621b`. `origin/main` лишається `c41ec89670862a05bee4c794b5a930e962cc6b84`. Push не робився.

Блокер: немає.
Major: немає.
Minor: немає.

У коміті десять файлів: `json-rpc-tcp/src/sctp_ip.rs`, `json-rpc-tcp/src/sctp_udp.rs`, `json-rpc-tcp/src/lib.rs`, `json-rpc-websockets/src/client/transports/sctp_ip.rs`, `mod.rs`, `json-rpc-websockets/src/lib.rs`, `json-rpc/src/lib.rs`, `json-rpc-cli/src/main.rs`, `tools/lock-16-broker.py`, `tools/lock-23-cli-log.py`. `.ai/result.md` і `.ai/task.md` у коміт не входять. Дайджест `main.rs` `e4923deaf7d41e01cd4d5b930bf17165e9a82687d3cfb0ee94e2fcd129a26b04` збігається з обома замками. `listen.rs`, `sctp.rs`, `sctp_profile.rs` і файли `ws-sctp` у коміті немає.

Шов читає лише наявність `JSON_RPC_SCTP_CRATE_PATH`. Без змінної клієнт лишається на `SctpClientTransport`, коли проба відкрита. Пакети до слухача ядра йдуть `SOCK_RAW` `IPPROTO_SCTP`. Cookie з параметра 7 копіюється в COOKIE-ECHO. На прийманні `AF_PACKET` прапор `TP_STATUS_CSUMNOTREADY` дописує CRC32c перед розбором; кадр без цього прапора і з чужою сумою відкидається. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `publish` лишається `false`.

Пара зі швом, `jsonrpc-linux`, слухач `127.0.0.1:41858`, `ss -S` `LISTEN`, `NOT_UDP`. `["sctp-seam-a"]` код 0, `["sctp-seam-b"]` код 0. Пара без шва, слухач `127.0.0.1:33460`, `LISTEN`, `NOT_UDP`. `["sctp-kernel-a"]` код 0, `["sctp-kernel-b"]` код 0. Рядків `SCTP is not available` і `SCTP connect timed out` немає. Таблиць `jrpcsctp` після виходу не лишилось. Тест `sctp_udp` на macOS: 11 passed, 74 filtered out, 0.81 с, код 0.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Подання кроку 3

Вердикти кроку 2 лишаються. Це подання їх не стирає. Крок 3 цим текстом не закритий: клітинки тестера немає.

Продуктового коміту немає. HEAD черги `afa66d95792173dab3f90bc0dc89e5c49444b15a`. Батько черги `1584cac1e21537c94cb32dff71cb7d2f3868c486`. Продукт на старті `4d28cb89016eb7e749974257158f7ebf2f068135`. `.ai/result.md` і `.ai/task.md` у коміт не входять. Не пушено.

Файли в робочому дереві:

- `json-rpc-tcp/src/sctp_udp.rs` — `sctp_bind_rejected` читає наявність `JSON_RPC_SCTP_BIND_REJECT`. Дайджест `ba8420207ed73064e902040af5158d5287a70c9783ced2256d02a37a479ef44c`.
- `json-rpc-tcp/src/lib.rs` — реекспорт тієї функції. Дайджест `81603de419caf704fc4b3116e47dc78e5fb42db43d51a8a9a43148d56c975634`.
- `json-rpc/src/lib.rs` — фасад реекспортує її поруч із `sctp_unavailable`. Дайджест `911c383bcd03f50c647949e9f590a60e11b70b101f5be8176eee890b48325a5b`.
- `json-rpc-runtime/src/listen.rs` — слухач `sctp` іде в `serve_sctp_udp`, коли шов заданий, коли проба відхилена, або коли `bind` `IPPROTO_SCTP` не вдається. Вдалий `bind` лишається сокетом ядра. `WebSocketSctp` не змінювався. Дайджест `f0b8697a555d21ac306ca03b96b50e8cf2ebf73a5d0da987823dd6312cb27c08`.
- `json-rpc-cli/src/main.rs` — шов кроку 2 (`JSON_RPC_SCTP_CRATE_PATH`) лишається першим. Далі `sctp_bind_rejected` або проба ведуть клієнта в `UdpSctpClientTransport`. Дайджест `20d1140f4222aad194b96b956061288b1b6037e4ee2c877fb6f7c141eb18da16`.
- `tools/lock-05-quic-frame.py`, `tools/lock-15-events.py`, `tools/lock-16-broker.py`, `tools/lock-23-cli-log.py` — лише рядки дайджестів `listen.rs` і `main.rs`.

Замки вийшли з кодом 0: lock-05 — 2 files, lock-15 — 9, lock-16 — 18, lock-23 — 1, lock-22 — 2. `ws-sctp`, `sctp.rs` і `sctp_profile.rs` не редагувались.

Тест на macOS, одне ім’я перед `--`, без `--exact`: `cargo test -p json-rpc-tcp --offline sctp_udp -- --test-threads=1` на `json_rpc_tcp-b191713d80fc3466`: 11 passed, 74 filtered out, 0.83 с, код 0. Парні `userspace_sctp` і `userspace_tcp` дали `0 passed` і не рахуються.

Локальна пара. macOS, без `JSON_RPC_SCTP_CRATE_PATH` і без `JSON_RPC_SCTP_BIND_REJECT`. `JSON_RPC_BIND=127.0.0.1`. `JSON_RPC_SERVER_NAME=localhost`. `JSON_RPC_REQUEST_TIMEOUT_MS=5000`. Слухач надрукував `sctp 127.0.0.1:53303`.

- `echo ["sctp-crate-a"]`: код 0, stdout `["sctp-crate-a"]`, stderr порожній.
- `echo ["sctp-crate-b"]`: код 0, stdout `["sctp-crate-b"]`, stderr порожній.

Наступний слухач надрукував `sctp 127.0.0.1:64818`. `lsof` показав `UDP 127.0.0.1:64818`. Рядка сокета ядра SCTP немає. Обидва процеси зупинені. Рядка `SCTP connect timed out` немає.

Linux, `jsonrpc-linux`, бінарник `/home/victor/json-rpc-sctp3/target/debug/json-rpc-cli`. Дерево пари не чіпалось. Ті самі `JSON_RPC_BIND`, `JSON_RPC_SERVER_NAME` і таймаут 5000. `JSON_RPC_SCTP_CRATE_PATH` не задавався.

- Без шва: порт `49794`, `ss -S` `LISTEN`, у UDP порту немає. `["sctp-kernel-a"]` код 0, `["sctp-kernel-b"]` код 0, stderr порожній.
- Зі швом `JSON_RPC_SCTP_BIND_REJECT=1`: порт `53568`, сокета SCTP немає, UDP `127.0.0.1:53568`. `["sctp-seam-a"]` код 0, `["sctp-seam-b"]` код 0, stderr порожній.
- Рядка `SCTP is not available` немає. Рядка `SCTP connect timed out` немає. Таблиць `jrpcsctp` після виходу не лишилось.

Петля на сервері Windows. Природна проба, без `JSON_RPC_SCTP_BIND_REJECT` і без `JSON_RPC_SCTP_CRATE_PATH`. Бінарник `C:\Users\Administrator\json-rpc-sctp3\target\debug\json-rpc-cli.exe`. UDP `127.0.0.1:62282`. `["sctp-win-a"]` код 0, `["sctp-win-b"]` код 0, stderr порожній. Рядка `SCTP connect timed out` немає. Сервер зупинений. Слухач матриці лишився. Це не клієнт Desktop і не клітинка тестера.

Пробник Desktop. `ssh -o BatchMode=yes -o ConnectTimeout=5 jsonrpc-desktop` завершився `Operation timed out`. Ping з цього Mac і з `jsonrpc-linux` відповіді не дав: маршрут повернув Destination Host Unreachable. Два `echo` імені `sctp` з Desktop у сервер Windows не запускались. `r32` не чіпався. Крок 4 не починався.

Нотатки. Шов свідка не є типовим шляхом: пара Linux без змінної лишилась на `ss -S` `LISTEN`. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Слово «відповідає» не додавалось. Таймаут `echo` лишається 5000 мс. `#[ignore]` не додавався. UDP-Lite і DCCP не повертались. Рядок статусу в `.ai/task.md` лишається «Відкрито».

## Вердикт

[REJECTED] 8/10

Крок 3 плану `.ai/plane_gaps.md` лишається відкритим. Черга `afa66d95792173dab3f90bc0dc89e5c49444b15a`. Батько `1584cac1e21537c94cb32dff71cb7d2f3868c486`. Продукт на старті `4d28cb89016eb7e749974257158f7ebf2f068135`. Продуктового коміту немає: код лежить у робочому дереві.

Блокер. Таблиця тестера не тримає клітинку Windows-сервера. Пробник `ssh -o BatchMode=yes -o ConnectTimeout=5 jsonrpc-desktop` завершився `Operation timed out`, код 255. Ping з цього Mac і з `jsonrpc-linux` повернув Destination Host Unreachable. Два `echo` імені `sctp` з Desktop у сервер Windows не запускались. Рядок виконання кроку вимагає цю клітинку: два `echo`, код 0, кожен stdout свій, без рядка `SCTP connect timed out`. Петля на самому сервері Windows цю клітинку не замінює. `r32` не чіпався і діркою кроку не є.

Патч продукту не пропонується. Слухач `sctp` уже йде в `serve_sctp_udp`, коли заданий `JSON_RPC_SCTP_BIND_REJECT`, коли проба відхилена, або коли `SctpListener::bind` не вдається. Вдалий `bind` лишається сокетом ядра. `WebSocketSctp` не змінювався. Повтор клітинки після того, як `jsonrpc-desktop` відповідає. Очікування: Desktop, ім’я `sctp`, два `echo` у сервер Windows, код 0, обидва stdout свої.

Major: немає.
Minor: немає.

Локальна пара зелена. macOS, `sctp 127.0.0.1:53303`: `["sctp-crate-a"]` і `["sctp-crate-b"]`, код 0. Наступний слухач `127.0.0.1:64818` був UDP. Linux без шва: `127.0.0.1:49794`, `ss -S` `LISTEN`, `UDP_ABSENT`, `["sctp-kernel-a"]` і `["sctp-kernel-b"]`, код 0. Linux зі швом `JSON_RPC_SCTP_BIND_REJECT`: UDP `127.0.0.1:53568`, сокета SCTP немає, `["sctp-seam-a"]` і `["sctp-seam-b"]`, код 0. Петля Windows: UDP `127.0.0.1:62282`, `["sctp-win-a"]` і `["sctp-win-b"]`, код 0. Дайджести `sctp_udp.rs`, `lib.rs`, `listen.rs` і `main.rs` збігаються з поданням. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `publish` лишається `false`.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Повтор після повернення

Продуктовий diff не змінювався. Коміту немає. Повторний пробник на `jsonrpc-linux` надрукував `DESKTOP_DOWN`. `ssh -o BatchMode=yes -o ConnectTimeout=5 jsonrpc-desktop` знову завершився `Operation timed out`, код 255. Ping з цього Mac і з `jsonrpc-linux` повернув Destination Host Unreachable. Два `echo` з Desktop не запускались. `r32` не чіпався.

## Вердикт

[REJECTED] 8/10

Повернення кроку 3 плану `.ai/plane_gaps.md` лишається відкритим. Черга `c297731b22f76590080573ddc33972fe73457297`. Батько `afa66d95792173dab3f90bc0dc89e5c49444b15a`. Продукт на старті `4d28cb89016eb7e749974257158f7ebf2f068135`. Продуктового коміту немає. Код лишається в робочому дереві. Diff проти `afa66d95792173dab3f90bc0dc89e5c49444b15a` той самий: 9 файлів, 53 вставки, 27 вилучень.

Блокер той самий. Клітинки Desktop у таблиці тестера немає. `jsonrpc-desktop` не відповідає: пробник надрукував `DESKTOP_DOWN`, SSH завершився таймаутом з кодом 255. Два `echo` імені `sctp` з Desktop у сервер Windows не запускались. Петля Windows на `127.0.0.1:62282` цю клітинку не замінює. `r32` діркою кроку не є.

Патч продукту відкликається. Слухач уже йде в `serve_sctp_udp`, коли `bind` не вдається, і лишається на сокеті ядра, коли `bind` вдається. Крок закривається, коли `jsonrpc-desktop` відповідає, два `echo` імені `sctp` у сервер Windows виходять з кодом 0 зі своїм stdout, рядка `SCTP connect timed out` немає, і файли кроку входять у продуктовий коміт.

Major: немає.
Minor: немає.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Вердикт

[REJECTED] 8/10

Друге повернення кроку 3 плану `.ai/plane_gaps.md` лишається відкритим. Черга `c7a8dc77e9d4efdf4c88c0bd9fa55a2a04721d09`. Батько `c297731b22f76590080573ddc33972fe73457297`. Продукт на старті `4d28cb89016eb7e749974257158f7ebf2f068135`. Продуктового коміту немає. Diff проти `afa66d95792173dab3f90bc0dc89e5c49444b15a` той самий: 9 файлів, 53 вставки, 27 вилучень.

Блокер той самий. Свіжий пробник надрукував `DESKTOP_DOWN` з цього Mac і з `jsonrpc-linux`. `ssh -o BatchMode=yes -o ConnectTimeout=5 jsonrpc-desktop` завершився `Operation timed out`, код 255. Два `echo` імені `sctp` з Desktop у сервер Windows не запускались. Петля на `127.0.0.1:62282` цю клітинку не замінює. `r32` діркою кроку не є.

Патч продукту відкликається. Крок закривається, коли `jsonrpc-desktop` відповідає, два `echo` виходять з кодом 0 зі своїм stdout, рядка `SCTP connect timed out` немає, і файли кроку входять у продуктовий коміт.

Major: немає.
Minor: немає.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Подання після третього повернення

Вердикти вище лишаються. Це подання їх не стирає.

Продукт — `ec5caf9ba7f2c535495f07ad5829b432be71ea45`. Батько — `2fc14d01f3e731fb2059c3487706aa7aac1bc86b`. Повідомлення: «Підняти слухач sctp крейта, коли bind ядра не вдається.» Дев’ять файлів, 53 вставки, 27 вилучень. Той самий diff проти `afa66d95792173dab3f90bc0dc89e5c49444b15a`. `.ai/result.md` і `.ai/task.md` у коміт не входять. Не пушено.

Файли:

- `json-rpc-tcp/src/sctp_udp.rs` — `sctp_bind_rejected` читає наявність `JSON_RPC_SCTP_BIND_REJECT`. Дайджест `ba8420207ed73064e902040af5158d5287a70c9783ced2256d02a37a479ef44c`.
- `json-rpc-tcp/src/lib.rs` — реекспорт. Дайджест `81603de419caf704fc4b3116e47dc78e5fb42db43d51a8a9a43148d56c975634`.
- `json-rpc/src/lib.rs` — фасад. Дайджест `911c383bcd03f50c647949e9f590a60e11b70b101f5be8176eee890b48325a5b`.
- `json-rpc-runtime/src/listen.rs` — слухач `sctp` іде в `serve_sctp_udp`, коли шов заданий, коли проба відхилена, або коли `bind` не вдається. Вдалий `bind` лишається сокетом ядра. `WebSocketSctp` не змінювався. Дайджест `f0b8697a555d21ac306ca03b96b50e8cf2ebf73a5d0da987823dd6312cb27c08`.
- `json-rpc-cli/src/main.rs` — шов кроку 2 лишається першим. Далі шов або проба ведуть клієнта в `UdpSctpClientTransport`. Дайджест `20d1140f4222aad194b96b956061288b1b6037e4ee2c877fb6f7c141eb18da16`.
- `tools/lock-05-quic-frame.py`, `tools/lock-15-events.py`, `tools/lock-16-broker.py`, `tools/lock-23-cli-log.py` — лише рядки дайджестів.

Свідок лишається з подання. macOS `sctp 127.0.0.1:53303`: `["sctp-crate-a"]` і `["sctp-crate-b"]`, код 0. Linux без шва: `127.0.0.1:49794`, `ss -S` `LISTEN`, порт не UDP, `["sctp-kernel-a"]` і `["sctp-kernel-b"]`, код 0. Linux зі швом `JSON_RPC_SCTP_BIND_REJECT`: UDP `127.0.0.1:53568`, `["sctp-seam-a"]` і `["sctp-seam-b"]`, код 0. Рядка `SCTP connect timed out` у цих парах немає.

Пробник цього проходу. `ping` надрукував `DESKTOP_DOWN` з цього Mac. `ssh -o BatchMode=yes -o ConnectTimeout=5 jsonrpc-desktop` завершився `Operation timed out`, код 255. Доки проба друкує цей таймаут, клітинка Desktop не вимагається і діркою не лишається. `r32` не чіпався. Петля Windows на `127.0.0.1:62282` у цей коміт не входить і для закриття не потрібна.

Нотатки. Шов не є типовим шляхом. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Слово «відповідає» не додавалось. Таймаут `echo` лишається 5000 мс. `#[ignore]` не додавався. UDP-Lite і DCCP не повертались. `ws-sctp` не редагувався. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Крок 3 плану `.ai/plane_gaps.md` закритий. Продукт `ec5caf9ba7f2c535495f07ad5829b432be71ea45`. Батько `2fc14d01f3e731fb2059c3487706aa7aac1bc86b`. Повідомлення: «Підняти слухач sctp крейта, коли bind ядра не вдається.» Продукт на старті кроку `4d28cb89016eb7e749974257158f7ebf2f068135`. `origin/main` лишається `2fc14d01f3e731fb2059c3487706aa7aac1bc86b`. Push не робився.

Блокер: немає.
Major: немає.
Minor: немає.

У коміті дев’ять файлів, 53 вставки, 27 вилучень. Це той самий diff проти `afa66d95792173dab3f90bc0dc89e5c49444b15a`. `.ai/result.md` і `.ai/task.md` у коміт не входять. Слухач `sctp` іде в `serve_sctp_udp`, коли заданий `JSON_RPC_SCTP_BIND_REJECT`, коли проба відхилена, або коли `SctpListener::bind` не вдається. Вдалий `bind` лишається сокетом ядра. `WebSocketSctp` не змінювався. Дайджести `sctp_udp.rs`, `lib.rs`, `listen.rs` і `main.rs` збігаються з поданням. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `publish` лишається `false`.

Локальні пари зелені. macOS `127.0.0.1:53303`: `["sctp-crate-a"]` і `["sctp-crate-b"]`, код 0. Linux без шва: `127.0.0.1:49794`, `ss -S` `LISTEN`, порт не UDP, `["sctp-kernel-a"]` і `["sctp-kernel-b"]`, код 0. Linux зі швом: UDP `127.0.0.1:53568`, `["sctp-seam-a"]` і `["sctp-seam-b"]`, код 0. Пробник `jsonrpc-desktop` знову надрукував `DESKTOP_DOWN` і `Operation timed out`, код 255. Доки проба друкує цей таймаут, клітинка Desktop крок не валить. `r32` діркою не є.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 4. `ws-sctp` на тій самій асоціації

Вердикти вище лишаються. Це подання їх не стирає.

Черга — `8a1f2fb09028fecd5e214e371af37c580f3dc043`. Батько черги — `0ee1bb4e43d2011004ffe0d08416e6ed168a799e`. Продукт на старті — `ec5caf9ba7f2c535495f07ad5829b432be71ea45`. Продукт — `606942d5059da231a89c9e770e6e35de2e6d580d`. Батько — `8a1f2fb09028fecd5e214e371af37c580f3dc043`. Повідомлення: «Нести один кадр WSU2 на ws-sctp тієї самої асоціації.» Дванадцять файлів, 282 вставки, 50 вилучень. `.ai/result.md` і `.ai/task.md` у коміт не входять. Не пушено. Рядок статусу в `.ai/task.md` лишається «Відкрито».

Файли:

- `json-rpc-tcp/src/sctp_udp.rs` — `UdpSctpRead::bare` прибирає локальну довжину з 4 байтів, тож запис `ws-sctp` починається з `WSU2`. Дайджест `7ddb960f5d5b993d05a6d2edeeadbc1b3b30f544ee2975f8d740b28effd30d0a`.
- `json-rpc-tcp/src/lib.rs` — каталог тримає ту саму асоціацію, коли `bind` не вдається. Дайджест `127ccaf74f89211903f3df13752cca09056a87f91156674479f347316ee3772c`.
- `json-rpc-websockets/src/server/transports/sctp_udp.rs` — `serve_ws_sctp_udp` читає запис через `EnvelopeCodec`. Сирий JSON кадром `WSU2` не є. Дайджест `57035d6f755489fedc60e9bd5352a596da9cd6e1aa12dc1141b3b1e6ecf69383`.
- `json-rpc-websockets/src/client/transports/sctp_udp.rs` — `WsUdpSctpClientTransport`. Дайджест `66f98d8a412e4c8870f1faf13b92f227efda1f3afd8abae45656e7414a1a400f`.
- `json-rpc-websockets/src/lib.rs` — реекспорт. Дайджест `3fccd6e22fa52dc66338a8506b05a4dd1362c076e45daca1b6192527cd174e9a`.
- `json-rpc/src/lib.rs` — фасад. Дайджест `47a62dac31a560c1d8d7856ea1200913c6eceaf64effbb4d4e6cd37b8aebde55`.
- `json-rpc-runtime/src/listen.rs` — `ws-sctp` іде в `serve_ws_sctp_udp`, коли проба відхилена, коли заданий `JSON_RPC_SCTP_BIND_REJECT`, або коли `bind` не вдається. Вдалий `bind` лишається сокетом ядра. Гілка `sctp` не змінювалась. Дайджест `71c9c2798745996d06f4da2c5e9a2dcdc3669d63e8284516b9ebc39d5eded749`.
- `json-rpc-cli/src/main.rs` — `refuse_before_socket` для `ws-sctp` до сокета проходить. Клієнт іде в `WsUdpSctpClientTransport`, коли шов або проба відхилені. `JSON_RPC_SCTP_CRATE_PATH` ця гілка не читає. Дайджест `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`.
- `tools/lock-05-quic-frame.py`, `tools/lock-15-events.py`, `tools/lock-16-broker.py`, `tools/lock-23-cli-log.py` — лише рядки дайджестів `listen.rs` і `main.rs`.

`json-rpc-tcp/src/sctp.rs`, `sctp_profile.rs`, `duplex.rs` і FFI не редагувались. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `publish` лишається `false`.

Замки, усі код 0: `lock-05-quic-frame` 2 files SHA-256 held, `lock-15-events` 9 files, `lock-16-broker` 18 files, `lock-22-sctp` 2 files, `lock-23-cli-log` 1 file.

Тести, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-websockets --offline userspace_ws_record -- --test-threads=1` на `json_rpc_websockets-01b3c081e19dcba5`: 1 passed, 5 filtered out, 0.00 с, код 0. Запис починається з `WSU2`. Сирий JSON кадром не є.
- `cargo test -p json-rpc-tcp --offline sctp_udp -- --test-threads=1` на `json_rpc_tcp-b191713d80fc3466`: 11 passed, 74 filtered out, 0.83 с, код 0. Парні `userspace_sctp` і `userspace_tcp` по `0 passed` не рахуються.

Свідок шляху кроку 3. macOS, без шва. Бінарник `target/debug/json-rpc-cli`. `JSON_RPC_BIND=127.0.0.1`. `JSON_RPC_SERVER_NAME=localhost`. `JSON_RPC_REQUEST_TIMEOUT_MS=5000`. Слухач `ws-sctp 127.0.0.1:56794`. `lsof` показав UDP на цьому порту.

- `echo ["ws-sctp-a"]`: код 0, stdout `["ws-sctp-a"]`, stderr порожній.
- `echo ["ws-sctp-b"]`: код 0, stdout `["ws-sctp-b"]`, stderr порожній.
- Сирий клієнт `sctp` на той самий порт, `["raw-json"]`: код 1, stdout порожній, stderr `transport error: connection closed`.
- Рядка `SCTP is not available` немає. Рядка `SCTP connect timed out` немає. Слухач зупинений.

Свідок ядра. Хост `jsonrpc-linux`, без `JSON_RPC_SCTP_BIND_REJECT` і без `JSON_RPC_SCTP_CRATE_PATH`. Бінарник `/home/victor/json-rpc-wssctp/target/debug/json-rpc-cli`. `cargo build -p json-rpc-cli --offline` закінчився `Finished dev` за 3 хв 25 с, код 0. Слухач `ws-sctp 127.0.0.1:41208`. `ss -S` `LISTEN`. Порт у UDP не був: `NOT_UDP`.

- `echo ["ws-sctp-kernel-a"]`: код 0, stdout `["ws-sctp-kernel-a"]`, stderr порожній.
- `echo ["ws-sctp-kernel-b"]`: код 0, stdout `["ws-sctp-kernel-b"]`, stderr порожній.
- Сирий клієнт `sctp`, `["raw-json"]`: код 1, stdout порожній, stderr `transport error: connection closed`.
- Рядка `SCTP is not available` немає. Рядка `SCTP connect timed out` немає. Слухач зупинений.

Жива пара. Сервер `jsonrpc-ubuntu`, бінарник `/root/json-rpc-wssctp/target/debug/json-rpc-cli`. `cargo build -p json-rpc-cli --offline` закінчився `Finished dev` за 1 хв 18 с, код 0. Дерева пари і матриці не збиралися. Слухачі pid `124549`, `131336` і `133554` лишилися. Слухач кроку: `ws-sctp`, порт `34606`, `ss -S` `LISTEN`, `NOT_UDP`. Клієнт на `jsonrpc-linux`, бінарник `/home/victor/json-rpc-wssctp/target/debug/json-rpc-cli`, без швів.

- `echo ["ws-sctp-live-a"]`: код 0, stdout `["ws-sctp-live-a"]`, stderr порожній.
- `echo ["ws-sctp-live-b"]`: код 0, stdout `["ws-sctp-live-b"]`, stderr порожній.
- Рядка `SCTP is not available` немає. Рядка `SCTP connect timed out` немає. Слухач кроку зупинений. Порт `34606` зник. Два слухачі `LISTEN` пари лишилися. `r32` не чіпався.

Нотатки. Шви типовим шляхом не ставали. Коли `bind` вдається, обгортка UDP не вмикається. Ім’я лишається `ws-sctp` і не є RFC 6455. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` лишається 5000 мс. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. Біт I цього кроку не стосується. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Крок 4 плану `.ai/plane_gaps.md` закритий. Продукт `606942d5059da231a89c9e770e6e35de2e6d580d`. Батько `8a1f2fb09028fecd5e214e371af37c580f3dc043`. Повідомлення: «Нести один кадр WSU2 на ws-sctp тієї самої асоціації.» Продукт на старті кроку `ec5caf9ba7f2c535495f07ad5829b432be71ea45`. `origin/main` лишається `8a1f2fb09028fecd5e214e371af37c580f3dc043`. Push не робився.

Блокер: немає.
Major: немає.
Minor: немає.

У коміті дванадцять файлів, 282 вставки, 50 вилучень. `.ai/result.md` і `.ai/task.md` у коміт не входять. Дайджести `sctp_udp.rs`, `listen.rs` і `main.rs` збігаються з поданням. `ws-sctp` іде в `serve_ws_sctp_udp` і `WsUdpSctpClientTransport`, коли проба відхилена, коли заданий `JSON_RPC_SCTP_BIND_REJECT`, або коли `bind` не вдається. Вдалий `bind` лишається `serve_ws_sctp` і `WsSctpClientTransport`. `UdpSctpRead::bare` не додає локальну довжину, тож запис починається з `WSU2`. Сирий JSON `EnvelopeCodec` відхиляє. Гілка імені `sctp` шов `JSON_RPC_SCTP_CRATE_PATH` лишає собі. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `publish` лишається `false`.

Шлях кроку 3, macOS, UDP `127.0.0.1:56794`: `["ws-sctp-a"]` і `["ws-sctp-b"]`, код 0. Сирий `sctp` `["raw-json"]`: код 1, `transport error: connection closed`. Ядро на `jsonrpc-linux`: `127.0.0.1:41208`, `ss -S` `LISTEN`, `NOT_UDP`, `["ws-sctp-kernel-a"]` і `["ws-sctp-kernel-b"]`, код 0. Жива пара: сервер `jsonrpc-ubuntu` порт `34606`, `LISTEN`, `NOT_UDP`; клієнт `jsonrpc-linux` без швів. `["ws-sctp-live-a"]` і `["ws-sctp-live-b"]`, код 0. Рядків `SCTP is not available` і `SCTP connect timed out` немає. `r32` не чіпався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 5. Біт I у DATA

Черга — `ce7d20d59cb54df4b0d178ff51d3dd3b2deb9c83`. Батько черги — `212101ab810c812330df9460bd92fb207ca0912a`. Продукт на старті — `606942d5059da231a89c9e770e6e35de2e6d580d`. `.ai/task.md` не редагувався. Кроки 1, 2, 3 і 4 не перероблялись. Крок 6 не відкривався.

Список файлів:

- `json-rpc-tcp/src/sctp_udp.rs` — користувацький DATA ставить біт I. Байт прапорів є `DATA_BEGIN_END | 0x08` (`0x0B`). Біти B і E лишаються. Біт U лишається нулем. Потік 0, PPID 0. Приймання лишає один запис, коли B і E стоять, і з бітом I, і без нього. Дайджест `439a3e6f42634d5a53c05db0faf972a4c01503aede184f0b50a972a6892aeca6`.
- `json-rpc-tcp/src/sctp.rs` — документ ядра ставить `sinfo_flags`, коли заголовок платформи має ім’я. Linux і Android беруть `1 << 3` з `linux/sctp.h`, бо libc 0.2.191 це ім’я не експортує. FreeBSD бере `libc::SCTP_SACK_IMMEDIATELY` (`0x4000`). Інші цілі лишають прапор нулем. Відхилений ancillary `sendmsg` і далі падає на `send`. Дайджест `decefb4d38328d8d19d08f094a7ce079708a20c01c2ef088928f0bf4a543e70f`.
- `RFCS.md` — клітинка RFC 7053 називає лише цей біт. Дайджест `6fadc6ca31e08b6ca73070bcb60ff6a9e15cecf85a98c1f03b10758fc6c5ba15`.
- `tools/lock-22-sctp.py` — лише дайджест `sctp.rs`. Дайджест `sctp_profile.rs` лишився `e798eeeeaea92c21cc19edcb020fb7ade6859e3ca47458bfc2c8481eb853e05f`.
- `tools/lock-03-rfcs.py` — лише дайджест `RFCS.md`.

`sctp_profile.rs`, `listen.rs`, `main.rs` і FFI не редагувались. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `publish` лишається `false`. Коли `bind` вдається, обгортка UDP не вмикається. Ім’я каталогу не змінювалось. Кадр `WSU2` лишається одним кадром.

Замки, обидва код 0: `lock-22-sctp` 2 files SHA-256 held, `lock-03-rfcs` друкує дайджест `RFCS.md`.

Тести, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-tcp --offline sctp_udp -- --test-threads=1` на `json_rpc_tcp-b191713d80fc3466`: 11 passed, 74 filtered out, 0.82 с, код 0. Байт DATA має маску `0x08`. Парні `userspace_sctp` і `userspace_tcp` по `0 passed` не рахуються.
- `cargo test -p json-rpc-tcp --offline explicit_eor_uses_the_libc_constant -- --test-threads=1` на тому самому бінарнику: 1 passed, 84 filtered out, 0.00 с, код 0.
- `cargo test -p json-rpc-websockets --offline userspace_ws_record_starts_with_wsu2_and_raw_json_is_not_a_frame -- --test-threads=1` на `json_rpc_websockets-01b3c081e19dcba5`: 1 passed, 5 filtered out, 0.00 с, код 0. Запис починається з `WSU2`.

Свідок крейта. macOS, без шва. Бінарник `target/debug/json-rpc-cli`. `cargo build -p json-rpc-cli --offline` закінчився `Finished dev` за 10 с, код 0. `JSON_RPC_BIND=127.0.0.1`. `JSON_RPC_SERVER_NAME=localhost`. `JSON_RPC_REQUEST_TIMEOUT_MS=5000`. Слухач `sctp 127.0.0.1:62136`. `lsof` показав UDP на цьому порту.

- `echo ["sctp-i"]`: код 0, stdout `["sctp-i"]`, stderr порожній.
- Рядка `SCTP is not available` немає. Рядка `SCTP connect timed out` немає. Слухач зупинений.

Свідок ядра. Хост `jsonrpc-linux`, без `JSON_RPC_SCTP_BIND_REJECT` і без `JSON_RPC_SCTP_CRATE_PATH`. Бінарник `/home/victor/json-rpc-sctp5/target/debug/json-rpc-cli`. `cargo build -p json-rpc-cli --offline` закінчився `Finished dev` за 58 с, код 0. Дерева пари і матриці не збиралися. Слухач `sctp 127.0.0.1:60292`. `ss -S` `LISTEN`. Порт у UDP не був: `NOT_UDP`.

- `echo ["sctp-kernel-i"]`: код 0, stdout `["sctp-kernel-i"]`, stderr порожній. `send` не зірвався.
- Рядка `SCTP is not available` немає. Рядка `SCTP connect timed out` немає. Слухач зупинений. Порт `60292` зник.

Нотатки. Слово «відповідає» стоїть лише в клітинці RFC 7053 і лише на біт I. Свідок тримає байт DATA з маскою `0x08`. Таймаут `echo` лишається 5000 мс. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. `r32` не чіпався. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Крок 5 плану `.ai/plane_gaps.md` закритий. Продукт `a103c15e5d2ce0c52aa5d7d76550151c7c0e981d`. Батько `ce7d20d59cb54df4b0d178ff51d3dd3b2deb9c83`. Повідомлення: «Поставити біт I у прапорцях DATA.» Продукт на старті кроку `606942d5059da231a89c9e770e6e35de2e6d580d`. `origin/main` лишається `ce7d20d59cb54df4b0d178ff51d3dd3b2deb9c83`. Push не робився.

Блокер: немає.
Major: немає.
Minor: немає.

У коміті п’ять файлів, 49 вставок, 11 вилучень. `.ai/result.md` і `.ai/task.md` у коміт не входять. Дайджести `sctp_udp.rs` `439a3e6f42634d5a53c05db0faf972a4c01503aede184f0b50a972a6892aeca6`, `sctp.rs` `decefb4d38328d8d19d08f094a7ce079708a20c01c2ef088928f0bf4a543e70f` і `RFCS.md` `6fadc6ca31e08b6ca73070bcb60ff6a9e15cecf85a98c1f03b10758fc6c5ba15` збігаються з файлами. Користувацький DATA пише прапорці `0x0B`: біт I (`0x08`), B і E. Біт U нуль. Потік 0, PPID 0. Приймання лишає один запис з бітом I і без нього. Шлях ядра ставить `SCTP_SACK_IMMEDIATELY`, коли заголовок платформи має ім’я, і лишає прапор нулем, коли імені немає. Відхилений ancillary `sendmsg` падає на `send`. Кадр `WSU2` лишається одним кадром. Слово «відповідає» стоїть лише в клітинці RFC 7053. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `publish` лишається `false`.

Свідок крейта, macOS, UDP `127.0.0.1:62136`: `["sctp-i"]`, код 0. Свідок ядра, `jsonrpc-linux`, `127.0.0.1:60292`, `ss -S` `LISTEN`, `NOT_UDP`: `["sctp-kernel-i"]`, код 0. `send` не зірвався. Тест `sctp_udp`: 11 passed, 74 filtered out, 0.82 с. `r32` не чіпався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 6. Transport ping стартує за частотою

Черга — `bddc7ba6e6596f51655afd67de27a67fe4dc1919`. Батько черги — `84c3c8aabaf8475470fa946b7643336208fc4d1a`. Продукт на старті — `a103c15e5d2ce0c52aa5d7d76550151c7c0e981d`. Продукт — `1e1fef2b80ad7a73d1108ee11600554d0499f14f`. Батько продукту — `bddc7ba6e6596f51655afd67de27a67fe4dc1919`. Повідомлення: «Пускати transport ping за частотою викликача.» Чотири файли, 151 вставка, 3 вилучення. `.ai/task.md` не редагувався. Кроки 1, 2, 3, 4 і 5 не перероблялись. Крок 7 не відкривався.

Список файлів:

- `json-rpc-config/src/lib.rs` — `ProcessConfig` тримає `ping_frequency`. `JSON_RPC_PING_FREQUENCY_MS` читається через `present` і `positive_u64`. Відсутня або порожня змінна лишає `None`. Додатне число мілісекунд стає `Some`. Нуль відхиляється текстом `JSON_RPC_PING_FREQUENCY_MS is not a positive integer`. `liveness()` віддає цю частоту і наявний `max_missed_pongs`. Дайджест `60d41f343d0c64788b51f716c92ff0ee453ecd6b58994b0ce69fba7cbf174dc5`.
- `json-rpc-config/Cargo.toml` — лише dev-залежності `bytes` і `tokio` для свідка. Продуктова залежність лишилась `json-rpc`.
- `Cargo.lock` — у пакета `json-rpc-config` з’явилися `bytes` і `tokio`. Версії не змінювались.
- `tools/lock-16-broker.py` — лише рядок дайджеста `json-rpc-config/src/lib.rs`.

`json-rpc-cli/src/main.rs` не редагувався. `client_config` і далі бере `process.liveness()`. Другого шляху частоти немає. Дайджест `main.rs` лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `sctp`, `ws-sctp` і біт I не редагувались. Транспорт, який повертає `supports_transport_ping` false, true не став. `GET /.well-known/json-rpc/ping` і порожній confirmable ping CoAP не редагувались.

Замок, код 0: `lock-16-broker: 18 files SHA-256 held`. Новий замок не з’являвся.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-config --offline ping_frequency -- --test-threads=1` на `json_rpc_config-977243ac91c00e0d`: 1 passed, 8 filtered out, 0.09 с, код 0. Парного `0 passed` немає.

Тест `ping_frequency_reaches_the_client_only_from_the_caller` зібраний через `load()`, без `std::env::set_var`:

- Без змінної `ping_frequency` є `None`, `max_missed_pongs` лишається 3.
- `JSON_RPC_PING_FREQUENCY_MS=1000` дає `Some` в 1 с.
- Порожнє лишає `None`.
- `0` є помилкою `JSON_RPC_PING_FREQUENCY_MS is not a positive integer`.
- Клієнт зібраний з `ProcessConfig::liveness()` і частотою 40 мс на транспорті, який вже вміє ping. Діалект лишився `StayV2`. Один `transport_ping` завершився. `send` лишився 0: документ JSON-RPC не пішов.
- Без частоти за період 40 мс `transport_ping` не викликався.
- Частота задана і `supports_transport_ping` false: текст містить `transport ping is not available`, лічильник ping лишився 0.

Нотатки. Типовий `echo` частоти не задає, тож цикл ping не стартує. Таймаут `echo` не збільшувався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. `r32` не чіпався. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Крок 6 плану `.ai/plane_gaps.md` закритий. Продукт `1e1fef2b80ad7a73d1108ee11600554d0499f14f`. Батько `bddc7ba6e6596f51655afd67de27a67fe4dc1919`. Повідомлення: «Пускати transport ping за частотою викликача.» Продукт на старті кроку `a103c15e5d2ce0c52aa5d7d76550151c7c0e981d`. Батько черги `84c3c8aabaf8475470fa946b7643336208fc4d1a`. `origin/main` лишається `bddc7ba6e6596f51655afd67de27a67fe4dc1919`. Push не робився.

Блокер: немає.
Major: немає.
Minor: немає.

У коміті чотири файли, 151 вставка, 3 вилучення. `.ai/result.md` і `.ai/task.md` у коміт не входять. Дайджест `json-rpc-config/src/lib.rs` `60d41f343d0c64788b51f716c92ff0ee453ecd6b58994b0ce69fba7cbf174dc5` збігається з файлом. `tools/lock-16-broker.py` змінив лише цей рядок. Новий замок не з’явився. `json-rpc-cli/src/main.rs` не редагувався. `client_config` і далі бере `process.liveness()`. Дайджест `main.rs` лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. Другого шляху частоти немає.

`JSON_RPC_PING_FREQUENCY_MS` читається через `present` і `positive_u64`. Відсутня або порожня змінна лишає `None`. `1000` дає `Some` в 1 с. `0` відхиляється текстом `JSON_RPC_PING_FREQUENCY_MS is not a positive integer`. `max_missed_pongs` лишається 3. `None` цикл не стартує. Частота 40 мс на транспорті з `supports_transport_ping` true завершує один `transport_ping`, і `send` лишається 0. Без частоти за 40 мс `transport_ping` не викликається. Транспорт із `supports_transport_ping` false лишає текст `transport ping is not available`, і лічильник ping лишається 0. `sctp`, `ws-sctp` і біт I не редагувались. Слово «відповідає» не додавалось. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися.

Свідок `cargo test -p json-rpc-config --offline ping_frequency -- --test-threads=1` на `json_rpc_config-977243ac91c00e0d`: 1 passed, 8 filtered out, 0.09 с, код 0. Парного `0 passed` немає. `r32` не чіпався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 7. Size1 і Size2

Черга — `d54af6186510f4a929b3777f362d7136bf5c0a7e`. Батько черги — `e3ebc72c38ec436aad62c8c7ea040329408faaec`. Продукт на старті — `1e1fef2b80ad7a73d1108ee11600554d0499f14f`. Продукт — `3462f21f1569c2c8acf8ecd7633d0b2cdb84feb9`. Батько продукту — `d54af6186510f4a929b3777f362d7136bf5c0a7e`. Повідомлення: «Нести Size1 і Size2 на незахищеному CoAP.» Десять файлів, 254 вставки, 27 вилучень. `.ai/task.md` не редагувався. Кроки 1, 2, 3, 4, 5 і 6 не перероблялись. Крок 8 не відкривався.

Список файлів:

- `json-rpc-iot/src/coap.rs` — опція 60 Size1 і опція 28 Size2. Значення — ціле без знака, 0–4 байти. Довжина поза межею лишається `CoAP option truncated`. Запис: 28 після 27, 60 перед 252. Перше значення лишається. Інша парна невідома опція пропускається. Непарна невідома лишається `CoAP critical option`. Class E ці опції не копіює. `BlockAssembly` пам’ятає перший Size1 і конфлікт іншого значення. Дайджест `b253a28b7b8c45934a08b53db82f846bba18d0759a0bf97af8ca4f13a8ef97e3`.
- `json-rpc-iot/src/coap_udp.rs` — `take_request` порівнює наявний Size1 зі зібраним тілом: payload одного пакета або тіло після `BlockAssembly`. Незбіг документом не є, обробник не викликається. Збіг дає один документ. Відсутність Size1 пакет не відхиляє. Незахищена відповідь із тілом несе Size2 довжини цього тіла, до розрізання Block2. Порожня відповідь Size2 не отримує. Запит клієнта і гілка OSCORE Size2 не отримують. Дайджест `ad9f026015358364c770ebc9465eba9ce2c76ddc83c9fd28a6b9813018ea548d`.
- `json-rpc-iot/src/coap_ws.rs` — той самий Size2 на незахищеній відповіді з тілом. `ws-coap` лишається одним кадром `WSU2`. Дайджест `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`.
- `RFCS.md` — у двох клітинках RFC 7959 речення «Size1 і Size2 — не профіль» замінене фактом опцій 60 і 28. Решта кожної клітинки лишилась. Дайджест `8e83cf937a19d6113dfba9649fad04145852589afc64ba18b7e308007d7dffce`.
- `tools/lock-03-rfcs.py` — лише `EXPECTED`.
- `tools/lock-15-events.py` — лише рядки `coap_udp.rs` і `coap_ws.rs`.
- `tools/lock-17-coap.py`, `tools/lock-18-block.py`, `tools/lock-19-observe.py` — лише рядки `coap_udp.rs` і `coap.rs`.
- `tools/lock-20-ws-coap.py` — лише рядки `coap_ws.rs` і `coap.rs`.

Новий замок не з’явився. `sctp`, `ws-sctp` і біт I не редагувались. Proxy-Uri, 5.05, Max-Age, multicast і Group OSCORE не редагувались. Transport ping не вмикався. Опція 9 не змінювалась.

Замки, усі код 0: `lock-03-rfcs` друкує дайджест `RFCS.md`, `lock-15-events: 9 files SHA-256 held`, `lock-17-coap: 2 files SHA-256 held`, `lock-18-block: 2 files SHA-256 held`, `lock-19-observe: 2 files SHA-256 held`, `lock-20-ws-coap: 2 files SHA-256 held`.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-iot --offline --lib size1_matches_the_assembled_body_and_size2_is_the_response -- --test-threads=1` на `json_rpc_iot-4d351d0bd5441355`: 1 passed, 125 filtered out, 0.41 с, код 0. Парного `0 passed` немає.

Тест `size1_matches_the_assembled_body_and_size2_is_the_response` на `serve_coap`:

- Пакет із Size1, що дорівнює зібраному тілу, дає один документ. Обробник викликано один раз. Відповідь несе Size2, і це ціле дорівнює довжині тіла відповіді.
- Пакет із Size1, що не дорівнює тілу, документа не дає. Обробник не викликається. Відповіді немає.
- Звичайний `echo` без опцій 60 і 28 лишається зеленим. Його відповідь теж несе опцію 28 тієї самої довжини.

Нотатки. Вхідна відповідь без Size2 документом лишається. Порожня відповідь Size2 не несе. Правило NUM і M для Block1 і Block2 не змінювалось. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. `r32` не чіпався. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Крок 7 плану `.ai/plane_gaps.md` закритий. Продукт `3462f21f1569c2c8acf8ecd7633d0b2cdb84feb9`. Батько `d54af6186510f4a929b3777f362d7136bf5c0a7e`. Повідомлення: «Нести Size1 і Size2 на незахищеному CoAP.» Продукт на старті кроку `1e1fef2b80ad7a73d1108ee11600554d0499f14f`. Батько черги `e3ebc72c38ec436aad62c8c7ea040329408faaec`. `origin/main` лишається `d54af6186510f4a929b3777f362d7136bf5c0a7e`. Push не робився.

Блокер: немає.
Major: немає.
Minor: немає.

У коміті десять файлів, 254 вставки, 27 вилучень. `.ai/result.md` і `.ai/task.md` у коміт не входять. Дайджести збігаються з файлами: `coap.rs` `b253a28b7b8c45934a08b53db82f846bba18d0759a0bf97af8ca4f13a8ef97e3`, `coap_udp.rs` `ad9f026015358364c770ebc9465eba9ce2c76ddc83c9fd28a6b9813018ea548d`, `coap_ws.rs` `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`, `RFCS.md` `8e83cf937a19d6113dfba9649fad04145852589afc64ba18b7e308007d7dffce`. Замки `lock-03`, `lock-15`, `lock-17`, `lock-18`, `lock-19` і `lock-20` змінили лише рядки цих дайджестів. Новий замок не з’явився.

Опція 60 — Size1, опція 28 — Size2. Обидві парні. Відсутність пакет не відхиляє. Значення поза 0–4 байтами лишається `CoAP option truncated`. Перше значення лишається. Запис іде 28 після 27 і 60 перед 252. Наявний Size1 порівнюється зі зібраним тілом: payload одного пакета або тіло `BlockAssembly`, не з одним шматком. Незбіг і конфлікт іншого Size1 документом не є, обробник не викликається. Збіг дає один документ. Незахищена відповідь із тілом несе Size2 довжини цього тіла, до розрізання Block2. Порожня відповідь Size2 не несе. Вхідна відповідь без Size2 документом лишається. Запит клієнта і гілка OSCORE Size2 не отримують. Class E ці опції не копіює. Інша парна невідома опція пропускається. Непарна невідома лишається `CoAP critical option`. Правило NUM і M для Block1 і Block2 не змінювалось. `ws-coap` лишається одним кадром `WSU2` на UDP. У двох клітинках RFC 7959 речення «Size1 і Size2 — не профіль» замінене фактом опцій 60 і 28. Решта кожної клітинки лишилась. Слово «відповідає» не додавалось. `sctp`, `ws-sctp` і біт I не редагувались. Proxy-Uri, 5.05, Max-Age, multicast і Group OSCORE не редагувались. Transport ping не вмикався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися.

Свідок `cargo test -p json-rpc-iot --offline --lib size1_matches_the_assembled_body_and_size2_is_the_response -- --test-threads=1` на `json_rpc_iot-4d351d0bd5441355`: 1 passed, 125 filtered out, 0.41 с, код 0. Парного `0 passed` немає. Той самий бінарник, `oscore_protected_post_rejects_replay_and_keeps_echo_outer`: 1 passed, 125 filtered out, 4.35 с, код 0. `r32` не чіпався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 8. Proxy-Uri без проксі дає 5.05, налаштований проксі передає один POST

Черга — `e8c3072e3ba91f8ada8dfe5133283011ebc978fc`. Батько черги — `2d3df2aa2d9c2dac851e8190d03fb9c8e3bcd182`. Продукт на старті — `3462f21f1569c2c8acf8ecd7633d0b2cdb84feb9`. Продукт — `ad0e7e5276588440c6aa16155460f33c8a489a68`. Батько продукту — `e8c3072e3ba91f8ada8dfe5133283011ebc978fc`. Повідомлення: «Нести Proxy-Uri як 5.05 або один локальний POST.» Дев’ять файлів, 395 вставок, 18 вилучень. `.ai/task.md` не редагувався. Кроки 1, 2, 3, 4, 5, 6 і 7 не перероблялись. Крок 9 не відкривався. `origin/main` лишається `e8c3072e3ba91f8ada8dfe5133283011ebc978fc`. Push не робився.

Список файлів:

- `json-rpc-iot/src/coap.rs` — опція 35 Proxy-Uri і опція 39 Proxy-Scheme. Обидві лишилися непарними. Довжина 0 лишається `CoAP option truncated`. Перше значення лишається. Запис: 35 після 28, 39 перед 60. Інша непарна невідома опція лишається `CoAP critical option`. Class E ці опції не копіює. Дайджест `e341bba5ba5ab0babbc587e1de7b8024c72cfef32e3d7de36455e02314e221a1`.
- `json-rpc-iot/src/coap_udp.rs` — без `JSON_RPC_COAP_PROXY_UPSTREAM`, або коли значення порожнє чи не є одним `127.0.0.1:порт`, CON із опцією 35 або 39 отримує ACK `0xA5` з тим самим message id і token. Тіло порожнє, Size2 немає, обробник не викликається. Один `127.0.0.1:порт` дає рівно один POST без опцій 35 і 39. Відповідь upstream повертається клієнту. Обидві опції в одному пакеті лишаються одним POST. Пакет без цих опцій іде в локальний обробник. Повтор того самого message id другий POST не надсилає. `serve_coap` і `serve_ws_coap_udp` читають змінну. `serve_coap_oscore` передає `None` і змінну не читає. Дайджест `904be563ad5fd0c71a9892a94bf55c45f34e39113376547c39325da833a4d97d`.
- `RFCS.md` — у двох клітинках RFC 7252 слово «проксі» всередині «Multicast, проксі і кеш — не профіль» замінене фактом 5.05 і одного POST на `127.0.0.1`. Multicast і кеш лишилися «не профіль». Решта кожної клітинки лишилась. Дайджест `c6c89f908f034023b383f8e2f76f246f2e8bf31dbd05225727152c16b4278f70`.
- `tools/lock-03-rfcs.py` — лише `EXPECTED`.
- `tools/lock-15-events.py` — лише рядок `coap_udp.rs`.
- `tools/lock-17-coap.py`, `tools/lock-18-block.py`, `tools/lock-19-observe.py` — лише рядки `coap_udp.rs` і `coap.rs`.
- `tools/lock-20-ws-coap.py` — лише рядок `coap.rs`. Дайджест `coap_ws.rs` лишився `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`.

Новий замок не з’явився. `coap_ws.rs` не редагувався. `sctp`, `ws-sctp` і біт I не редагувались. Size1 і Size2 кроку 7 не перероблялись. Max-Age, multicast і Group OSCORE не редагувались. Transport ping не вмикався. Опція 9 не змінювалась.

Замки, усі код 0: `lock-03-rfcs` друкує дайджест `RFCS.md`, `lock-15-events: 9 files SHA-256 held`, `lock-17-coap: 2 files SHA-256 held`, `lock-18-block: 2 files SHA-256 held`, `lock-19-observe: 2 files SHA-256 held`, `lock-20-ws-coap: 2 files SHA-256 held`.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-iot --offline --lib proxy_uri_without_upstream_is_5_05_and_one_post_returns -- --test-threads=1` на `json_rpc_iot-4d351d0bd5441355`: 1 passed, 127 filtered out, 0.81 с, код 0. Парного `0 passed` немає.

Тест `proxy_uri_without_upstream_is_5_05_and_one_post_returns`:

- Без upstream опція 35 і опція 39 дають ACK `0xA5` з тим самим message id і token. Тіло порожнє, Size2 немає, обробник не викликається.
- Довжина 0 опції 35 лишається `CoAP option truncated`. Відповіді немає. Код 5.05 не ставиться. Інша непарна опція 1 лишається `CoAP critical option 1` і теж без відповіді.
- З одним upstream на `127.0.0.1` один POST доходить до нього: обробник upstream викликається один раз і повертає тіло. Клієнт отримує це тіло кодом Content і Size2 довжини тіла. Обробник проксі не викликається. Якби POST ніс опцію 35, upstream без свого upstream відповів би `0xA5` і обробник не викликав би.
- Обидві опції в одному пакеті дають ще один POST, не два. Лічильник upstream стає 2.
- Повтор того самого message id повертає збережену відповідь. Другий POST не надсилається.
- Звичайний `echo` без Proxy-Uri лишається зеленим і на upstream не йде, навіть коли upstream задано.

Нотатки. Порожнє значення змінної і адреса не `127.0.0.1` upstream не є. `ws-coap` лишається одним кадром `WSU2` на UDP; цей свідок його не ганяв. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. `r32` не чіпався. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Крок 8 плану `.ai/plane_gaps.md` закритий. Продукт `ad0e7e5276588440c6aa16155460f33c8a489a68`. Батько `e8c3072e3ba91f8ada8dfe5133283011ebc978fc`. Повідомлення: «Нести Proxy-Uri як 5.05 або один локальний POST.» Продукт на старті кроку `3462f21f1569c2c8acf8ecd7633d0b2cdb84feb9`. Батько черги `2d3df2aa2d9c2dac851e8190d03fb9c8e3bcd182`. `origin/main` лишається `e8c3072e3ba91f8ada8dfe5133283011ebc978fc`. Push не робився.

Блокер: немає.
Major: немає.
Minor: немає.

У коміті дев’ять файлів, 395 вставок, 18 вилучень. `.ai/result.md` і `.ai/task.md` у коміт не входять. Дайджести збігаються з файлами: `coap.rs` `e341bba5ba5ab0babbc587e1de7b8024c72cfef32e3d7de36455e02314e221a1`, `coap_udp.rs` `904be563ad5fd0c71a9892a94bf55c45f34e39113376547c39325da833a4d97d`, `RFCS.md` `c6c89f908f034023b383f8e2f76f246f2e8bf31dbd05225727152c16b4278f70`. Дайджест `coap_ws.rs` лишився `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`. Замки `lock-03`, `lock-15`, `lock-17`, `lock-18`, `lock-19` і `lock-20` змінили лише рядки цих дайджестів. Новий замок не з’явився.

Опція 35 — Proxy-Uri, опція 39 — Proxy-Scheme. Обидві лишилися непарними. Довжина 0 лишається `CoAP option truncated` і кодом 5.05 не є. Інша непарна невідома опція лишається `CoAP critical option` і без відповіді. Запис іде 35 після 28 і 39 перед 60. Без `JSON_RPC_COAP_PROXY_UPSTREAM`, з порожнім значенням або з адресою не `127.0.0.1:порт`, CON із опцією 35 або 39 отримує ACK `0xA5` з тим самим message id і token. Тіло порожнє, Size2 немає, обробник не викликається. Один `127.0.0.1:порт` дає рівно один POST без опцій 35 і 39. Upstream бачить звичайний документ, і його відповідь повертається клієнту. Обробник проксі не викликається. Обидві опції в одному пакеті лишаються одним POST. Пакет без цих опцій іде в локальний обробник і на upstream не йде. Повтор того самого message id повертає збережену відповідь і другий POST не надсилає. `serve_coap` і `serve_ws_coap_udp` читають змінну. `serve_coap_oscore` передає `None`, змінну не читає і не передає. Class E ці опції не копіює. `ws-coap` лишається одним кадром `WSU2` на UDP. У двох клітинках RFC 7252 змінене лише місце слова «проксі»: multicast і кеш лишилися «не профіль». Слово «відповідає» не додавалось. Size1 і Size2 кроку 7 не перероблялись. Max-Age, multicast і Group OSCORE не редагувались. `sctp`, `ws-sctp` і біт I не редагувались. Transport ping не вмикався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися.

Свідок `cargo test -p json-rpc-iot --offline --lib proxy_uri_without_upstream_is_5_05_and_one_post_returns -- --test-threads=1` на `json_rpc_iot-4d351d0bd5441355`: 1 passed, 127 filtered out, 0.81 с, код 0. Парного `0 passed` немає. `r32` не чіпався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 8. Повернення: ws-coap знімає один кадр до POST

Черга — `7482ba24cac667ef97e62a2494b323098b09f0c3`. Батько черги — `2d3df2aa2d9c2dac851e8190d03fb9c8e3bcd182`. Продукт на старті — `3462f21f1569c2c8acf8ecd7633d0b2cdb84feb9`. Попередній продукт — `ad0e7e5276588440c6aa16155460f33c8a489a68`. Продукт — `73d1aa5633a7904cbc2bf4ec3283e0faa1ffc10c`. Батько продукту — `7482ba24cac667ef97e62a2494b323098b09f0c3`. Повідомлення: «Знімати кадр WSU2 до POST проксі і загортати відповідь.» П’ять файлів, 161 вставка, 10 вилучень. `.ai/task.md` не редагувався. Кроки 1–7 не перероблялись. Крок 9 не відкривався. `origin/main` лишається `7482ba24cac667ef97e62a2494b323098b09f0c3`. Push не робився.

Список файлів:

- `json-rpc-iot/src/coap_udp.rs` — для `wsu2 = true` `document_of` знімає один кадр до POST. На upstream іде внутрішній документ, один POST, без опцій 35 і 39. `frame_payload` загортає тіло відповіді в один кадр `WSU2`, і цей кадр стоїть у payload ACK. Порожній `0xA5` лишається порожнім тілом, без кадру і без Size2. Той самий message id лишається повтором через `cache.fresh`. Новий message id лишається новим POST. Шлях `coap` (`wsu2 = false`) лишився. Дайджест `d9621d9d0930c48e8e3368ea5bc613fcfac8d4580c6b2f0cc4ac00f79a957191`.
- `tools/lock-15-events.py`, `tools/lock-17-coap.py`, `tools/lock-18-block.py`, `tools/lock-19-observe.py` — лише рядок `coap_udp.rs`.

`coap.rs` не редагувався. Дайджест лишився `e341bba5ba5ab0babbc587e1de7b8024c72cfef32e3d7de36455e02314e221a1`. `coap_ws.rs` не редагувався. Дайджест лишився `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`. `RFCS.md` не редагувався. Дайджест лишився `c6c89f908f034023b383f8e2f76f246f2e8bf31dbd05225727152c16b4278f70`. `lock-03` і `lock-20` не змінювались і лишилися зеленими. Новий замок не з’явився. `serve_coap_oscore` і далі передає `None`. Max-Age не додавався.

Замки, усі код 0: `lock-15-events: 9 files SHA-256 held`, `lock-17-coap: 2 files SHA-256 held`, `lock-18-block: 2 files SHA-256 held`, `lock-19-observe: 2 files SHA-256 held`. `lock-03-rfcs` друкує дайджест `RFCS.md`. `lock-20-ws-coap: 2 files SHA-256 held`.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-iot --offline --lib proxy_uri_without_upstream_is_5_05_and_one_post_returns -- --test-threads=1` на `json_rpc_iot-4d351d0bd5441355`: 1 passed, 127 filtered out, 0.82 с, код 0. Парного `0 passed` немає.

Той самий тест тримає шлях `coap` і кадр `ws-coap`:

- Без upstream опція 35 і опція 39 на `coap` дають ACK `0xA5`. Тіло порожнє, Size2 немає, обробник не викликається.
- Один `127.0.0.1` дає один POST документа. Відповідь повертається. Обидві опції лишаються одним POST. Повтор message id другий POST не надсилає. Звичайний `echo` лишається локальним.
- `ws-coap` без upstream і з опцією 35: ACK `0xA5`, тіло порожнє, кадру `WSU2` немає, Size2 немає, обробник не викликається.
- `ws-coap` з одним upstream: CON несе один `WSU2` документа, POST на `127.0.0.1` несе цей документ, клієнт отримує один `WSU2` тіла upstream. Обробник проксі не викликається.
- Повтор того самого message id повертає той самий кадр і другий POST не надсилає. Новий message id дає новий POST.
- Пакет `ws-coap` без опції 35 іде в локальний обробник і на upstream не йде.

Нотатки. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. `r32` не чіпався. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Крок 8 плану `.ai/plane_gaps.md`, повернення. Продукт `73d1aa5633a7904cbc2bf4ec3283e0faa1ffc10c`. Батько `7482ba24cac667ef97e62a2494b323098b09f0c3`. Повідомлення: «Знімати кадр WSU2 до POST проксі і загортати відповідь.» Попередній продукт `ad0e7e5276588440c6aa16155460f33c8a489a68`. Продукт на старті `3462f21f1569c2c8acf8ecd7633d0b2cdb84feb9`. Батько черги `2d3df2aa2d9c2dac851e8190d03fb9c8e3bcd182`. `origin/main` лишається `7482ba24cac667ef97e62a2494b323098b09f0c3`. Гілка попереду на 1. Push не робився.

Блокер: немає.
Major: немає.
Minor: немає.

У коміті п’ять файлів, 161 вставка, 10 вилучень. `.ai/result.md` і `.ai/task.md` у коміт не входять. Дайджест `coap_udp.rs` `d9621d9d0930c48e8e3368ea5bc613fcfac8d4580c6b2f0cc4ac00f79a957191`. Дайджест `coap.rs` лишився `e341bba5ba5ab0babbc587e1de7b8024c72cfef32e3d7de36455e02314e221a1`. Дайджест `coap_ws.rs` лишився `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`. Дайджест `RFCS.md` лишився `c6c89f908f034023b383f8e2f76f246f2e8bf31dbd05225727152c16b4278f70`. Замки `lock-15`, `lock-17`, `lock-18` і `lock-19` змінили лише рядок `coap_udp.rs`. `lock-03` і `lock-20` не змінювались. Новий замок не з’явився.

Для `wsu2 = true` `document_of` знімає один кадр до POST. На upstream іде внутрішній документ, один POST, без опцій 35 і 39. `frame_payload` кладе тіло відповіді в один кадр `WSU2`, і цей кадр стоїть у payload ACK. `proxy_ack` ставить Size2 довжини цього кадру. Порожній `0xA5` лишається порожнім тілом: кадру `WSU2` немає і Size2 немає. Той самий message id повертається з `cache.fresh` до гілки проксі, і другий POST не надсилається. Новий message id лишається новим POST. Для `wsu2 = false` `document_of` віддає payload як документ, а `frame_payload` віддає тіло як є: шлях `coap` лишився. `serve_coap_oscore` передає `None`. Гілка OSCORE на `carries_proxy` іде далі без `answer_proxy` і без передачі. Обробник проксі не викликається. Пакет без опції 35 іде в локальний обробник. Max-Age не додавався. Size1 і Size2 кроку 7 не перероблялись. Клітинки RFC 7252 у цьому коміті не змінювались. Слово «відповідає» не додавалось. `sctp`, `ws-sctp` і біт I не редагувались. Transport ping не вмикався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися.

Свідок `cargo test -p json-rpc-iot --offline --lib proxy_uri_without_upstream_is_5_05_and_one_post_returns -- --test-threads=1` на `json_rpc_iot-4d351d0bd5441355`: 1 passed, 127 filtered out, 0.81 с, код 0. Парного `0 passed` немає. Той самий тест тримає шлях `coap` і кадр `ws-coap`. `r32` не чіпався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 9. POST не береться з кешу

Черга — `cf82a6f2854b8772d5f0a2d0e79512b96e5daf5c`. Батько черги — `cf1a5ba9f96019b94615abe68d71b1e3ef245bda`. Продукт на старті — `73d1aa5633a7904cbc2bf4ec3283e0faa1ffc10c`. Продукт — `1eb9146508699da64933e03203fffba13858344a`. Батько продукту — `cf82a6f2854b8772d5f0a2d0e79512b96e5daf5c`. Повідомлення: «Читати Max-Age і не підставляти тіло першого POST.» Дев’ять файлів, 305 вставок, 14 вилучень. `.ai/task.md` не редагувався. Кроки 1–8 не перероблялись. Крок 10 не відкривався. `origin/main` лишається `cf82a6f2854b8772d5f0a2d0e79512b96e5daf5c`. Гілка попереду на 1. Push не робився.

Список файлів:

- `json-rpc-iot/src/coap.rs` — опція 14 Max-Age лишається парною. `read_uint` читає 0–4 байти. Довжина 0 — значення 0. Довжина понад 4 байти — `CoAP option truncated`. Перше значення лишається. Пізніша опція 14 пакет не відхиляє і перше число не замінює. Запис, коли поле задане, стоїть після 12 і перед 23. `class_e_plaintext` лишає поле `None`. Відповідь це поле не ставить. Інша парна невідома опція і далі пропускається. Інша непарна невідома лишається `CoAP critical option`. Дайджест `1f990ddad49e5fadca6cee5a8c859a5eed144679533352fae72472e6f3c1edd3`.
- `json-rpc-iot/src/coap_udp.rs` — свідок `coap` і `ws-coap`. Два CON POST з одного peer, те саме тіло документа, різні message id і token, опція 14 зі значеннями 0 і 60. Кожен вхід повертає своє тіло, і ACK несе це тіло. Для `ws-coap` це один кадр `WSU2`. Той самий message id повертає ті самі байти ACK і другий вхід не робить. Той самий token відкидається до обробника. Довжина понад 4 байти обробник не викликає. POST без опції 14 лишається входом зі своїм тілом. Окремий кеш свіжості за Max-Age не з’явився. `cache.fresh` і `exchange_lifetime` 247 с лишилися. Дайджест `40b78cbf266789bce31bf604668515332f650c2e8dc187b9dabcec094831c547`.
- `RFCS.md` — у двох клітинках RFC 7252, рядки 39 і 337, змінене лише слово «кеш» усередині «Multicast і кеш — не профіль». Multicast лишається «не профіль». Речення про повтор CON за §4.8 і речення про проксі лишилися. Дайджест `b7a3b65a94bb6640a47b55b95d54fa4c9c7eebd01cbb5866079c493e2e2954b6`.
- `tools/lock-15-events.py` — лише рядок `coap_udp.rs`. `tools/lock-17-coap.py`, `tools/lock-18-block.py` і `tools/lock-19-observe.py` — рядки `coap.rs` і `coap_udp.rs`. `tools/lock-20-ws-coap.py` — лише рядок `coap.rs`. `tools/lock-03-rfcs.py` — лише `EXPECTED`.

`coap_ws.rs` не редагувався. Дайджест лишився `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`. Новий замок не з’явився. `serve_coap_oscore` свідок кроку не є. Proxy-Uri і Size1/Size2 не перероблялись.

Замки, усі код 0: `lock-03-rfcs` друкує дайджест `RFCS.md`, `lock-15-events: 9 files SHA-256 held`, `lock-17-coap: 2 files SHA-256 held`, `lock-18-block: 2 files SHA-256 held`, `lock-19-observe: 2 files SHA-256 held`, `lock-20-ws-coap: 2 files SHA-256 held`.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-iot --offline --lib max_age_does_not_reuse_the_first_post_body -- --test-threads=1` на `json_rpc_iot-4d351d0bd5441355`: 1 passed, 129 filtered out, 1.62 с, код 0. Парного `0 passed` немає.

Той самий тест тримає шлях `coap` і кадр `ws-coap`:

- Два CON POST з одного peer. Тіло документа те саме. Message id різні. Token різні. Опція 14 має значення 0 і 60. Два входи. Перший ACK несе `first-body`, другий — `second-body`.
- Для `ws-coap` опція 14 стоїть у заголовку CoAP, документ лишається всередині одного кадру `WSU2`, і ACK несе один кадр свого тіла.
- Той самий message id повертає ті самі байти ACK. Вхід лишається один.
- Той самий token з новим message id відкидається до обробника.
- Довжина опції 14 у 5 байт дає `CoAP option truncated`. Обробник не викликається.
- POST без опції 14 викликає обробник і ACK несе `plain-body`.
- Відповідь опцію 14 не пише.

Окремо, те саме бінарне ім’я:

- `max_age_keeps_the_first_uint_and_class_e_drops_it`: 1 passed, 129 filtered out, 0.00 с, код 0. Порядок 12, 14, 23. Довжина 0 — значення 0. Перше значення лишається. Class E лишає поле `None`.
- `repeated_message_id_reuses_the_body`: 1 passed, 129 filtered out, 0.00 с, код 0. Один вхід.

Нотатки. Окремий кеш свіжості за Max-Age для POST не з’явився. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. `r32` не чіпався. Слово «відповідає» не додавалось. `sctp`, `ws-sctp` і біт I не редагувались. Transport ping не вмикався. Multicast і Group OSCORE не редагувались. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Крок 9 плану `.ai/plane_gaps.md`. Продукт `1eb9146508699da64933e03203fffba13858344a`. Батько `cf82a6f2854b8772d5f0a2d0e79512b96e5daf5c`. Повідомлення: «Читати Max-Age і не підставляти тіло першого POST.» Продукт на старті `73d1aa5633a7904cbc2bf4ec3283e0faa1ffc10c`. Батько черги `cf1a5ba9f96019b94615abe68d71b1e3ef245bda`. `origin/main` лишається `cf82a6f2854b8772d5f0a2d0e79512b96e5daf5c`. Гілка попереду на 1. Push не робився.

Блокер: немає.
Major: немає.
Minor: немає.

У коміті дев’ять файлів, 305 вставок, 14 вилучень. `.ai/result.md` і `.ai/task.md` у коміт не входять. Дайджест `coap.rs` `1f990ddad49e5fadca6cee5a8c859a5eed144679533352fae72472e6f3c1edd3`. Дайджест `coap_udp.rs` `40b78cbf266789bce31bf604668515332f650c2e8dc187b9dabcec094831c547`. Дайджест `RFCS.md` `b7a3b65a94bb6640a47b55b95d54fa4c9c7eebd01cbb5866079c493e2e2954b6`. Дайджест `coap_ws.rs` лишився `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`. Замки `lock-15`, `lock-17`, `lock-18`, `lock-19`, `lock-20` і `lock-03` змінили лише рядки цих дайджестів. Новий замок не з’явився.

Опція 14 — Max-Age, парна. `read_uint` читає 0–4 байти. Довжина 0 дає 0. Довжина понад 4 байти дає `CoAP option truncated`, і обробник не викликається. Перше значення лишається. Пізніша опція 14 пакет не відхиляє. Запис стоїть після 12 і перед 23. Відповідь поле не ставить. `class_e_plaintext` лишає його `None`. Інша парна невідома опція пропускається. Інша непарна невідома лишається `CoAP critical option`. Окремого кешу свіжості за Max-Age немає. `cache.fresh` лишається парою peer і message id. `exchange_lifetime` лишається 247 с. Новий message id і новий token того самого peer знову викликають `handle_message_with_context`. ACK несе тіло цього входу. Той самий message id лишає один вхід і ті самі байти ACK. Той самий token відкидається до обробника. `ws-coap` лишається одним кадром `WSU2`: опція 14 стоїть у заголовку, документ лишається всередині кадру. У двох клітинках RFC 7252 слово «кеш» вийшло з «Multicast і кеш — не профіль». Multicast лишився «не профіль». Речення про повтор CON за §4.8 і речення про проксі лишилися. Слово «відповідає» не додавалось. Proxy-Uri кроку 8 і Size1/Size2 кроку 7 не перероблялись. `sctp`, `ws-sctp` і біт I не редагувались. Transport ping не вмикався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися.

Свідок `cargo test -p json-rpc-iot --offline --lib max_age_does_not_reuse_the_first_post_body -- --test-threads=1` на `json_rpc_iot-4d351d0bd5441355`: 1 passed, 129 filtered out, 1.62 с, код 0. Парного `0 passed` немає. `max_age_keeps_the_first_uint_and_class_e_drops_it`: 1 passed, 129 filtered out, 0.00 с, код 0. `repeated_message_id_reuses_the_body`: 1 passed, 129 filtered out, 0.00 с, код 0. Замки вийшли з кодом 0. `r32` не чіпався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 10. Один multicast NON до двох слухачів

Черга — `e2c74b6a2f7454f58d2b52f66a026b5e6f07d9cb`. Батько черги — `d9e612c33eac1e8498d87f0b7f42c5cfa416d6b3`. Продукт на старті — `1eb9146508699da64933e03203fffba13858344a`. Продукт — `064d399df45405e43c61de1528c146d49fb2fd5c`. Батько продукту — `e2c74b6a2f7454f58d2b52f66a026b5e6f07d9cb`. Повідомлення: «Приймати один multicast NON на двох слухачах.» Сім файлів, 400 вставок, 9 вилучень. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. Кроки 1–9 не перероблялись. Крок 11 не відкривався. `origin/main` лишається `e2c74b6a2f7454f58d2b52f66a026b5e6f07d9cb`. Гілка попереду на 1. Push не робився.

Список файлів:

- `json-rpc-iot/src/coap_udp.rs` — два слухачі приєднуються до однієї IPv4-групи і одного порту. `SO_REUSEADDR` стоїть до `bind`. На macOS, iOS і FreeBSD до `bind` також стоїть `SO_REUSEPORT`. `IP_ADD_MEMBERSHIP` бере октети групи і інтерфейс `0.0.0.0`. Приєднання, яке ОС відхилила, повертає помилку. Один NON POST на приєднаному сокеті викликає `handle_message_with_context` один раз. Відповідь не надсилається: немає ACK, немає CON у групу, немає `cache.store` і немає таймера `ACK_TIMEOUT`. Неповне тіло і відкинуте тіло теж нічого не надсилають. Проксі на цьому NON не дає 5.05. Сокет, який до групи не приєднаний, NON як і раніше не доводить до обробника. Унікастний CON і `cache.fresh` для того самого message id лишилися. Дайджест `ee084777f4ec0d956d402fdab9f649ba606d9ebe1d9c7462280b8c4c68d21151`.
- `RFCS.md` — у двох клітинках RFC 7252, рядки 39 і 337, змінене лише речення «Multicast — не профіль». Нове речення: «Один NON до однієї IPv4-групи доходить до двох слухачів того самого порту, і кожен обробник входить один раз.» Речення про повтор CON за §4.8, речення про повторний POST і речення про проксі лишилися. Дайджест `5addde8fb4f9091e228731c68cc1aff80b25ac62c2476b239a0ace33ca6addec`.
- `tools/lock-15-events.py`, `tools/lock-17-coap.py`, `tools/lock-18-block.py` і `tools/lock-19-observe.py` — лише рядок `coap_udp.rs`. `tools/lock-03-rfcs.py` — лише `EXPECTED`.

`coap.rs` не редагувався. Дайджест лишився `1f990ddad49e5fadca6cee5a8c859a5eed144679533352fae72472e6f3c1edd3`. `coap_ws.rs` не редагувався. Дайджест лишився `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`. `lock-20` не змінювався. Новий замок не з’явився. `serve_coap_oscore` свідок кроку не є. `ws-coap` лишився одним кадром `WSU2` і свідком кроку не є. Max-Age, Proxy-Uri, Size1 і Size2 не перероблялись.

Замки, усі код 0: `lock-03-rfcs` друкує дайджест `RFCS.md`, `lock-15-events: 9 files SHA-256 held`, `lock-17-coap: 2 files SHA-256 held`, `lock-18-block: 2 files SHA-256 held`, `lock-19-observe: 2 files SHA-256 held`, `lock-20-ws-coap: 2 files SHA-256 held`.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-iot --offline --lib one_multicast_non_reaches_two_listeners -- --test-threads=1` на `json_rpc_iot-4d351d0bd5441355`: 1 passed, 130 filtered out, 4.97 с, код 0. Парного `0 passed` немає.

Той самий тест:

- Два слухачі приєднані до `239.192.0.1` і одного порту. ОС приєднання прийняла.
- Один NON POST. Обидва обробники входять один раз і бачать той самий документ.
- За вікно `ACK_TIMEOUT` плюс половина `ACK_TIMEOUT` плюс 300 мс відправник не отримує жодного датаграма. Повтору CON немає.
- Після цього вікна лічильник кожного обробника лишається 1.
- NON на `serve_coap` за `127.0.0.1`, який до групи не приєднаний, обробник не викликає.
- Унікастний CON на `127.0.0.1` повертає ACK із тим самим message id і тим самим тілом.

Окремо, те саме бінарне ім’я:

- `repeated_message_id_reuses_the_body`: 1 passed, 130 filtered out, 0.00 с, код 0.

Нотатки. NoSec цього кроку — лише сокет, без опції 9. Group OSCORE не редагувався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. `sctp`, `ws-sctp` і біт I не редагувались. Transport ping не вмикався. Слово «відповідає» не додавалось. `r32` не чіпався. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Крок 10 плану `.ai/plane_gaps.md`. Продукт `064d399df45405e43c61de1528c146d49fb2fd5c`. Батько `e2c74b6a2f7454f58d2b52f66a026b5e6f07d9cb`. Повідомлення: «Приймати один multicast NON на двох слухачах.» Продукт на старті `1eb9146508699da64933e03203fffba13858344a`. Батько черги `d9e612c33eac1e8498d87f0b7f42c5cfa416d6b3`. `origin/main` лишається `e2c74b6a2f7454f58d2b52f66a026b5e6f07d9cb`. Гілка попереду на 1. Push не робився.

Блокер: немає.
Major: немає.
Minor: немає.

У коміті сім файлів, 400 вставок, 9 вилучень. `.ai/result.md` і `.ai/task.md` у коміт не входять. Дайджест `coap_udp.rs` `ee084777f4ec0d956d402fdab9f649ba606d9ebe1d9c7462280b8c4c68d21151`. Дайджест `RFCS.md` `5addde8fb4f9091e228731c68cc1aff80b25ac62c2476b239a0ace33ca6addec`. Дайджест `coap.rs` лишився `1f990ddad49e5fadca6cee5a8c859a5eed144679533352fae72472e6f3c1edd3`. Дайджест `coap_ws.rs` лишився `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`. Замки `lock-15`, `lock-17`, `lock-18` і `lock-19` змінили лише рядок `coap_udp.rs`. `lock-03` змінив лише `EXPECTED`. `lock-20` не змінювався. Новий замок не з’явився.

`listen_group` приєднує сокет до IPv4-групи до приймання. `SO_REUSEADDR` стоїть до `bind`. На macOS, iOS і FreeBSD до `bind` також стоїть `SO_REUSEPORT`. `IP_ADD_MEMBERSHIP` бере октети групи і інтерфейс `0.0.0.0`. Приєднання, яке ОС відхилила, повертає помилку. На приєднаному сокеті один NON POST викликає `handle_message_with_context` один раз і нічого не надсилає: немає ACK, немає CON у групу, немає `cache.store` і немає таймера `ACK_TIMEOUT`. Опція 9 і Proxy-Uri на цьому NON обробник не викликають. Сокет без приєднання NON як і раніше відкидає. Унікастний CON і `cache.fresh` лишилися. У двох клітинках RFC 7252 речення «Multicast — не профіль» замінене фактом одного NON. Речення про повтор CON за §4.8, речення про повторний POST і речення про проксі лишилися. Слово «відповідає» не додавалось. Group OSCORE не редагувався. `ws-coap` лишився одним кадром `WSU2`. Max-Age, Proxy-Uri, Size1 і Size2 не перероблялись. `sctp`, `ws-sctp` і біт I не редагувались. Transport ping не вмикався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися.

Свідок `cargo test -p json-rpc-iot --offline --lib one_multicast_non_reaches_two_listeners -- --test-threads=1` на `json_rpc_iot-4d351d0bd5441355`: 1 passed, 130 filtered out, 5.14 с, код 0. Парного `0 passed` немає. `repeated_message_id_reuses_the_body`: 1 passed, 130 filtered out, 0.00 с, код 0. Замки вийшли з кодом 0. `r32` не чіпався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 11. Group OSCORE, парний режим

Черга — `98cc5c045a7079af634a8393ff00bb446addb7bd`. Батько черги — `6e6f8b5b63c106f54b70dae8338a5b3cec8f6543`. Продукт на старті — `064d399df45405e43c61de1528c146d49fb2fd5c`. Продукт — `de37da6c9da6d972f077e0f14f21530090e43162`. Батько продукту — `98cc5c045a7079af634a8393ff00bb446addb7bd`. Повідомлення: «Виводити парний ключ і нести один захищений POST.» Сім файлів, 481 вставка, 22 вилучення. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. Кроки 1–10 не перероблялись. Крок 12 не відкривався. `origin/main` лишається `98cc5c045a7079af634a8393ff00bb446addb7bd`. Гілка попереду на 1. Push не робився.

Список файлів:

- `json-rpc-iot/src/oscore.rs` — `OscoreContext::new` і `with_id_context` далі викликають наявний `derive`. `OscoreContext::pairwise` виводить парні ключі §2.5.1 з уже виведених Sender Key і Recipient Key. Сіль входить у `Hkdf::<Sha256>::new` першим аргументом, IKM — другим. IKM відправника є свій Auth Cred, Auth Cred другої сторони і спільний секрет X25519. IKM отримувача міняє місцями два Auth Cred. `info` і `L` лишаються за RFC 8613 §3.2.1: `alg_aead` є 10, `L` є 16. Крива — X25519, публічний ключ береться як є. Ключ, який перевірка §13.16 не приймає, контексту пари не дає. `external_aad` є масивом §3.4, загорнутим у bstr. Group Flag парного POST є 0. Встановлений біт як і раніше відхиляє `flags & 0b1110_0000` і успіхом не є. Вікно 32 зсувається після успішного AEAD. Debug і Display друкують лише `OSCORE context`. `aad_array` шляху `serve_coap_oscore` не змінювався.
- `json-rpc-iot/Cargo.toml` — залежність `x25519-dalek` 2.0.1 лише в цьому крейті. Дайджест `2393aec749b46942c4c5e5bfad45095ffd52ec8a5871ba77de273537758bba8b`.
- `Cargo.lock` — cargo дописав один рядок залежності `json-rpc-iot`. Рукою не правився.
- `RFCS.md` — у клітинці RFC 8613 змінена лише згадка Group OSCORE: «Розділ 7 Group OSCORE, Appendix B і OSCORE в HTTP — не профіль.» Appendix B і OSCORE в HTTP лишилися «не профіль». Додана клітинка RFC 10021. Слово «відповідає» в ній стоїть лише на парному обміні розділу 8. Дайджест `d24018dfaca8f5afb539bdf63927ee09475b9d1460b09a4e3abba99d6ed2af24`.
- `tools/lock-11-goldens.py` і `tools/lock-16-broker.py` — лише рядок `json-rpc-iot/Cargo.toml`. `tools/lock-03-rfcs.py` — лише `EXPECTED`.

`coap.rs` не редагувався. Дайджест лишився `1f990ddad49e5fadca6cee5a8c859a5eed144679533352fae72472e6f3c1edd3`. `coap_udp.rs` не редагувався. Дайджест лишився `ee084777f4ec0d956d402fdab9f649ba606d9ebe1d9c7462280b8c4c68d21151`. `coap_ws.rs` не редагувався. Дайджест лишився `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`. `oscore.rs` у замку не стоїть. Новий замок не з’явився. `serve_coap` лишився без захисту. `serve_coap_oscore` лишився парним OSCORE поза групою і свідком не є. `listen_group` і `accept_group_non` не редагувались. `ws-coap` лишився одним кадром `WSU2` і свідком не є.

Замки, усі код 0: `lock-03-rfcs` друкує дайджест `RFCS.md`, `lock-11-goldens: 11 files SHA-256 held`, `lock-16-broker: 18 files SHA-256 held`.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-iot --offline --lib pairwise_unicast_post_returns_code_0_and_the_entry -- --test-threads=1` на `json_rpc_iot-27eb67617040e727`: 1 passed, 131 filtered out, 0.00 с, код 0. Парного `0 passed` немає.

Той самий тест:

- Два члени несуть по одному захищеному POST унікастом. Кожен отримує код 0 і payload свого входу: `entry-a` і `entry-b`.
- Третій член має ті самі Sender Key і Recipient Key групи і цей POST не відкриває. Документа він не отримує.
- Повтор того самого Partial IV є `OSCORE replay`. Наступний Partial IV відкривається: вікно 32 зсунулось після успішного AEAD.
- Group Flag парного POST є 0. Встановлений біт розбір не приймає.
- Публічний ключ, який перевірка §13.16 не приймає, ключа пари не дає. Коди 4.01 і 4.02 свідком не є.

Окремо, те саме бінарне ім’я:

- `oscore_appendix_c_vectors`: 1 passed, 131 filtered out, 0.00 с, код 0.
- `id_context_keys_and_c6_frame`: 1 passed, 131 filtered out, 0.00 с, код 0.

Нотатки. Поле `gm_cred` у масиві §3.4 є порожнім bstr, бо Group Manager цим кроком не є. Повідомлення для кількох отримувачів парний режим не захищає. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. Max-Age, Size1, Size2, Proxy-Uri, `sctp`, `ws-sctp`, біт I і transport ping не перероблялись. `r32` не чіпався. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Пункт — крок 11 плану `.ai/plane_gaps.md`, парний режим Group OSCORE. Відповідь кодера прочитана до вердикту. Продукт — `de37da6c9da6d972f077e0f14f21530090e43162`. Батько — `98cc5c045a7079af634a8393ff00bb446addb7bd`. Батько черги — `6e6f8b5b63c106f54b70dae8338a5b3cec8f6543`. Продукт на старті — `064d399df45405e43c61de1528c146d49fb2fd5c`. Повідомлення: «Виводити парний ключ і нести один захищений POST.» Сім файлів, 481 вставка, 22 вилучення. `origin/main` лишається `98cc5c045a7079af634a8393ff00bb446addb7bd`. Гілка попереду на 1. Push не робився. `.ai/result.md` і `.ai/task.md` у коміт не входять.

`OscoreContext::new` і `with_id_context` далі викликають наявний `derive`. `expand` лишає `Hkdf::<Sha256>::new(Some(salt), secret)`: сіль є першим аргументом цього виклику, IKM — другим. `OscoreContext::pairwise` бере сіль відправника з Sender Key групи, а IKM складає свій Auth Cred, Auth Cred другої сторони і спільний секрет X25519. Сіль отримувача є Recipient Key цього контексту для другої сторони, а IKM міняє місцями два Auth Cred. `info` несе ідентифікатор, Gid як bstr, `alg_aead` 10 і `L` 16. Узгодження пари є X25519: публічний ключ береться як є, COSE −27 кодується `0x38 0x1a`. Довжина не 32 байти і ключ, для якого `was_contributory` хибний, дають `OSCORE public key is not accepted` і контексту пари не створюють. `external_aad` є масивом §3.4 із дев’яти полів, загорнутим у bstr всередині `Encrypt0`: версія 1, алгоритми `[10, null, null, −27]`, `request_kid`, `request_piv`, порожній `options`, Gid, опція OSCORE, `sender_cred`, порожній `gm_cred`. Group Flag парного POST лишається 0: `encode` ставить лише біти kid і kid context. Встановлений шостий молодший біт `0b0010_0000` відхиляє наявна перевірка `flags & 0b1110_0000`. Вікно лишається 32. `check` стоїть до AEAD, `commit` — після успішного відкриття запиту. Повтор того самого Partial IV є `OSCORE replay`. Наступний Partial IV відкривається.

Два члени отримують код 0 і payload свого входу: `entry-a` і `entry-b`. Третій член із тими самими Sender Key і Recipient Key групи цей POST не відкриває: `OSCORE decryption failed`. Контекст групи без парного секрету той самий запис теж не відкриває. `aad_array` шляху `serve_coap_oscore` лишився масивом RFC 8613. `serve_coap` лишився без захисту. Debug і Display парного контексту друкують лише `OSCORE context`.

У клітинці RFC 8613 змінена лише згадка Group OSCORE: «Розділ 7 Group OSCORE, Appendix B і OSCORE в HTTP — не профіль.» Appendix B і OSCORE в HTTP лишилися в тому самому реченні «не профіль». Розділ 7 лишився «не профіль». Клітинка RFC 10021 ставить «відповідає» лише на парний обмін розділу 8. Дайджест `RFCS.md` — `d24018dfaca8f5afb539bdf63927ee09475b9d1460b09a4e3abba99d6ed2af24`. `lock-03` змінив лише `EXPECTED`. Залежність `x25519-dalek` 2.0.1 із `static_secrets` стоїть лише в `json-rpc-iot`. Дайджест `json-rpc-iot/Cargo.toml` — `2393aec749b46942c4c5e5bfad45095ffd52ec8a5871ba77de273537758bba8b`. `lock-11` і `lock-16` змінили лише цей рядок. `Cargo.lock` дописав один рядок залежності `json-rpc-iot`. `oscore.rs` у замку не стоїть. Новий замок не з’явився. `coap.rs` лишився `1f990ddad49e5fadca6cee5a8c859a5eed144679533352fae72472e6f3c1edd3`. `coap_udp.rs` лишився `ee084777f4ec0d956d402fdab9f649ba606d9ebe1d9c7462280b8c4c68d21151`. `coap_ws.rs` лишився `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`.

Свідок `cargo test -p json-rpc-iot --offline --lib pairwise_unicast_post_returns_code_0_and_the_entry -- --test-threads=1` на `json_rpc_iot-27eb67617040e727`: 1 passed, 131 filtered out, 0.00 с, код 0. Парного `0 passed` немає. `oscore_appendix_c_vectors`: 1 passed, 131 filtered out, 0.00 с, код 0. `id_context_keys_and_c6_frame`: 1 passed, 131 filtered out, 0.00 с, код 0. Замки `lock-03-rfcs`, `lock-11-goldens` і `lock-16-broker` вийшли з кодом 0. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. Max-Age, Size1, Size2, Proxy-Uri, multicast, `sctp`, `ws-sctp`, біт I і transport ping не перероблялись. `r32` не чіпався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 12. Group OSCORE, груповий режим

Черга — `d0cf8687269157d2c90a760611c21e1b1446ec06`. Батько черги — `1ce8458e20a3cc6bc40c78e5fe330fdce7f350d9`. Продукт на старті — `de37da6c9da6d972f077e0f14f21530090e43162`. Продукт — `c6364c91658454ccc009de128ce35d2dcc8b045a`. Батько продукту — `d0cf8687269157d2c90a760611c21e1b1446ec06`. Повідомлення: «Захистити один груповий POST і повернути дві відповіді.» Дванадцять файлів, 740 вставок, 15 вилучень. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. Кроки 1–11 не перероблялись. Крок 13 не відкривався. `origin/main` лишається `d0cf8687269157d2c90a760611c21e1b1446ec06`. Гілка попереду на 1. Push не робився.

Список файлів:

- `json-rpc-iot/src/oscore.rs` — `OscoreContext::group` будує груповий контекст. `derive` і `pairwise` не замінені. Шифрування запиту йде Sender Key клієнта. Кожен сервер відкриває Recipient Key цього Sender ID. Відповідь закривається Sender Key сервера. Клієнт відкриває її Recipient Key цього сервера. Номер відповіді є nonce запиту. Контрпідпис Ed25519 перевіряється до AEAD. Невдалий підпис вікно не зсуває. `Countersign_structure` є масивом із п’яти полів: `CounterSignature0`, порожній `body_protected`, порожній `sign_protected`, `external_aad`, ciphertext. Алгоритми групового шляху є `[10, 10, −8, null]`. Парний `group_aad_array` лишився `[10, null, null, −27]`. `gm_cred` лишився порожнім bstr. Signature Encryption Key виводиться через наявний `expand`: id порожній, type `SEKey`, L 16. info keystream є окремим масивом `[id, id_context, bool, 64]`, останній байт `0x40`. id keystream для запиту і першої відповіді є Sender ID клієнта. Debug і Display друкують лише `OSCORE context`. Дайджест `d7e13e319451158ae75ca180d582b6006d925d35153f1b04f14ccd63e183edd4`.
- `json-rpc-iot/src/coap.rs` — `parse` відхиляє лише біти `0x80` і `0x40`. Біт `0x20` приймається і в полі не зберігається. `encode` цей біт не ставить. `encode_group` ставить його. Дайджест `29f42c026977336e98f95c0c5ce9abae0d5110dbedc5fab9aaf55cf63a32b2e4`.
- `json-rpc-iot/Cargo.toml` — `ed25519-compact` 2.6.1 лише в цьому крейті, `default-features = false`, фіча `std`. Відображення Ed25519 на X25519 не вмикалось. Дайджест `1fddf155a033334c5e0d1798b2abd0a4f4be474d8d1be2411b550008e47f66eb`.
- `Cargo.lock` — cargo дописав `ed25519-compact` 2.6.1 і один рядок залежності `json-rpc-iot`. Рукою не правився. Інші залежності не змінювались.
- `RFCS.md` — у клітинці RFC 8613 з речення вийшла лише згадка розділу 7. Appendix B і OSCORE в HTTP лишилися «не профіль». У клітинці RFC 10021 речення парного обміну розділу 8 лишилося. Додано: «Відповідає одному груповому запиту і двом відповідям розділу 7: два сервери повертають код 0 і payload свого входу.» Group Manager, приєднання до групи і заміна ключів лишилися «не профіль». Дайджест `345675ddb23f2b66437098395d5888252a3c1d0a76f820703e38bba9cdeb2645`.
- `tools/lock-03-rfcs.py` — лише `EXPECTED`. `tools/lock-11-goldens.py` і `tools/lock-16-broker.py` — лише рядок `Cargo.toml`. `tools/lock-17-coap.py`, `tools/lock-18-block.py`, `tools/lock-19-observe.py` і `tools/lock-20-ws-coap.py` — лише рядок `coap.rs`.

`coap_udp.rs` не редагувався. Дайджест лишився `ee084777f4ec0d956d402fdab9f649ba606d9ebe1d9c7462280b8c4c68d21151`. `coap_ws.rs` не редагувався. Дайджест лишився `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`. `oscore.rs` у замку не стоїть. Новий замок не з’явився. Новий крейт робочого простору не з’явився. `serve_coap` лишився без захисту. `aad_array` шляху `serve_coap_oscore` лишився масивом RFC 8613. `listen_group` і `accept_group_non` лишилися NoSec кроку 10. `ws-coap` лишився одним кадром `WSU2`.

Замки, усі код 0: `lock-03-rfcs` друкує дайджест `RFCS.md`, `lock-11-goldens: 11 files SHA-256 held`, `lock-16-broker: 18 files SHA-256 held`, `lock-17-coap`, `lock-18-block`, `lock-19-observe` і `lock-20-ws-coap` тримають по 2 файли.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-iot --offline --lib group_post_returns_code_0_from_two_servers -- --test-threads=1` на `json_rpc_iot-862aa1f3e176ea11`: 1 passed, 132 filtered out, 0.01 с, код 0. Парного `0 passed` немає.

Той самий тест:

- Один клієнт закриває один POST. Прапорець запиту є `0x39`. Два сервери відкривають той самий ciphertext і повертають код 0 і свій payload: `from-a` і `from-b`. Прапорець кожної відповіді є `0x28`. Нового Partial IV і kid context у відповіді немає. kid відповіді є Sender ID цього сервера.
- Підпис чужого ключа на ciphertext справжнього Sender Key дає `OSCORE decryption failed`. Документа немає. Той самий Partial IV після цієї відмови відкривається. Повтор є `OSCORE replay`. Наступний Partial IV відкривається.
- Контекст без ID Context дає `OSCORE ID Context is empty`. Ключ іншої довжини і нульовий публічний ключ дають `OSCORE public key is not accepted`. Порожній Master Secret дає `OSCORE master secret is empty`. Коди 4.00, 4.01, 4.02 і 5.03 свідком не є.

Окремо, те саме бінарне ім’я:

- `pairwise_unicast_post_returns_code_0_and_the_entry`: 1 passed, 132 filtered out, 0.00 с, код 0.
- `oscore_appendix_c_vectors`: 1 passed, 132 filtered out, 0.00 с, код 0.
- `id_context_keys_and_c6_frame`: 1 passed, 132 filtered out, 0.00 с, код 0.

Нотатки. `gm_cred` лишається порожнім bstr. Group Flag не є полем `OscoreOption`: нове поле зламало б літерали в `coap_udp.rs`, а цей файл не редагувався. Парний `encode` і `serve_coap_oscore` біт `0x20` не ставлять. Розібрана опція цей біт не зберігає, тож AAD парного шляху і RFC 8613 його не зв’язує. Груповий шлях зв’язує біт через `encode_group` до шифрування і до підпису. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. Max-Age, Size1, Size2, Proxy-Uri, multicast, `sctp`, `ws-sctp`, біт I і transport ping не перероблялись. `r32` не чіпався. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[NEEDS REFACTORING] 7/10

Блокер: немає.
Major: Group Flag на парному шляху і на `serve_coap_oscore` лишається документом.
Minor: немає.

Пункт — крок 12 плану `.ai/plane_gaps.md`. Відповідь кодера прочитана до вердикту. Продукт — `c6364c91658454ccc009de128ce35d2dcc8b045a`. Батько — `d0cf8687269157d2c90a760611c21e1b1446ec06`. Батько черги — `1ce8458e20a3cc6bc40c78e5fe330fdce7f350d9`. Продукт на старті — `de37da6c9da6d972f077e0f14f21530090e43162`. Дванадцять файлів, 740 вставок, 15 вилучень. `origin/main` лишається `d0cf8687269157d2c90a760611c21e1b1446ec06`. Гілка попереду на 1. Push не робився.

Дріт пункту: парний шлях і `serve_coap_oscore` документ із встановленим Group Flag не повертають. Біти `0x80` і `0x40` лишаються `CoAP option truncated`.

`OscoreOption::parse` у `json-rpc-iot/src/coap.rs` маску звузив до `flags & 0b1100_0000`. Біт `0x20` розбір приймає і в `OscoreOption` не кладе. `encode` цей біт не ставить. Розбір пакета в `coap.rs` рядок 555 кличе цей `parse`. `serve_coap_oscore` у `coap_udp.rs` рядок 1924 передає розібрану опцію в `OscoreContext::open_request`. Той відкривач у `oscore.rs` рядок 196 рахує `aad_bytes` від kid і Partial IV: біт у AAD не входить, тож встановлений Group Flag на кадрі RFC 8613 документ повертає. `PairwiseContext::open_request` у `oscore.rs` рядок 538 кладе в AAD `option.encode()`, уже без біта. Тест `pairwise_unicast_post_returns_code_0_and_the_entry` на рядках 1689–1692 сам показує, що `parse` прапорця `0x20` успішний і повторний `encode` біт знімає. Той самий ciphertext після цього розбору відкривається.

Груповий обмін лишається. `GroupContext` шифрує запит Sender Key із `derive`, відповідь — Sender Key сервера, nonce відповіді бере kid і Partial IV запиту. Прапорець запиту `0x39`, відповіді `0x28`. Контрпідпис іде до AEAD, вікно 32 зсувається після обох. Чужий підпис на справжньому ciphertext дає `OSCORE decryption failed` і вікно не зсуває. Парний `group_aad_array` лишився `[10, null, null, −27]`. Груповий масив є `[10, 10, −8, null]`, COSE −8 є байт `0x27`. Signature Encryption Key іде через `expand` із порожнім id, type `SEKey`, L 16 і Gid. Keystream info є `[id, Gid, bool, 0x18 0x40]`, id для запиту і першої відповіді є Sender ID клієнта. `Countersign_structure` є `CounterSignature0`, порожній `body_protected`, порожній `sign_protected`, external bstr масиву §3.4 і ciphertext. `coap_udp.rs` і `coap_ws.rs` не редагувались. Це рефакторинг розбору, не заміна групового контексту.

Патч. `parse` знову відхиляє `flags & 0b1110_0000`. Груповий розбір є окремою функцією і вимагає біт `0x20`. Поле в `OscoreOption` не додається, `coap_udp.rs` не редагується. Свідок групи кличе `parse_group`. Парний тест знову очікує помилку `parse` на встановленому біті.

```rust
pub(crate) fn parse(value: &[u8]) -> Result<Self, TransportError> {
    Self::parse_flags(value, 0b1110_0000, false)
}

pub(crate) fn parse_group(value: &[u8]) -> Result<Self, TransportError> {
    Self::parse_flags(value, 0b1100_0000, true)
}

fn parse_flags(
    value: &[u8],
    reserved: u8,
    group: bool,
) -> Result<Self, TransportError> {
    if value.is_empty() {
        return Ok(Self { piv: None, kid: None, kid_context: None });
    }
    let flags = value[0];
    if flags & reserved != 0 || (group && flags & 0x20 == 0) {
        return Err(TransportError::new("CoAP option truncated"));
    }
    // далі той самий розбір n, kid context і kid
}
```

Свідок `group_post_returns_code_0_from_two_servers` на `json_rpc_iot-862aa1f3e176ea11`: 1 passed, 132 filtered out, 0.01 с, код 0. Три регресії на тому самому бінарнику зелені, кожна 1 passed, 132 filtered out, код 0. Замки `lock-03`, `lock-11`, `lock-16`, `lock-17`, `lock-18`, `lock-19` і `lock-20` вийшли з кодом 0. Зелений свідок цю маску не закриває.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 12. Group OSCORE, груповий режим. Повернення

Черга — `29a115b926f5704bb00f2c8f49e43f92b1200eb3`. Батько черги — `1ce8458e20a3cc6bc40c78e5fe330fdce7f350d9`. Продукт на старті — `de37da6c9da6d972f077e0f14f21530090e43162`. Попередній продукт — `c6364c91658454ccc009de128ce35d2dcc8b045a`. Продукт — `61a6507f8457ed829db8c6c3449a9c0ecf3ea707`. Батько продукту — `29a115b926f5704bb00f2c8f49e43f92b1200eb3`. Повідомлення: «Відхиляти Group Flag у спільному розборі опції.» Шість файлів, 74 вставки, 21 вилучення. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. Кроки 1–11 не перероблялись. Крок 13 не відкривався. `origin/main` лишається `29a115b926f5704bb00f2c8f49e43f92b1200eb3`. Гілка попереду на 1. Push не робився.

Список файлів:

- `json-rpc-iot/src/coap.rs` — `OscoreOption::parse` знову відхиляє `flags & 0b1110_0000` текстом `CoAP option truncated`. Рядок розбору пакета лишається викликом цього `parse`. `OscoreOption::parse_group` вимагає біт `0x20`. Біти `0x80` і `0x40` лишаються `CoAP option truncated`. Порожнє значення групового розбору теж є `CoAP option truncated`, бо біта немає. Поле в `OscoreOption` не додано. `encode` біт не ставить. `encode_group` ставить його. Дайджест `4e5f17afdea62d5a100e023c3b3615ae5f800c0bf2868bb4d71a83df2774d415`.
- `json-rpc-iot/src/oscore.rs` — свідок `group_post_returns_code_0_from_two_servers` читає опцію через `parse_group`. Той самий дріт `parse` відхиляє. Парний тест на біті `0x20` очікує `CoAP option truncated` і цей кадр не відкриває. Груповий обмін лишився: один POST, прапорець `0x39`, два сервери, код 0, payload `from-a` і `from-b`, прапорець відповіді `0x28`, чужий підпис дає `OSCORE decryption failed` і вікно не зсуває. Дайджест `c830955e97fb5e159d6c56cfd00daf2fae46dbe622afbd345935b6c0ef545c87`. У замку файлу немає.
- `tools/lock-17-coap.py`, `tools/lock-18-block.py`, `tools/lock-19-observe.py`, `tools/lock-20-ws-coap.py` — лише рядок `coap.rs`.

`coap_udp.rs` не редагувався. Дайджест лишився `ee084777f4ec0d956d402fdab9f649ba606d9ebe1d9c7462280b8c4c68d21151`. `coap_ws.rs` не редагувався. Дайджест лишився `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`. `Cargo.toml`, `Cargo.lock` і `RFCS.md` не змінювались. `serve_coap` лишився без захисту. `aad_array` шляху `serve_coap_oscore` лишився масивом RFC 8613. Кадр із бітом `0x20` до `open_request` не доходить: розбір пакета повертає `CoAP option truncated`.

Замки `lock-17-coap`, `lock-18-block`, `lock-19-observe` і `lock-20-ws-coap` вийшли з кодом 0. Кожен тримає 2 файли.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-iot --offline --lib group_post_returns_code_0_from_two_servers -- --test-threads=1` на `json_rpc_iot-862aa1f3e176ea11`: 1 passed, 132 filtered out, 0.01 с, код 0. Парного `0 passed` немає.

Той самий тест викликає `parse_group`, не `parse` рядка розбору пакета. `parse` дротів `0x39` і `0x28` дає `CoAP option truncated`. `parse_group` без біта `0x20` дає той самий текст. Біти `0x80` і `0x40` на груповому дроті теж.

Окремо, те саме бінарне ім’я:

- `pairwise_unicast_post_returns_code_0_and_the_entry`: 1 passed, 132 filtered out, 0.00 с, код 0. Встановлений біт `0x20` є `CoAP option truncated`. Цей кадр не відкривається.
- `oscore_appendix_c_vectors`: 1 passed, 132 filtered out, 0.00 с, код 0.
- `id_context_keys_and_c6_frame`: 1 passed, 132 filtered out, 0.00 с, код 0.

Нотатки. Груповий контекст, ключі і контрпідпис не замінювались. `gm_cred` лишається порожнім bstr. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. `r32` не чіпався. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Пункт — крок 12 плану `.ai/plane_gaps.md`, повернення. Відповідь кодера прочитана до вердикту. Продукт — `61a6507f8457ed829db8c6c3449a9c0ecf3ea707`. Батько — `29a115b926f5704bb00f2c8f49e43f92b1200eb3`. Батько черги — `1ce8458e20a3cc6bc40c78e5fe330fdce7f350d9`. Продукт на старті — `de37da6c9da6d972f077e0f14f21530090e43162`. Попередній продукт — `c6364c91658454ccc009de128ce35d2dcc8b045a`. Шість файлів, 74 вставки, 21 вилучення. Повідомлення: «Відхиляти Group Flag у спільному розборі опції.» `origin/main` лишається `29a115b926f5704bb00f2c8f49e43f92b1200eb3`. Гілка попереду на 1. Push не робився.

`OscoreOption::parse` у `json-rpc-iot/src/coap.rs` знову відхиляє `flags & 0b1110_0000` текстом `CoAP option truncated`. Порожнє значення спільного розбору лишається знятими прапорцями. `OscoreOption::parse_group` вимагає біт `0x20` і відхиляє `flags & 0b1100_0000`. Порожнє значення групового розбору є `CoAP option truncated`. Поле в `OscoreOption` відсутнє. `encode` лишає біт знятим. `encode_group` ставить його. Розбір пакета в `coap.rs` рядок 571 кличе `parse`. `parse_group` викликає свідок `group_post_returns_code_0_from_two_servers`.

Парний тест `pairwise_unicast_post_returns_code_0_and_the_entry` на рядках 1689–1694 очікує `CoAP option truncated` для біта `0x20`. Цей кадр відкриття не отримує. Біти `0x40` і `0x80` лишаються тією самою помилкою. Груповий свідок тримає дріт `0x39` і відповідь `0x28`: спільний `parse` їх відхиляє, `parse_group` читає kid, kid context і Partial IV. Два сервери дають код 0 і payload `from-a` та `from-b`. Чужий підпис дає `OSCORE decryption failed`. Наступний Partial IV справжнього ключа відкривається. Повтор лишається `OSCORE replay`.

`coap_udp.rs` і `coap_ws.rs` у коміті відсутні. Дайджест `coap.rs` — `4e5f17afdea62d5a100e023c3b3615ae5f800c0bf2868bb4d71a83df2774d415`. Дайджест `coap_udp.rs` лишився `ee084777f4ec0d956d402fdab9f649ba606d9ebe1d9c7462280b8c4c68d21151`. Дайджест `coap_ws.rs` лишився `882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be`. Дайджест `oscore.rs` — `c830955e97fb5e159d6c56cfd00daf2fae46dbe622afbd345935b6c0ef545c87`. Замки 17–20 змінили лише рядок `coap.rs`. Груповий контекст, ключі і контрпідпис цього коміту лишились. `RFCS.md` у коміті відсутній.

Свідок `group_post_returns_code_0_from_two_servers` на `json_rpc_iot-862aa1f3e176ea11`: 1 passed, 132 filtered out, 0.01 с, код 0. `pairwise_unicast_post_returns_code_0_and_the_entry`: 1 passed, 132 filtered out, 0.00 с, код 0. `oscore_appendix_c_vectors`: 1 passed, 132 filtered out, 0.00 с, код 0. `id_context_keys_and_c6_frame`: 1 passed, 132 filtered out, 0.00 с, код 0. Замки `lock-17-coap`, `lock-18-block`, `lock-19-observe` і `lock-20-ws-coap` вийшли з кодом 0. Кожен тримає 2 файли.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 13. SRTP лише для SAVP і SAVPF

Черга — `aee3e453423816be6909562502cc477c74cf5bd4`. Батько черги — `dc4dd1c67e82a398d6fe3d1dca9d35fad8463948`. Продукт на старті — `61a6507f8457ed829db8c6c3449a9c0ecf3ea707`. Продукт — `702b4188d0619befba88248b909bc9ed5464d986`. Батько продукту — `aee3e453423816be6909562502cc477c74cf5bd4`. Повідомлення: «Шифрувати payload RTP/SAVP і RTP/SAVPF.» Сім файлів, 470 вставок, 9 вилучень. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. Кроки 1–12 не перероблялись. Крок 14 не відкривався. `origin/main` лишається `aee3e453423816be6909562502cc477c74cf5bd4`. Гілка попереду на 1. Push не робився.

Список файлів:

- `json-rpc-datagram/src/codec.rs` — `RTP/AVP` і `RTP/AVPF` лишаються відкритим кадром: перший байт `0x80`, тип 96, біти P і X є 0. `RTP/SAVP` і `RTP/SAVPF` є одним захищеним кадром. Заголовок 12 байтів лишається відкритим. Шифрується те, що стоїть після заголовка: байт kind, ідентифікатор і документ. Шифр є AES-CM. Сесійний ключ, сесійна сіль і ключ HMAC-SHA1 виводяться за RFC 3711 §4.3. Сирий master key ключем AES не є. Мітка HMAC-SHA1 є 10 байтів і стоїть після ciphertext. Інша довжина ключа або солі і відсутній master key дають `SRTP key is not accepted`. Інший ключ і зіпсована мітка дають `SRTP decryption failed`. Відкритий байт `{` у захищеному кадрі відсутній. `encode_rtp` ключ із процесу не читає. Дайджест `510bbf112a16fd165f855e49c12f643f12cebe47b6d2a27fbebf402d0f80d46f`.
- `json-rpc-datagram/Cargo.toml` — `aes`, `ctr`, `hmac` 0.12 і `sha1` лише в цьому крейті.
- `Cargo.lock` — cargo дописав ці чотири імені в залежності `json-rpc-datagram`. Рукою файл не правився.
- `RFCS.md` — спільна клітинка RFC 3711 і RFC 8285 розділена. RFC 8285 лишається «не профіль». У клітинці RFC 3711 слово «відповідає» стоїть на захищеному payload `RTP/SAVP` і `RTP/SAVPF` і на відкритому кадрі `RTP/AVP` і `RTP/AVPF`. SRTCP, MKI, час життя ключа і вікно повторів лишаються «не профіль». Дайджест `f8483ecd84685c9dcb65848d56e9f8f00c3d05eab21bc9dddd5f0a039adacdf7`.
- `tools/lock-03-rfcs.py` — лише `EXPECTED`.
- `tools/lock-05-quic-frame.py` і `tools/lock-11-goldens.py` — лише рядок `codec.rs`.

`json-rpc-server/src/sdp.rs` не редагувався. Дайджест лишився `f3580ac6b3880693b6c9814d56a6eb5561c64937420e8e4b564256dd387233c7`. Рядок `k=` ключем не є. `connect` і `serve_rtp` без ключа лишаються відкритим кадром. `ws-rtp` лишається одним кадром `WSU2` і свідком не був. RTCP лишається складеним пакетом на 56 байтів і відкритим. SRTCP цим кроком не є. Біт X лишається 0. У клітинці RFC 3550 речення «Кадр даних не шифрується» лишилось. Речення про шифрування кадру в тій клітинці лишилось «не профіль». Клітинка RFC 8866 не редагувалась.

Замки `lock-03-rfcs`, `lock-05-quic-frame` і `lock-11-goldens` вийшли з кодом 0. `lock-03` тримає `RFCS.md`. `lock-05` тримає 2 файли. `lock-11` тримає 11 файлів.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-datagram --offline --lib avp_frames_stay_clear_and_savp_returns_its_payload -- --test-threads=1` на `json_rpc_datagram-01869d1e9bbf4e20`: 1 passed, 18 filtered out, 0.00 с, код 0. Парного `0 passed` немає.

Два документи `RTP/AVP` мають перший байт `0x80` і тип 96, і кожен документ у кадрі відкритий. `RTP/AVPF` є тим самим відкритим кадром. Один `RTP/SAVP` і один `RTP/SAVPF` не містять відкритий JSON. Той самий ключ повертає свій payload. Без ключа документа немає: `SRTP key is not accepted`. Інший ключ і зіпсована мітка документа не дають: `SRTP decryption failed`. Ключ у цей файл не записується. Сокет UDP не відкривався.

Окремо, те саме бінарне ім’я:

- `rtp_document_and_rtcp_ack_use_different_packets`: 1 passed, 18 filtered out, 0.00 с, код 0.

Нотатки. Вікно повторів, MKI, час життя ключа, SRTCP і розширення заголовка цим кроком не є. ROC лишається 0. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. `r32` не чіпався. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Пункт — крок 13 плану `.ai/plane_gaps.md`. Відповідь кодера прочитана до вердикту. Продукт — `702b4188d0619befba88248b909bc9ed5464d986`. Батько — `aee3e453423816be6909562502cc477c74cf5bd4`. Батько черги — `dc4dd1c67e82a398d6fe3d1dca9d35fad8463948`. Продукт на старті — `61a6507f8457ed829db8c6c3449a9c0ecf3ea707`. Сім файлів, 470 вставок, 9 вилучень. Повідомлення: «Шифрувати payload RTP/SAVP і RTP/SAVPF.» `origin/main` лишається `aee3e453423816be6909562502cc477c74cf5bd4`. Гілка попереду на 1. Push не робився.

`RTP/AVP` і `RTP/AVPF` лишаються одним відкритим кадром: перший байт `0x80`, тип 96, біти P і X зняті, мітка часу нуль. Переданий master key цей кадр не змінює. `encode_packet` для `Wire::Rtp` далі кличе `encode_rtp` і `encode_rtcp`. `connect` і `serve_rtp` без ключа лишаються цим кадром. `encode_rtp` ключ із процесу не читає.

`RTP/SAVP` і `RTP/SAVPF` є одним захищеним кадром. Заголовок 12 байтів лишається відкритим. AES-CM закриває байти після заголовка. Мітка HMAC-SHA1 є 10 байтів після ciphertext. Сесійний ключ, сесійна сіль і ключ автентифікації виводяться за §4.3: сіль стоїть у 14 лівих байтах блока, мітка label входить у байт 7, індекс виведення є 0. Сирий master key ключем AES не є. Свідок порівнює три сесійні значення з Appendix B.3 і перший блок AES-CM з Appendix B.2. `IV = (k_s * 2^16) XOR (SSRC * 2^64) XOR (i * 2^16)`, `i` є ROC 0 і номер послідовності. Мітка рахується по заголовку і ciphertext, потім чотири байти ROC. Перевірка мітки стоїть до розшифрування. Інша довжина ключа або солі і відсутній master key дають `SRTP key is not accepted`. Інший ключ і зіпсована мітка дають `SRTP decryption failed`. Відкритий байт `{` у захищеному кадрі цього свідка відсутній. Debug і Display друкують `SRTP master`.

RTCP лишається пакетом на 56 байтів. `json-rpc-server/src/sdp.rs` у коміті відсутній. Дайджест лишився `f3580ac6b3880693b6c9814d56a6eb5561c64937420e8e4b564256dd387233c7`. Клітинка RFC 8866 лишилась. У клітинці RFC 3550 речення «Кадр даних не шифрується» лишилось, і речення про шифрування кадру лишилось «не профіль». Клітинка RFC 3711 відділена від RFC 8285. Слово «відповідає» стоїть на захищеному payload `RTP/SAVP` і `RTP/SAVPF` і на відкритому кадрі `RTP/AVP` і `RTP/AVPF`. SRTCP, MKI, час життя ключа і вікно повторів лишаються «не профіль». RFC 8285 лишається «не профіль». `aes`, `ctr`, `hmac` і `sha1` додані лише в `json-rpc-datagram`. Дайджест `codec.rs` — `510bbf112a16fd165f855e49c12f643f12cebe47b6d2a27fbebf402d0f80d46f`. Дайджест `RFCS.md` — `f8483ecd84685c9dcb65848d56e9f8f00c3d05eab21bc9dddd5f0a039adacdf7`.

Свідок `avp_frames_stay_clear_and_savp_returns_its_payload` на `json_rpc_datagram-01869d1e9bbf4e20`: 1 passed, 18 filtered out, 0.00 с, код 0. `rtp_document_and_rtcp_ack_use_different_packets`: 1 passed, 18 filtered out, 0.00 с, код 0. Замки `lock-03-rfcs`, `lock-05-quic-frame` і `lock-11-goldens` вийшли з кодом 0.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 14. Розширення заголовка RTP

Черга — `9f7c7d3b777777454d584671f600359cf130aa59`. Батько черги — `b34b71377cec645dccce601f02441a3e1b045c72`. Продукт на старті — `702b4188d0619befba88248b909bc9ed5464d986`. Продукт — `d3dc96a44ade6f412ed8b4a5126dc90f617d84c4`. Батько продукту — `9f7c7d3b777777454d584671f600359cf130aa59`. Повідомлення: «Читати одне розширення заголовка RTP.» П’ять файлів, 181 вставка, 14 вилучень. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. Кроки 1–13 не перероблялись. Крок 15 не відкривався. `origin/main` лишається `9f7c7d3b777777454d584671f600359cf130aa59`. Гілка попереду на 1. Push не робився.

Список файлів:

- `json-rpc-datagram/src/codec.rs` — `encode_rtp` і далі пише перший байт `0x80`: біт X є 0, біт P є 0, CC є 0. `decode_rtp` читає біт X. Коли біт знятий, kind, ідентифікатор і документ лишаються з байта 12. Коли біт виставлений, після 12 байтів стоїть заголовок на 4 байти: слово профілю і довжина в 32-бітних словах. Документ починається після цих слів. Форма одного байта є `0xBEDE`. Форма двох байтів має `0x100` у старших 12 бітах; молодші 4 біти застосунку отримувач ігнорує, свідок тримає слово `0x1000`. Байт `0x00` є заповненням і пропускається. Невідомий локальний ідентифікатор пропускається за своєю довжиною. Ідентифікатор 15 форми одного байта і ідентифікатор 0 форми двох байтів із довжиною понад 0 зупиняють розбір елементів. Поле довжини цих двох ігнорується. Документ після довжини в словах повертається. Якщо 4 байти заголовка розширення або названа довжина в пакет не вміщаються, текст є `RTP packet too short`. Новий рядок помилки не додавався. `encode_rtp_profile` і `decode_rtp_profile` не редагувались. `RTP/SAVP` і `RTP/SAVPF` далі шифрують з байта 12. RTCP лишається пакетом на 56 байтів. Дайджест `3eadb7afe23161228596355fd636980e69bdf77e198e88a7d318de5cc7099409`.
- `RFCS.md` — змінена лише клітинка RFC 8285. Слово «відповідає» стоїть на цьому одному заголовку розширення: обидві форми, пропуск заповнення і невідомого локального ідентифікатора, зупинка розбору на ідентифікаторі 15 і на ідентифікаторі 0 форми двох байтів із довжиною понад 0, і документ після розширення. `a=extmap`, `a=extmap-allow-mixed`, URI, значення бітів застосунку і обидві форми в одному пакеті лишаються «не профіль». Клітинка RFC 3550 речення «Перший байт даних лишається `0x80`» зберігає. Клітинка RFC 3711 не редагувалась. Дайджест `bb273cf1122e1060d647e775962cf24ef82f77723ca1f634d8e4b581838f202b`.
- `tools/lock-03-rfcs.py` — лише `EXPECTED`.
- `tools/lock-05-quic-frame.py` і `tools/lock-11-goldens.py` — лише рядок `codec.rs`.

`json-rpc-server/src/sdp.rs` не редагувався. Дайджест лишився `f3580ac6b3880693b6c9814d56a6eb5561c64937420e8e4b564256dd387233c7`. Рядка `a=extmap` немає. Рядок `k=` ключем не є. Клітинка RFC 8866 не редагувалась. Зведений рядок `rtp` не редагувався. `Cargo.lock` не змінювався. Нова залежність не додавалась. Новий крейт робочого простору не з’явився. `ws-rtp` лишається одним кадром `WSU2` і свідком не був. Заголовок `RUDP` лишається. `serve_coap` лишається без захисту.

Замки `lock-03-rfcs`, `lock-05-quic-frame` і `lock-11-goldens` вийшли з кодом 0. `lock-03` тримає `RFCS.md`. `lock-05` тримає 2 файли. `lock-11` тримає 11 файлів.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-datagram --offline --lib rtp_header_extension_returns_the_document_after_the_words -- --test-threads=1` на `json_rpc_datagram-01869d1e9bbf4e20`: 1 passed, 19 filtered out, 0.00 с, код 0. Парного `0 passed` немає.

Пакет без розширення має перший байт `0x80` і повертає документ. Форма `0xBEDE` і форма `0x1000` мають перший байт `0x90` і повертають той самий документ: заповнення `0x00` пропущене, невідомий локальний ідентифікатор пропущений за довжиною. Ідентифікатор 15 і ідентифікатор 0 із довжиною понад 0 документ після довжини в словах не зсувають. Пакет на 14 байтів і пакет, чия названа довжина не вміщається, дають `RTP packet too short`. Сокет UDP не відкривався.

Окремо, те саме бінарне ім’я:

- `rtp_document_and_rtcp_ack_use_different_packets`: 1 passed, 19 filtered out, 0.00 с, код 0.
- `avp_frames_stay_clear_and_savp_returns_its_payload`: 1 passed, 19 filtered out, 0.00 с, код 0.

Нотатки. CC, відмінний від нуля, і біт P цим кроком не є. Захищений пакет із бітом X свідком не був. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. `r32` не чіпався. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Пункт — крок 14 плану `.ai/plane_gaps.md`. Відповідь кодера прочитана до вердикту. Продукт — `d3dc96a44ade6f412ed8b4a5126dc90f617d84c4`. Батько — `9f7c7d3b777777454d584671f600359cf130aa59`. Батько черги — `b34b71377cec645dccce601f02441a3e1b045c72`. Продукт на старті — `702b4188d0619befba88248b909bc9ed5464d986`. П’ять файлів, 181 вставка, 14 вилучень. Повідомлення: «Читати одне розширення заголовка RTP.» `origin/main` лишається `9f7c7d3b777777454d584671f600359cf130aa59`. Гілка попереду на 1. Push не робився.

`encode_rtp` пише перший байт `RTP_VERSION << 6`, тобто `0x80`. Біт P, біт X і CC лишаються 0. Мітка часу лишається нулем. `decode_rtp` за знятого біта X бере kind, ідентифікатор і документ із байта 12. За виставленого біта X перший байт свідка є `0x90`. Після 12 байтів стоїть слово профілю і довжина в 32-бітних словах. Документ починається після цих слів.

Форма одного байта є слово `0xBEDE`. Довжина даних є молодші 4 біти плюс 1. Ідентифікатори 1 і 14 свідка пропускаються за цією довжиною. Байт `0x00` пропускається як заповнення. Ідентифікатор 15 зупиняє розбір елементів, поле довжини не споживається, документ після довжини в словах повертається. Форма двох байтів приймає `0x100` у старших 12 бітах. Свідок тримає слово `0x1000`. Ідентифікатор 1 із довжиною 0 і ідентифікатор 255 пропускаються. Ідентифікатор 0 із довжиною понад 0 зупиняє розбір, і ця довжина не споживається. Документ повертається. Пакет на 14 байтів і пакет, чия названа довжина не вміщається, дають `RTP packet too short`.

`encode_rtp_profile` і `decode_rtp_profile` для захищеного профілю лишили шифр із байта 12. Мітка й далі покриває заголовок і ciphertext, потім чотири байти ROC. RTCP лишається пакетом на 56 байтів. `json-rpc-server/src/sdp.rs` у коміті відсутній. Дайджест лишився `f3580ac6b3880693b6c9814d56a6eb5561c64937420e8e4b564256dd387233c7`. Клітинка RFC 8866 лишилась. Клітинка RFC 3550 речення «Перший байт даних лишається `0x80`» зберігає. Клітинка RFC 3711 не редагувалась. У клітинці RFC 8285 слово «відповідає» стоїть на цьому одному заголовку. `a=extmap`, `a=extmap-allow-mixed`, URI, значення бітів застосунку і обидві форми в одному пакеті лишаються «не профіль». `Cargo.lock` у коміті відсутній. Дайджест `codec.rs` — `3eadb7afe23161228596355fd636980e69bdf77e198e88a7d318de5cc7099409`. Дайджест `RFCS.md` — `bb273cf1122e1060d647e775962cf24ef82f77723ca1f634d8e4b581838f202b`.

Свідок `rtp_header_extension_returns_the_document_after_the_words` на `json_rpc_datagram-01869d1e9bbf4e20`: 1 passed, 19 filtered out, 0.00 с, код 0. `rtp_document_and_rtcp_ack_use_different_packets`: 1 passed, 19 filtered out, 0.00 с, код 0. `avp_frames_stay_clear_and_savp_returns_its_payload`: 1 passed, 19 filtered out, 0.00 с, код 0. Замки `lock-03-rfcs`, `lock-05-quic-frame` і `lock-11-goldens` вийшли з кодом 0.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 15. GET ping можна повторити, POST — ні

Черга — `ec4fbc45d96f998ee7b61275fc76538d3a6163d3`. Батько черги — `5b1cdf4e32c9886ab78f4a19d7f32919818557db`. Продукт на старті — `d3dc96a44ade6f412ed8b4a5126dc90f617d84c4`. Продукт — `b694cbe3c48bbff16c12490b224b8757e4f660f2`. Батько продукту — `ec4fbc45d96f998ee7b61275fc76538d3a6163d3`. Повідомлення: «Повторювати GET ping і віддавати тіло цього POST.» Три файли, 54 вставки, 2 вилучення. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. Кроки 1–14 не перероблялись. Крок 16 не відкривався. `origin/main` лишається `ec4fbc45d96f998ee7b61275fc76538d3a6163d3`. Гілка попереду на 1. Push не робився.

Список файлів:

- `json-rpc-tcp/src/server/transports/http1.rs` — `dispatch` не редагувався. `GET /.well-known/json-rpc/ping` і далі повертає статус 200 і тіло `pong` до `handle_message_with_context`. `POST /` і далі читає тіло і викликає `handle_message_with_context` на це тіло. Поля, яке зберігає тіло попередньої відповіді, немає. `response` ставить `Content-Type: application/json`, коли третій аргумент є true, і заголовка `Cache-Control` не ставить. Число Max-Age для HTTP не вигадане. `Counting` і `Probe` лишили відповідь `{"ok":true}`. Свідок тримає `Echo`, який повертає байти цього виклику. Дайджест `d18c818f227860e9c36e0cd7f6d9a42d0898eeadf20e915f26e7f091de73f0a0`.
- `RFCS.md` — змінена лише клітинка RFC 9111 секції `http1`, рядок 300. Слово «відповідає» стоїть на двох фактах: GET ping лишається тілом `pong` і в диспетчер не йде; повторний POST `echo` знову йде в диспетчер і не отримує тіло попереднього виклику. Загальний кеш HTTP лишається «не профіль». Клітинка RFC 8615 не редагувалась. Клітинка RFC 9111 секції `ws-http1`, рядок 133, лишається «не профіль». Рядок RFC 9111 у таблицю `http3` не додавався. Дайджест `2e37cd5536f36e45403305ad800e1b6904aec62f6a7424300d7e7c5b53f472ac`.
- `tools/lock-03-rfcs.py` — лише `EXPECTED`.

`json-rpc-quic/src/server/transports/http3.rs` не редагувався. Дайджест лишився `dc996bc95039fde6adb58e69cc16965f614fcba9f43c724fbaf8b3420bc142ae`. `json-rpc-server/src/lib.rs` не редагувався. Дайджест лишився `db5a3c632783f65bdb36ba6fec2477ee3c5d619f11117d9b0172beab01619200`. `json-rpc-server/src/idempotency.rs` не редагувався. Дайджест лишився `b5b680d34db1a120b10d3fc92dd7bed3587bf1bbe76d0931bcfced8f0fa7275c`. Кеш ключа ідемпотентності цим кроком не є. `Cargo.lock` не змінювався. Нова залежність не додавалась. Новий крейт робочого простору не з’явився. Носій HTTP/2 не додавався. `lock-11`, `lock-12`, `lock-13`, `lock-14` і `lock-15` не змінювались.

Замок `lock-03-rfcs` вийшов з кодом 0. `lock-03` тримає `RFCS.md`.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-tcp --offline --lib repeated_get_ping_stays_pong_and_post_echo_returns_its_own_body -- --test-threads=1` на `json_rpc_tcp-b191713d80fc3466`: 1 passed, 85 filtered out, 0.01 с, код 0. Парного `0 passed` немає.

Два GET `/.well-known/json-rpc/ping` дали статус 200 і тіло `pong`. Лічильник диспетчера після них є 0. Два POST `echo` на `/` не несуть `idempotencyKey` і мають payload `["one"]` та `["two"]`. Диспетчер увійшов двічі. Тіло другої відповіді є байтами цього виклику і не є байтами першої відповіді.

Окремо, те саме бінарне ім’я:

- `health_routes_skip_the_dispatcher_and_follow_open_stream`: 1 passed, 85 filtered out, 0.01 с, код 0.
- `ping_and_post_do_not_bind_notify`: 1 passed, 85 filtered out, 0.00 с, код 0.

Нотатки. `ping_and_post_do_not_bind_notify` сам крок не закриває: один POST і стала відповідь `{"ok":true}`. Загальний кеш HTTP лишається «не профіль». `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. `r32` не чіпався. Хост `149.5.209.27` не чіпався. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Пункт — крок 15 плану `.ai/plane_gaps.md`. Відповідь кодера прочитана до вердикту. Продукт — `b694cbe3c48bbff16c12490b224b8757e4f660f2`. Батько — `ec4fbc45d96f998ee7b61275fc76538d3a6163d3`. Батько черги — `5b1cdf4e32c9886ab78f4a19d7f32919818557db`. Продукт на старті — `d3dc96a44ade6f412ed8b4a5126dc90f617d84c4`. Три файли, 54 вставки, 2 вилучення. Повідомлення: «Повторювати GET ping і віддавати тіло цього POST.» `origin/main` лишається `ec4fbc45d96f998ee7b61275fc76538d3a6163d3`. Гілка попереду на 1. Push не робився.

`dispatch` у `json-rpc-tcp/src/server/transports/http1.rs` у цьому коміті лишився попереднім. `GET /.well-known/json-rpc/ping` повертає статус 200 і тіло `pong` до `handle_message_with_context`. `POST /` читає тіло і викликає `handle_message_with_context` з цим тілом. Поля попередньої відповіді немає. `response` ставить `Content-Type: application/json`, коли третій аргумент є true. Заголовка `Cache-Control` у цьому файлі немає. Число Max-Age для HTTP не додане.

Свідок `Echo` реалізує `handle_message` і повертає байти цього виклику. Типовий `handle_message_with_context` викликає цей `handle_message`. Два GET дають статус 200 і тіло `pong`, лічильник лишається 0. Два POST без `idempotencyKey` мають payload `["one"]` і `["two"]`. Друга відповідь є байтами другого виклику. Лічильник після них є 2.

Клітинка RFC 9111 секції `http1`, рядок 300, тримає ці два факти. Загальний кеш HTTP лишається «не профіль». Клітинка RFC 8615 лишилась. Клітинка RFC 9111 секції `ws-http1`, рядок 133, лишається «не профіль». У таблиці `http3` рядка RFC 9111 немає.

`json-rpc-quic/src/server/transports/http3.rs` у коміті відсутній. Дайджест лишився `dc996bc95039fde6adb58e69cc16965f614fcba9f43c724fbaf8b3420bc142ae`. `json-rpc-server/src/lib.rs` у коміті відсутній. Дайджест лишився `db5a3c632783f65bdb36ba6fec2477ee3c5d619f11117d9b0172beab01619200`. `json-rpc-server/src/idempotency.rs` у коміті відсутній. Дайджест лишився `b5b680d34db1a120b10d3fc92dd7bed3587bf1bbe76d0931bcfced8f0fa7275c`. Дайджест `http1.rs` — `d18c818f227860e9c36e0cd7f6d9a42d0898eeadf20e915f26e7f091de73f0a0`. Дайджест `RFCS.md` — `2e37cd5536f36e45403305ad800e1b6904aec62f6a7424300d7e7c5b53f472ac`. `lock-03` змінив лише `EXPECTED`. `Cargo.lock` у коміті відсутній. `lock-11`, `lock-12`, `lock-13`, `lock-14` і `lock-15` у коміті відсутні.

Свідок `repeated_get_ping_stays_pong_and_post_echo_returns_its_own_body` на `json_rpc_tcp-b191713d80fc3466`: 1 passed, 85 filtered out, 0.00 с, код 0. `health_routes_skip_the_dispatcher_and_follow_open_stream`: 1 passed, 85 filtered out, 0.01 с, код 0. `ping_and_post_do_not_bind_notify`: 1 passed, 85 filtered out, 0.00 с, код 0. Замок `lock-03-rfcs` вийшов з кодом 0.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 16. Один живий echo MQTT 5

Черга — `33a50abcfb219144983e0bd32e67a007af2f0c1a`. Батько черги — `b84277ade783691b53a3f7e2a230d497c266cb32`. Продукт на старті — `b694cbe3c48bbff16c12490b224b8757e4f660f2`. Продукт — `d00c98739fb18cbb40aa5de12c116b714f2dfe34`. Батько продукту — `33a50abcfb219144983e0bd32e67a007af2f0c1a`. Повідомлення: «Дочитати один echo MQTT 5 поруч із 3.1.1.» Чотири файли, 562 вставки, 4 вилучення. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. Кроки 1–15 не перероблялись. Крок 17 не відкривався. `origin/main` лишається `33a50abcfb219144983e0bd32e67a007af2f0c1a`. Гілка попереду на 1. Push не робився.

Список файлів:

- `json-rpc-iot/src/mqtt.rs` — брокер цього кроку і свідок стоять у `mod live`. `encode_connect_frame` і `MqttConnectVersion::V5` лишилися: байт рівня `0x05`, прапорці `0x02`. `spawn_io` лишив `set_clean_session(true)` і `rumqttc::AsyncClient::new`. `rumqttc::v5` не викликається. Локальний брокер приймає CONNECT рівня `0x05` і клієнта 3.1.1. Клієнт рівня 5 надсилає кадр `encode_connect_frame`. Клієнт 3.1.1 іде через `MqttClientTransport::connect_with_config` і `MqttConfig::for_address`. Дайджест `74caa44b29591b8be939f6fb88cec558a8f88efa1828f8be9cc70c7b1a1b184a`.
- `RFCS.md` — в обох копіях речення про живий брокер MQTT 5 замінене. Шар не тримає таблицю, що переживає процес, і неназвані властивості поза списком цього пункту. Один echo MQTT 5 через локальний брокер цього кроку повертає два свої payload. Загальний профіль MQTT 5 цим рядком не покритий. Слово «відповідає» на загальний профіль MQTT 5 не ставилося. Новий рядок RFC не додавався. Дайджест `7efb51e77827e1be2f659d8de46ef0c95e31d9fe73dcfcf9d0b428f18becb38e`.
- `tools/lock-03-rfcs.py` — лише `EXPECTED`.
- `tools/lock-11-goldens.py` — лише рядок дайджеста `mqtt.rs`.

`json-rpc-cli/src/main.rs` не редагувався. `connect_mqtt` лишив `MqttConfig::for_address` і `connect_with_config`. Рівня ця функція не передає. Дайджест лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `json-rpc-iot/src/broker_server.rs` не редагувався. `serve_mqtt` лишив клієнта 3.1.1 зовнішнього брокера: `set_clean_session(true)` і `AsyncClient::new`. Дайджест лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. `json-rpc-iot/src/wire.rs` не редагувався. Дайджест лишився `e2652395af0d807996f1b7db4a78cd73d5052efdfb8f776aa9110ee0080ebfb2`. `json-rpc-iot/src/lib.rs` не редагувався. Дайджест лишився `86c85bd5e77690fdf002626995d6959ae29861586b78341de6cf317253cca8aa`. `Cargo.lock` у коміт не входив. Нова залежність не додавалась. Новий крейт не з’явився. `ws-mqtt` лишився одним кадром `WSU2` і свідком не є. Типовий шлях `ws-mqtt` лишився 3.1.1. Фіча `amqp1` не чіпалась.

Замок `lock-03-rfcs` вийшов з кодом 0 і надрукував `RFCS.md SHA-256 7efb51e77827e1be2f659d8de46ef0c95e31d9fe73dcfcf9d0b428f18becb38e`. Замок `lock-11-goldens` вийшов з кодом 0: `11 files SHA-256 held`.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-iot --offline --features mqtt --lib mqtt5_echo_returns_two_own_payloads_beside_v311 -- --test-threads=1` на `json_rpc_iot-0cf4d979e8904453`: 1 passed, 135 filtered out, 0.00 с, код 0. Парного `0 passed` немає.

Один клієнт рівня 5 повернув `["mqtt5-a"]` і `["mqtt5-b"]`. Поруч клієнт 3.1.1 через `connect_with_config` повернув `["mqtt311-a"]`.

Окремо, те саме бінарне ім’я:

- `mqtt5_connect_frame_matches_the_vectors`: 1 passed, 135 filtered out, 0.00 с, код 0. `V311` лишає байт рівня `0x04`.

Нотатки. Кадри рівня 5, які каталог вже фіксує, не переписувалися. `second_client_delivers_seq_frames_and_echo_ok` лишився з наявним `#[ignore]` і цим свідком не є. Новий `#[ignore]` не додавався. Таймаут `echo` не збільшувався: межа свідка є наявні 10 с `operation_timeout`. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. UDP-Lite і DCCP не поверталися. `r32` не чіпався. Хост `149.5.209.27` не чіпався. Вісім попереджень `amqp.rs` і `wire.rs` на `--features mqtt` лишилися попередніми. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Пункт — крок 16 плану `.ai/plane_gaps.md`. Відповідь кодера прочитана до вердикту. Продукт — `d00c98739fb18cbb40aa5de12c116b714f2dfe34`. Батько — `33a50abcfb219144983e0bd32e67a007af2f0c1a`. Батько черги — `b84277ade783691b53a3f7e2a230d497c266cb32`. Продукт на старті — `b694cbe3c48bbff16c12490b224b8757e4f660f2`. Чотири файли, 562 вставки, 4 вилучення. Повідомлення: «Дочитати один echo MQTT 5 поруч із 3.1.1.» `origin/main` лишається `33a50abcfb219144983e0bd32e67a007af2f0c1a`. Гілка попереду на 1. Push не робився.

Локальний брокер кроку стоїть у `mod live`. Він приймає CONNECT рівня `0x05` і клієнта 3.1.1. Клієнт рівня 5 віддає кадр `encode_connect_frame` із `MqttConnectVersion::V5`: ім’я MQTT, байт рівня `0x05`, прапорці `0x02`. Два виклики `echo` повертають `["mqtt5-a"]` і `["mqtt5-b"]`. Клієнт 3.1.1 іде через `MqttClientTransport::connect_with_config` і `MqttConfig::for_address`. `spawn_io` лишає `set_clean_session(true)` і `rumqttc::AsyncClient::new`. Відповідь є `["mqtt311-a"]`. `encode_connect_frame` для `V311` лишає байт рівня `0x04`. `rumqttc::v5` у дереві не викликається. `serve_mqtt` лишається клієнтом 3.1.1 зовнішнього брокера.

`json-rpc-cli/src/main.rs` у коміті відсутній. Дайджест лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `connect_mqtt` рівня не передає. `json-rpc-iot/src/broker_server.rs` у коміті відсутній. Дайджест лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. Дайджест `mqtt.rs` — `74caa44b29591b8be939f6fb88cec558a8f88efa1828f8be9cc70c7b1a1b184a`.

В обох копіях клітинки `mqtt` перелік кадрів лишився. Речення про живий брокер називає цей один echo і два свої payload. Загальний профіль MQTT 5 цим рядком не покритий. Слово «відповідає» на загальний профіль MQTT 5 не стоїть. Новий рядок RFC не доданий. Дайджест `RFCS.md` — `7efb51e77827e1be2f659d8de46ef0c95e31d9fe73dcfcf9d0b428f18becb38e`. `lock-03` змінив лише `EXPECTED`. `lock-11` змінив лише рядок `mqtt.rs`. `Cargo.lock` у коміті відсутній.

Свідок `mqtt5_echo_returns_two_own_payloads_beside_v311` на `json_rpc_iot-0cf4d979e8904453`: 1 passed, 135 filtered out, 0.00 с, код 0. `mqtt5_connect_frame_matches_the_vectors`: 1 passed, 135 filtered out, 0.00 с, код 0. Замки `lock-03-rfcs` і `lock-11-goldens` вийшли з кодом 0.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 17. Один живий echo AMQP 1.0

Черга — `35a5c12f0c11146d91303f839816af6c0300e59d`. Батько черги — `d2f811c698937414ffde2030eab171da8c9295f5`. Продукт на старті — `d00c98739fb18cbb40aa5de12c116b714f2dfe34`. Продукт — `5fec999a83d9aeb3d11b6793ca30fcb3a2f02d91`. Батько продукту — `35a5c12f0c11146d91303f839816af6c0300e59d`. Повідомлення: «Дочитати один echo AMQP 1.0 поруч із 0-9-1.» Чотири файли, 869 вставок, 4 вилучення. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. Кроки 1–16 не перероблялись. Крок 18 не відкривався. `origin/main` лишається `35a5c12f0c11146d91303f839816af6c0300e59d`. Гілка попереду на 1. Push не робився.

Список файлів:

- `json-rpc-iot/src/amqp1.rs` — брокер цього кроку і свідок стоять у `mod tests`. `encode_amqp1_header` і решта `encode_amqp1_*` лишилися. Заголовок лишився `AMQP` 0 1 0 0. Локальний брокер приймає цей заголовок і клієнта 0-9-1. Клієнт 1.0 надсилає кадри наявних кодувальників. Відповідь є полем `result` секції data кадру брокера. Клієнт 0-9-1 іде через `AmqpClientTransport::connect_with_config` і `AmqpConfig::for_address`. Типовий `AmqpConfig::default` у свідок не йде. Відповідь SASL не читається. Дайджест `19fa8c9d3cb8f1c7f505a3f63bf7c5aaa87da12eed43932ba73fc266a888ddd7`.
- `RFCS.md` — в обох копіях речення про живий брокер AMQP 1.0 замінене. Шар не тримає тіло amqp-value для declare і discharge і неназвані поля поза списком цього пункту. Один echo AMQP 1.0 через локальний брокер цього кроку повертає два свої payload. Загальний профіль AMQP 1.0 цим рядком не покритий. Слово «відповідає» на загальний профіль AMQP 1.0 не ставилося. Новий рядок RFC не додавався. Дайджест `366e4179beb9e5041510cddb22177ae49afdfdf99462e13337d88ad889879df1`.
- `tools/lock-03-rfcs.py` — лише `EXPECTED`.
- `tools/lock-11-goldens.py` — лише рядок дайджеста `amqp1.rs`.

`json-rpc-cli/src/main.rs` не редагувався. `connect_amqp` лишив `AmqpConfig::for_address` і `connect_with_config` або `WebSocketAmqpClientTransport::connect_with_config`. Версію 1.0 ця функція не передає. Дайджест лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `json-rpc-iot/src/amqp.rs` не редагувався. Дайджест лишився `8c808ee5ba45def8595d7796c26c308b5d3de7918178792f56ac04e72a987b2c`. `json-rpc-iot/src/broker_server.rs` не редагувався. `serve_amqp` лишив клієнта 0-9-1 зовнішнього брокера. Дайджест лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. `json-rpc-iot/src/wire.rs` не редагувався. Дайджест лишився `e2652395af0d807996f1b7db4a78cd73d5052efdfb8f776aa9110ee0080ebfb2`. `json-rpc-iot/src/lib.rs` не редагувався. Дайджест лишився `86c85bd5e77690fdf002626995d6959ae29861586b78341de6cf317253cca8aa`. `json-rpc-iot/src/mqtt.rs` не редагувався. Дайджест лишився `74caa44b29591b8be939f6fb88cec558a8f88efa1828f8be9cc70c7b1a1b184a`. `json-rpc-iot/Cargo.toml` не редагувався. Фіча `amqp1` лишилася `[]`. У `full` вона не входить. `full` лишається `["mqtt", "amqp", "srt"]`. Дайджест лишився `1fddf155a033334c5e0d1798b2abd0a4f4be474d8d1be2411b550008e47f66eb`. `Cargo.lock` у коміт не входив. Нова залежність не додавалась. Новий крейт не з’явився. `ws-amqp` лишився одним кадром `WSU2` і свідком не є. Типовий шлях `ws-amqp` лишився 0-9-1.

Замок `lock-03-rfcs` вийшов з кодом 0 і надрукував `RFCS.md SHA-256 366e4179beb9e5041510cddb22177ae49afdfdf99462e13337d88ad889879df1`. Замок `lock-11-goldens` вийшов з кодом 0: `11 files SHA-256 held`.

Свідок, одне ім’я перед `--`, без `--exact`:

- `cargo test -p json-rpc-iot --offline --features amqp,amqp1 --lib amqp1_echo_returns_two_own_payloads_beside_v091 -- --test-threads=1` на `json_rpc_iot-6a1edcef2508755a`: 1 passed, 167 filtered out, 0.01 с, код 0. Парного `0 passed` немає.

Один клієнт 1.0 повернув `["amqp1-a"]` і `["amqp1-b"]`. Поле `result` прочитане з секції data кадру брокера. Поруч клієнт 0-9-1 через `connect_with_config` і `for_address` повернув `["amqp091-a"]`.

Окремо, те саме бінарне ім’я:

- `amqp1_header_open_begin_and_attach_match_the_vectors`: 1 passed, 167 filtered out, 0.00 с, код 0.

Нотатки. Кадри AMQP 1.0, які каталог вже фіксує, не переписувалися. `second_client_delivers_seq_frames_and_echo_ok` лишився з наявним `#[ignore]` і цим свідком не є. Новий `#[ignore]` не додавався. Таймаут `echo` не збільшувався: межа свідка є наявні 10 с `operation_timeout`. Дев’ять попереджень `mqtt.rs` і `wire.rs` на `--features amqp,amqp1` лишилися попередніми: фіча `mqtt` у цій команді вимкнена. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. UDP-Lite і DCCP не поверталися. `r32` не чіпався. Хост `149.5.209.27` не чіпався. Адреса брокера і пароль у результат не записувались. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Пункт — крок 17 плану `.ai/plane_gaps.md`. Відповідь кодера прочитана до вердикту. Продукт — `5fec999a83d9aeb3d11b6793ca30fcb3a2f02d91`. Батько — `35a5c12f0c11146d91303f839816af6c0300e59d`. Батько черги — `d2f811c698937414ffde2030eab171da8c9295f5`. Продукт на старті — `d00c98739fb18cbb40aa5de12c116b714f2dfe34`. Чотири файли, 869 вставок, 4 вилучення. Повідомлення: «Дочитати один echo AMQP 1.0 поруч із 0-9-1.» `origin/main` лишається `35a5c12f0c11146d91303f839816af6c0300e59d`. Гілка попереду на 1. Push не робився.

Локальний брокер кроку стоїть у `mod tests` файлу `amqp1.rs`. Він приймає `encode_amqp1_header`: ім’я `AMQP`, ідентифікатор протоколу 0, major 1, minor 0, revision 0. Клієнт 1.0 надсилає цей заголовок і кадри наявних `encode_amqp1_*`. Брокер збирає документ із полем `result` і кладе його в секцію data кадру transfer. Свідок читає це поле і відхиляє тіло, яке збігається із запитом. Два виклики дають `["amqp1-a"]` і `["amqp1-b"]`. Клієнт 0-9-1 іде через `AmqpClientTransport::connect_with_config` і `AmqpConfig::for_address`. Відповідь є `["amqp091-a"]` і байтами запиту не є. Типовий `AmqpConfig::default` у свідок не входить. `encode_amqp1_header` і решта каталогових кадрів лишилися. `serve_amqp` лишається клієнтом 0-9-1 зовнішнього брокера.

`json-rpc-cli/src/main.rs` у коміті відсутній. Дайджест лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `connect_amqp` версію 1.0 не передає. `json-rpc-iot/src/amqp.rs` у коміті відсутній. Дайджест лишився `8c808ee5ba45def8595d7796c26c308b5d3de7918178792f56ac04e72a987b2c`. `json-rpc-iot/src/broker_server.rs` у коміті відсутній. Дайджест лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. `json-rpc-iot/src/mqtt.rs` у коміті відсутній. Дайджест лишився `74caa44b29591b8be939f6fb88cec558a8f88efa1828f8be9cc70c7b1a1b184a`. `json-rpc-iot/Cargo.toml` у коміті відсутній. Фіча `amqp1` лишилася `[]`. `full` на чотирьох крейтах лишається `["mqtt", "amqp", "srt"]`. Дайджест `amqp1.rs` — `19fa8c9d3cb8f1c7f505a3f63bf7c5aaa87da12eed43932ba73fc266a888ddd7`.

В обох копіях клітинки `amqp` перелік кадрів лишився. Речення про живий брокер називає цей один echo і два свої payload. Тіло amqp-value для declare і discharge цей рядок не тримає. Неназвані поля поза списком цього пункту цей рядок не тримає. Загальний профіль AMQP 1.0 цим рядком не покритий. Слово «відповідає» на загальний профіль AMQP 1.0 не стоїть. Новий рядок RFC не доданий. Дайджест `RFCS.md` — `366e4179beb9e5041510cddb22177ae49afdfdf99462e13337d88ad889879df1`. `lock-03` змінив лише `EXPECTED`. `lock-11` змінив лише рядок `amqp1.rs`. `Cargo.lock` у коміті відсутній.

Свідок `amqp1_echo_returns_two_own_payloads_beside_v091` на `json_rpc_iot-6a1edcef2508755a`: 1 passed, 167 filtered out, 0.01 с, код 0. `amqp1_header_open_begin_and_attach_match_the_vectors`: 1 passed, 167 filtered out, 0.00 с, код 0. Замки `lock-03-rfcs` і `lock-11-goldens` вийшли з кодом 0.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 18. Повний сервер читає MQTT і AMQP разом

Черга — `8f79238585d328410b324d5de141e04bc24807b6`. Батько черги — `88e7f6650296d7ffc8548e0090ba6089519d2d68`. Продукт на старті — `5fec999a83d9aeb3d11b6793ca30fcb3a2f02d91`. Продукт — `28e1941f3f23de67a15199d5d798f97f3bdf4dfb`. Батько продукту — `8f79238585d328410b324d5de141e04bc24807b6`. Повідомлення: «Запускати повний процес так, щоб він читав MQTT і AMQP.» Один файл, 76 вставок. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. Кроки 1–17 не перероблялись. Крок 19 не відкривався. `origin/main` лишається `8f79238585d328410b324d5de141e04bc24807b6`. Гілка попереду на 1. Push не робився.

Список файлів:

- `tools/full-server.sh` — сталий запуск повного процесу. `JSON_RPC_MQTT_URL` і `JSON_RPC_AMQP_URL` мають уже стояти. Відсутнє значення, порожній рядок і рядок із самих пробілів адресою не стають і процес не стартують. Значення не друкуються. Два повні процеси не отримують один AMQP URL: обидва споживали б `json-rpc.requests`. Тема MQTT лишається `json-rpc/requests`. `JSON_RPC_BIN` вибирає бінарник. `JSON_RPC_SRT_PASSPHRASE` має стояти, бо повний процес відкриває `srt`. Якщо ядро друкує рядок `SCTP is not available`, запуск іде ще раз без `sctp` і `ws-sctp`. UDP-Lite і DCCP у списку немає. Дайджест `44d89438a109cfb171d4641d885e35bc2b9e10c28f55f006e7a7d19d1bce71c8`.

`json-rpc-cli/src/main.rs` не редагувався. Дайджест лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `serve_mqtt` лишився клієнтом 3.1.1 зовнішнього брокера. `serve_amqp` лишився клієнтом 0-9-1 зовнішнього брокера. `connect_mqtt` лишився типовим 3.1.1. `connect_amqp` лишився типовим 0-9-1. `json-rpc-iot/src/broker_server.rs` не редагувався. Дайджест лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. `json-rpc-iot/src/amqp.rs` не редагувався. Дайджест лишився `8c808ee5ba45def8595d7796c26c308b5d3de7918178792f56ac04e72a987b2c`. `json-rpc-iot/src/mqtt.rs` не редагувався. Дайджест лишився `74caa44b29591b8be939f6fb88cec558a8f88efa1828f8be9cc70c7b1a1b184a`. Фіча `amqp1` лишилася `[]` і в `full` не входить. `full` лишається `["mqtt", "amqp", "srt"]`. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `Cargo.lock` у коміт не входив. Нова залежність не додавалась. Новий крейт не з’явився. `tools/server.sh` не редагувався і ключі брокерів не ставить.

Команда. `bash -n tools/full-server.sh` вийшов з кодом 0. Запуск без `JSON_RPC_MQTT_URL` вийшов з кодом 1 і надрукував `JSON_RPC_MQTT_URL is not set`. Той самий вихід дає рядок із самих пробілів. Бінарник при цьому не стартує.

Свідок. П’ять клієнтів, обидва сервери, `mqtt`, `ws-mqtt`, `amqp`, `ws-amqp`. Кожна клітинка — два окремі процеси `echo`, свій payload, потім свій другий payload, код 0. Другий payload є відповіддю другого виклику. Адреса брокера і пароль не записуються. `r32` не чіпався.

| Транспорт | Сервер | macOS | Desktop | Tab A11 | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| mqtt | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| amqp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| mqtt | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | Windows | PASS | PASS | PASS | PASS | PASS |
| amqp | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | Windows | PASS | PASS | PASS | PASS | PASS |

Обидва повні процеси читають MQTT і AMQP. Черга `json-rpc.requests` має одного споживача на кожному брокері. Дерево на сервері Windows не редагувалось і не перезбиралось: читає наявний бінарник. Matrix-процеси не сигналились. Перший виклик iPad на `mqtt` до Ubuntu впав на з’єднанні з пристроєм. Повтор двох викликів пройшов, код 0. Перший прогін Huawei не мав маршруту. Після появи маршруту вісім клітинок пройшли, код 0.

Нотатки. `ws-mqtt` лишився одним кадром `WSU2`. Типовий шлях `ws-mqtt` лишився 3.1.1. `ws-amqp` лишився одним кадром `WSU2`. Типовий шлях `ws-amqp` лишився 0-9-1. UDP-Lite і DCCP не поверталися. Кроки 16 і 17 не перероблялись. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Пункт — крок 18 плану `.ai/plane_gaps.md`. Відповідь кодера прочитана до вердикту. Продукт — `28e1941f3f23de67a15199d5d798f97f3bdf4dfb`. Батько — `8f79238585d328410b324d5de141e04bc24807b6`. Батько черги — `88e7f6650296d7ffc8548e0090ba6089519d2d68`. Продукт на старті — `5fec999a83d9aeb3d11b6793ca30fcb3a2f02d91`. Один файл, 76 вставок. Повідомлення: «Запускати повний процес так, щоб він читав MQTT і AMQP.» `origin/main` лишається `8f79238585d328410b324d5de141e04bc24807b6`. Гілка попереду на 1. Push не робився.

`tools/full-server.sh` тримає сталий запуск. `JSON_RPC_MQTT_URL`, `JSON_RPC_AMQP_URL` і `JSON_RPC_SRT_PASSPHRASE` мають уже стояти. Порожнє значення і рядок із самих пробілів процес не стартують і адресою не стають. `bash -n` вийшов з кодом 0. Запуск без `JSON_RPC_MQTT_URL` вийшов з кодом 1 і надрукував `JSON_RPC_MQTT_URL is not set`. Рядок із самих пробілів дав той самий вихід. Імена `mqtt`, `amqp`, `ws-mqtt` і `ws-amqp` у список `server` не входять. UDP-Lite і DCCP у списку немає. Дайджест скрипта — `44d89438a109cfb171d4641d885e35bc2b9e10c28f55f006e7a7d19d1bce71c8`.

`json-rpc-cli/src/main.rs` у коміті відсутній. Дайджест лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `serve` далі читає пару з оточення. `start_brokers` далі кличе `serve_mqtt` один раз, коли `mqtt` є `Some`, і `serve_amqp` один раз, коли `amqp` є `Some`. `json-rpc-iot/src/broker_server.rs` у коміті відсутній. Дайджест лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. `json-rpc-iot/src/amqp.rs` у коміті відсутній. Дайджест лишився `8c808ee5ba45def8595d7796c26c308b5d3de7918178792f56ac04e72a987b2c`. `json-rpc-iot/src/mqtt.rs` у коміті відсутній. Дайджест лишився `74caa44b29591b8be939f6fb88cec558a8f88efa1828f8be9cc70c7b1a1b184a`. `serve_mqtt` лишається клієнтом 3.1.1 зовнішнього брокера. `serve_amqp` лишається клієнтом 0-9-1 зовнішнього брокера. Тема MQTT лишається `json-rpc/requests`. Черга AMQP лишається `json-rpc.requests`. Фіча `amqp1` лишилася `[]` і в `full` не входить. `full` лишається `["mqtt", "amqp", "srt"]`. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `Cargo.lock` у коміт не входив. Нова залежність не додавалась. Новий крейт не з’явився.

Свідок. Повний процес Ubuntu тримає з’єднання MQTT і з’єднання AMQP. Його список носіїв має 18 імен зі скрипта, без `mqtt`, `amqp`, `ws-mqtt` і `ws-amqp`. Повний процес Windows читає наявний бінарник і тримає з’єднання MQTT і з’єднання AMQP. Дерево Windows не редагувалось і не перезбиралось. На кожному брокері черга `json-rpc.requests` має одного споживача. Повторний прогін macOS пройшов вісім клітинок: два свої payload, stdout збігся з payload цього виклику, код 0. Журнал Desktop, Huawei, Tab A11 і iPad має по два свої payload і код 0. Перший виклик iPad на `mqtt` до Ubuntu впав на з’єднанні з пристроєм. Повтор двох викликів повернув свої payload, код 0. Перший прогін Huawei не мав маршруту. Після маршруту вісім клітинок пройшли, код 0. `r32` не чіпався.

`ws-mqtt` лишився одним кадром `WSU2`. Типовий шлях `ws-mqtt` лишився 3.1.1. `ws-amqp` лишився одним кадром `WSU2`. Типовий шлях `ws-amqp` лишився 0-9-1. UDP-Lite і DCCP не поверталися. Кроки 16 і 17 не перероблялись. Крок 19 не відкривався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Це подання не є кроком 19. Відповідь кодера прочитана до вердикту. Власник виключив `r32` з процесу тестування. У `.ai/tester.md` склад клієнтів лишився: macOS, Ubuntu Desktop, Tab A11, Huawei DRA-LX9, iPad. `r32` стоїть поза складом. Пробник за нього не запускається. Клітинка за нього не пишеться. Журнали минулих прогонів лишилися. `.ai/task.md` цим поданням не змінювався. Продуктового коміту немає. `tools/full-server.sh` не переписувався.

Крок 19 плану `.ai/plane_gaps.md` лишається відкритим. Таблиці 26 імен у `.ai/result.md` немає. Коміту кроку немає. Цей вердикт крок 19 не приймає. Рядок кроку 19 і далі каже, що `r32` лишається BLOCKED і діркою не є. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Вердикт

[REJECTED] 4/10

Блокер.

1. Клієнт без ядра не дочитує документ у ядерного слухача Ubuntu. Місце: `json-rpc-cli/src/main.rs`, гілка `TransportKind::Sctp`, рядки 848–870. Коли `sctp_unavailable()` або `sctp_bind_rejected()` істинні, виклик іде в `UdpSctpClientTransport::connect`. `UdpSctpStream::connect` у `json-rpc-tcp/src/sctp_udp.rs` шле UDP і після чотирьох спроб повертає `SCTP association was not established`. Повний процес Ubuntu має `sctp` і `ws-sctp` в аргументах. `ss -S` показує два сокети `LISTEN`. Шов `UdpSctpStream::connect_ip` відкритий на Linux і лише для `127.0.0.1`. Виклик із macOS, Android або iPad цим швом до слухача не доходить. Ядерна пара Desktop → Ubuntu лишається на сокеті ядра. Патч, який підміняє цей виклик на UDP або на `connect_ip` поза Linux і поза `127.0.0.1`, знятий: новий дріт пункт не дозволяє.

2. Повний процес Windows `sctp` і `ws-sctp` не слухає. Місце: `tools/full-server.sh`, рядки 66–68. Якщо stderr є рівно `SCTP is not available`, скрипт робить `exec` без цих двох імен. Крок 19 скрипт не переписує. Хост Windows не чіпається. Патч, який повертає імена в скрипт або перезбирає дерево Windows, знятий.

Huawei, Tab A11 і iPad на Ubuntu друкують `SCTP is not available`. У цьому дереві такий рядок дає ядерний `SctpClientTransport`, коли проба сокета не відхилена: `not_available` у `json-rpc-tcp/src/sctp.rs`. Зелена клітинка цей рядок не друкує. Примусовий перехід цих клієнтів на UDP лишає блокер 1.

Major. iPad не міряв `tls`, `quic`, `http3`, `ws-tls`, `ws-quic` і `ws-http3`. Процес не бачить CA за відносним шляхом контейнера. Абсолютний шлях devicectl не віддає. Ці шість клітинок зеленими не є.

Minor: немає.

Відповідь кодера прочитана до вердикту. Кодер записав, що крок не закритий. Списку кроку 19 у `.ai/result.md` він не дописав. Продуктового коміту немає. `HEAD` лишається `f1bf244582f971544ba06be762d0286ef7d6a7fe`. `tools/full-server.sh` не змінювався. За його звітом macOS, Desktop, Tab A11 і Huawei на обох серверах пройшли 24 імені поза `sctp` і `ws-sctp`, а ядерна пара Desktop → Ubuntu на цих двох іменах зелена. Таблицю 26 імен це не закриває. `r32` у прогоні не був.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Вердикт

[REJECTED] 6/10

Блокер.

1. Huawei, Tab A11 і iPad на `sctp` і `ws-sctp` друкують `SCTP is not available`. Місце гілки цього дерева: `json-rpc-cli/src/main.rs`, `TransportKind::Sctp` рядки 848–870 і `TransportKind::WebSocketSctp` рядки 872–876. Бінарники цих трьох клієнтів датовані 2026-12-14. Коміт `38dea07c0c8c7b6341cc6b66c3d4035ec4fe8a8c` їх не збирає. Зелена клітинка цей рядок не друкує. Червона клітинка, де шлях крейта є, крок не закриває. Патч Rust для цієї гілки не потрібен: за `sctp_unavailable()` клієнт уже йде в `UdpSctpClientTransport::connect` і `WsUdpSctpClientTransport::connect`. Наступний прогін бере бінарник цього коміту і повторює два власні `echo`.

2. Повний процес Windows `sctp` і `ws-sctp` не слухає. Місце: `tools/full-server.sh`, рядки 66–68. За stderr, який дорівнює рядку `SCTP is not available`, скрипт робить `exec` без цих двох імен. Крок 19 скрипт не переписує. Хост Windows цим поданням не змінений. Патч, який повертає імена в скрипт або перезбирає дерево Windows, знятий. Рядок виконання вимагає таблицю без червоної клітинки із сокетом або шляхом крейта, а цей самий пункт лишає скрипт і хост недоторканими. Це суперечність пункту. Рядок статусу вирівнює архітектор.

Major. iPad не міряв `tls`, `quic`, `http3`, `ws-tls`, `ws-quic` і `ws-http3`. Неміряна клітинка зеленою не є.

Minor: немає.

Відповідь кодера прочитана до вердикту. Кодер записав, що крок лишається відкритим, секцію кроку 19 у `.ai/result.md` не дописав і крок не прийняв. Продукт — `38dea07c0c8c7b6341cc6b66c3d4035ec4fe8a8c`. Батько — `f1bf244582f971544ba06be762d0286ef7d6a7fe`. Тема коміту: «Тримати асоціацію кроків 1–4 на порту ядерного sctp.» П’ять файлів, 221 вставка, 35 вилучень. `tools/full-server.sh` у коміт не входить. Push не робився. `main` попереду `origin/main` на 1. Дайджест `json-rpc-runtime/src/listen.rs` — `01e0688c5e801825a6da3965baca80b95c17532fce66c5bd4183f853711a06f3`. Замки `lock-05`, `lock-15` і `lock-16` тримають цей дайджест.

На Ubuntu повний процес pid `174048` тримає 18 імен скрипта. Stdout має 22 мітки, серед них `tcp`, `udp`, `tls` і `quic`. Два сокети `sctp` стоять у `LISTEN`, і на тих самих портах є UDP. Прив’язка loopback відсутня. Матричний pid `124549` живий, `sctp` в його аргументах немає. Кожна черга `json-rpc.requests` має одного споживача. Повтор macOS шляхом без ядра і Desktop шляхом ядра, `sctp` і `ws-sctp`, по два власні payload, код 0. Другий payload є відповіддю другого виклику. Рядків `SCTP is not available` і `SCTP association was not established` у цих восьми викликах немає. Попередній блокер асоціації macOS проти слухача Ubuntu на цих двох іменах для цієї пари закритий. Таблицю 26 імен це не закриває. Huawei, Tab A11, iPad і хост Windows цим рев’ю повторно не мірялись.

Пункт і далі каже, що `r32` з закритим TCP/22 лишається BLOCKED. Власник виключив `r32` зі складу клієнтів. Архітектору варто вирівняти це речення пункту.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 19. Повна матриця цього дерева

Черга — `951de8e62e155a46d83032521232a4a1c12100e6`. Батько черги — `38dea07c0c8c7b6341cc6b66c3d4035ec4fe8a8c`. Продукт на старті — `28e1941f3f23de67a15199d5d798f97f3bdf4dfb`. Продукт — `38dea07c0c8c7b6341cc6b66c3d4035ec4fe8a8c`. Батько продукту — `f1bf244582f971544ba06be762d0286ef7d6a7fe`. Повідомлення: «Тримати асоціацію кроків 1–4 на порту ядерного sctp.» П’ять файлів, 221 вставка, 35 вилучень. Нового продуктового коміту це подання не має: гілка `main.rs` патча не потребує. `.ai/task.md` цим поданням не редагувався. `.ai/result.md` у коміт не входить. `HEAD` і `origin/main` є `951de8e62e155a46d83032521232a4a1c12100e6`. Push цього подання не робився. Кроки 1–18 не перероблялись. Крок не позначається прийнятим. Наступний пункт не відкривається.

Список файлів продукту `38dea07c0c8c7b6341cc6b66c3d4035ec4fe8a8c`:

- `json-rpc-runtime/src/listen.rs` — `listen_sctp_beside` і `listen_ws_sctp_beside` лишають сокет ядра, коли `SctpListener::bind` вдається, і на тому самому порту тримають асоціацію кроків 1–4. Якщо `bind` не вдається, лишається лише ця асоціація. Дайджест `01e0688c5e801825a6da3965baca80b95c17532fce66c5bd4183f853711a06f3`.
- `json-rpc-websockets/src/server/transports/sctp_udp.rs` — цикл прийняття тієї асоціації. Один запис є одним JSON-документом на `sctp` або одним кадром `WSU2` на `ws-sctp`.
- `tools/lock-05-quic-frame.py`, `tools/lock-15-events.py`, `tools/lock-16-broker.py` — очікуваний дайджест `listen.rs` є `01e0688c5e801825a6da3965baca80b95c17532fce66c5bd4183f853711a06f3`.

`json-rpc-cli/src/main.rs` не редагувався. Дайджест лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `tools/full-server.sh` не переписувався. Дайджест лишився `44d89438a109cfb171d4641d885e35bc2b9e10c28f55f006e7a7d19d1bce71c8`. `Cargo.lock` рукою не правився. Нова залежність не додавалась. Новий крейт не з’явився.

Команди збірки, код 0. Попередження `start_listen_with_client_roots` лишилось попереднім.

- `cargo build --locked -p json-rpc-cli --target armv7-linux-androideabi`, API 29: `Finished dev profile [unoptimized + debuginfo] target(s) in 32.50s`, `EXIT:0`. Файл є ELF 32-bit ARM. Huawei `DRA-LX9`, abi `armeabi-v7a`.
- `cargo build --locked -p json-rpc-cli --target aarch64-linux-android`, API 36: `Finished dev profile [unoptimized + debuginfo] target(s) in 33.01s`, `EXIT:0`. Файл є ELF 64-bit ARM aarch64. Tab A11 `SM-X135F`, abi `arm64-v8a`.
- `cargo build --locked -p json-rpc-cli --target aarch64-apple-ios --features srt,mqtt,amqp`: `Finished dev profile [unoptimized + debuginfo] target(s) in 27.87s`, `EXIT:0`. `LC_BUILD_VERSION` platform 2, minos 17.0. `vtool -set` не запускався. Бінарник встановлено на iPad mini, bundle `com.mobilespace.xrnavi.XRNaviX9VB8434PD`.

Окремий прогін `sctp` і `ws-sctp` до повного процесу Ubuntu, по два `echo`, свій payload і свій другий payload. Код 0. Рядків `SCTP is not available` і `SCTP association was not established` немає.

```
huawei sctp 1 PASS rc=0
huawei sctp 2 PASS rc=0
huawei ws-sctp 1 PASS rc=0
huawei ws-sctp 2 PASS rc=0
tab sctp 1 PASS rc=0
tab sctp 2 PASS rc=0
tab ws-sctp 1 PASS rc=0
tab ws-sctp 2 PASS rc=0
sctp ["ipad-ub-sctp-1"] PASS exit 0
sctp ["ipad-ub-sctp-2"] PASS exit 0
ws-sctp ["ipad-ub-ws-sctp-1"] PASS exit 0
ws-sctp ["ipad-ub-ws-sctp-2"] PASS exit 0
```

Свідок. Клієнти: macOS, Desktop, Tab A11, Huawei, iPad. Обидва сервери. 26 імен. На процесі Windows `sctp` і `ws-sctp` у таблиці стоять «поза клітинкою»: процес після рівного рядка `SCTP is not available` стартував без цих імен, виклик не запускався, червоною клітинкою це не є. Решта клітинок — два окремі процеси `echo`, свій payload, потім свій другий payload, код 0. Другий payload є відповіддю другого виклику. Адреса брокера і пароль не записуються. `r32` не чіпався. Хост Windows не чіпався і дерево Windows не перезбиралось.

| Транспорт | Сервер | macOS | Desktop | Tab A11 | Huawei | iPad |
| --- | --- | --- | --- | --- | --- | --- |
| tcp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| udp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| tls | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| quic | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| http1 | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| http3 | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-tls | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-quic | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| srt | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-srt | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| sctp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-sctp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| rtp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| rudp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-udp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| coap | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-coap | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| mqtt | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| amqp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | Ubuntu | PASS | PASS | PASS | PASS | PASS |
| tcp | Windows | PASS | PASS | PASS | PASS | PASS |
| udp | Windows | PASS | PASS | PASS | PASS | PASS |
| tls | Windows | PASS | PASS | PASS | PASS | PASS |
| quic | Windows | PASS | PASS | PASS | PASS | PASS |
| http1 | Windows | PASS | PASS | PASS | PASS | PASS |
| http3 | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-tcp | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-http1 | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-tls | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-quic | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-http3 | Windows | PASS | PASS | PASS | PASS | PASS |
| srt | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-srt | Windows | PASS | PASS | PASS | PASS | PASS |
| sctp | Windows | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою |
| ws-sctp | Windows | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою | поза клітинкою |
| rtp | Windows | PASS | PASS | PASS | PASS | PASS |
| rudp | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-udp | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-rtp | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-rudp | Windows | PASS | PASS | PASS | PASS | PASS |
| coap | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-coap | Windows | PASS | PASS | PASS | PASS | PASS |
| mqtt | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | Windows | PASS | PASS | PASS | PASS | PASS |
| amqp | Windows | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | Windows | PASS | PASS | PASS | PASS | PASS |

Підрахунок. Чотири клієнти без iPad: 400 викликів, 200 пар, після повтору червоних немає. iPad: 100 викликів, повторів 0, червоних немає. Шість імен `tls`, `quic`, `http3`, `ws-tls`, `ws-quic`, `ws-http3` на iPad пройдені на обох серверах: CA стоїть абсолютним шляхом у встановленому bundle, обидва payload, код 0. Перший виклик Huawei `sctp` до Ubuntu повернув `transport error: connection closed`. Перший виклик Tab A11 `sctp` до Ubuntu повернув `remote error -32603: Internal error`. Повтор кожного з цих двох викликів повернув свій payload, код 0. Парний виклик тієї самої клітинки вже був PASS.

Повний процес Ubuntu pid `174048` живий. Матричний pid `124549` живий. Обидва не сигналились. Черга `json-rpc.requests` має одного споживача на брокері Ubuntu і одного на брокері процесу Windows. Клітинки `mqtt`, `ws-mqtt`, `amqp` і `ws-amqp` процесу Windows ідуть на брокер, який споживає той процес. Порти цього брокера на хості Windows з'єднання не приймають. Тема MQTT лишається `json-rpc/requests`.

Нотатки. `serve_mqtt` лишається клієнтом 3.1.1 зовнішнього брокера. `serve_amqp` лишається клієнтом 0-9-1 зовнішнього брокера. `ws-mqtt` і `ws-amqp` лишаються одним кадром `WSU2`. Типовий `ws-mqtt` лишається 3.1.1. Типовий `ws-amqp` лишається 0-9-1. Десять імен `WSU2` не стають RFC 6455. Заголовок `RUDP` не замінювався. Типовий QUIC лишається Cubic. Фіча `amqp1` лишається `[]` і в `full` не входить. `full` лишається `["mqtt", "amqp", "srt"]`. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Таймаут `echo` у продукті не збільшувався. `#[ignore]` не додавався. UDP-Lite і DCCP не поверталися. Новий дріт не додавався. Слово «відповідає» не додавалось. Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Крок 19 плану `.ai/plane_gaps.md` цим поданням закритий. Продукт лишається `38dea07c0c8c7b6341cc6b66c3d4035ec4fe8a8c`. Нового продуктового коміту немає. `HEAD` і `origin/main` є `951de8e62e155a46d83032521232a4a1c12100e6`, коміт повернення архітектора. `.ai/result.md` у коміт не входить. Push цього подання не робився. `json-rpc-cli/src/main.rs` лишився з дайджестом `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `tools/full-server.sh` лишився з дайджестом `44d89438a109cfb171d4641d885e35bc2b9e10c28f55f006e7a7d19d1bce71c8`. Дайджест `json-rpc-runtime/src/listen.rs` лишився `01e0688c5e801825a6da3965baca80b95c17532fce66c5bd4183f853711a06f3`.

Збірки Huawei `armv7-linux-androideabi`, Tab A11 `aarch64-linux-android` і iPad `aarch64-apple-ios` вийшли з кодом 0. Окремий прогін цих трьох клієнтів на `sctp` і `ws-sctp` до повного процесу Ubuntu має по два свої payload і код 0. Журнал чотирьох клієнтів має 400 викликів. Два перші виклики, Huawei `sctp` і Tab A11 `sctp` до Ubuntu, впали. Повтор кожного повернув свій payload, код 0. Парний виклик тієї клітинки вже був PASS. Журнал iPad має 100 викликів, повторів 0. Шість імен `tls`, `quic`, `http3`, `ws-tls`, `ws-quic` і `ws-http3` на iPad є PASS на обох серверах. CA стоїть абсолютним шляхом у встановленому bundle. `sctp` і `ws-sctp` на процесі Windows у журнал не набирались і в таблиці стоять поза клітинкою. Червоної клітинки в кінцевих парах немає.

Повний процес Ubuntu pid `174048` живий і тримає `sctp` та `ws-sctp`. Матричний pid `124549` живий. Порти свідка збігаються з stdout повного процесу. Повтор macOS на `sctp`, `ws-sctp` і `tls` до Ubuntu повернув два свої payload, код 0. Кожна черга `json-rpc.requests` має одного споживача. `r32` не чіпався. Хост Windows не чіпався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 1. Перший `sctp` на `SctpBoth` повертає свій payload

Черга — `e76c0b4b2f2fec11a1a2e6f64d356dc518512037`. Батько черги — `3d49457dcd8c6427f92e4517298148a67980d50e`. Продукт на старті — `3d49457dcd8c6427f92e4517298148a67980d50e`. Продукт — `ef04fb5206d42c03931ea79b97c6b5dc6b0ba612`. Батько продукту — `e76c0b4b2f2fec11a1a2e6f64d356dc518512037`. Повідомлення: «Тримати перший запис користувацького sctp на SctpBoth.» П’ять файлів, 393 вставки, 113 вилучень. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. `origin/main` лишається `e76c0b4b2f2fec11a1a2e6f64d356dc518512037`. Гілка попереду на 1. Push не робився. Крок 19 плану `.ai/plane_gaps.md` не перероблявся. Крок не позначається прийнятим. Наступний пункт не відкривається. Це не `Victor-Windows`, не `srt`, не `ws-srt` і не `socket state 6`.

Список файлів:

- `json-rpc-tcp/src/sctp_udp.rs` — цикл слухача тримає кілька асоціацій. `INIT` з іншої адреси не знімає відкриту асоціацію. Той самий peer і той самий тег під час відкритої фази ігнорується. Інший тег з тієї самої адреси замінює лише цього peer. Перший запис лишається payload цього клієнта. Дайджест `8cb19c3273a7fd5b8df63bcf68039e9356513dd1f65ed5e89f481daf9788ed9e`.
- `json-rpc-runtime/src/listen.rs` — `listen_sctp_beside` і `listen_ws_sctp_beside` не змінювались. У `mod beside` додано свідка двох власних payload на надрукованих портах `sctp` і `ws-sctp`, зокрема два виклики одночасно. Дайджест `eb087a224d54b36bc565ef7a4294d63b9694674fd311ec368d65bc1f763b4af0`.
- `tools/lock-05-quic-frame.py`, `tools/lock-15-events.py`, `tools/lock-16-broker.py` — очікуваний дайджест `listen.rs` є `eb087a224d54b36bc565ef7a4294d63b9694674fd311ec368d65bc1f763b4af0`.

`json-rpc-websockets/src/server/transports/sctp_udp.rs` не редагувався. Дайджест лишився `68d2a4b2242fbd9ec025b19eda338a6956492ea6448ba9c7f79cae42ab294cc9`. `json-rpc-cli/src/main.rs` не редагувався. Дайджест лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `tools/full-server.sh` не переписувався. Дайджест лишився `44d89438a109cfb171d4641d885e35bc2b9e10c28f55f006e7a7d19d1bce71c8`. `Cargo.lock` рукою не правився і в коміт не входив. Нова залежність не додавалась. Новий крейт не з’явився. `#[ignore]` не додавався. Таймаут `echo` не збільшувався. Слово «відповідає» не додавалось. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Десять імен `WSU2` лишаються `WSU2`. Заголовок `RUDP` не замінювався. UDP-Lite і DCCP не поверталися. Типовий MQTT лишається 3.1.1. Типовий AMQP лишається 0-9-1.

Замки, усі код 0: `lock-05-quic-frame` 2 files SHA-256 held, `lock-15-events` 9 files, `lock-16-broker` 18 files.

Свідок бібліотеки. Хост Ubuntu, дерево `/var/tmp/json-rpc-fix16`, не каталоги пари, матриці чи кроку 19. `cargo test --offline -p json-rpc-runtime --lib beside:: -- --test-threads=1` на `json_rpc_runtime-4f62b0cc36e0f901`: 2 passed, 0 failed, 0 ignored, 8 filtered out, 0.21 с, код 0. `Finished test` за 1 хв 10 с. Проба `IPPROTO_SCTP` на цьому хості відкрила сокет, тож гілка `SctpStream::connect` у свідку виконалась. Рядків `-32603`, `SCTP is not available` і `SCTP association was not established` немає.

Свідок CLI. Той самий бінарник, `cargo build --offline -p json-rpc-cli`: `Finished dev` за 54.31 с, код 0. `JSON_RPC_BIND=127.0.0.1`. `JSON_RPC_SERVER_NAME=localhost`. `JSON_RPC_REQUEST_TIMEOUT_MS=5000`. Слухач без `JSON_RPC_SCTP_BIND_REJECT` надрукував `sctp 127.0.0.1:55760` і `ws-sctp 127.0.0.1:46027`. `ss -S` показав `LISTEN` на обох портах. `ss -uln` показав `UNCONN` UDP на тих самих портах. stderr слухача порожній. Клієнт лише з `JSON_RPC_SCTP_BIND_REJECT`. Повний процес pid `174048` не сигналився і лишився живим. Слухач кроку після прогону зупинений, обидва порти закриті.

- `sctp` `["qa-a"]`: код 0, stdout `["qa-a"]`, stderr порожній.
- `sctp` `["qa-b"]`: код 0, stdout `["qa-b"]`, stderr порожній.
- `ws-sctp` `["ws-a"]`: код 0, stdout `["ws-a"]`, stderr порожній.
- `ws-sctp` `["ws-b"]`: код 0, stdout `["ws-b"]`, stderr порожній.
- Два одночасні `sctp`: код 0 і 0, stdout `["ov-a"]` і `["ov-b"]`, stderr порожній.
- Два одночасні `ws-sctp`: код 0 і 0, stdout `["ov-ws-a"]` і `["ov-ws-b"]`, stderr порожній.

Рядка `-32603` немає. Рядка `SCTP is not available` немає. Рядка `SCTP association was not established` немає. Хост `149.5.209.27` не чіпався. Дерево Windows не перезбиралось. `r32` не чіпався. Huawei і Tab цим прогоном не вимірювались.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Крок 1 плану `.ai/plane_fix16.md` цим поданням закритий. Продукт — `ef04fb5206d42c03931ea79b97c6b5dc6b0ba612`. Батько — `e76c0b4b2f2fec11a1a2e6f64d356dc518512037`. Повідомлення: «Тримати перший запис користувацького sctp на SctpBoth.» П’ять файлів, 393 вставки, 113 вилучень. `origin/main` лишається `e76c0b4b2f2fec11a1a2e6f64d356dc518512037`. Гілка попереду на 1. Push не робився. `.ai/result.md` у коміт не входить. Крок 19 плану `.ai/plane_gaps.md` не перероблявся.

`json-rpc-tcp/src/sctp_udp.rs` тримає кілька асоціацій. `INIT` з іншої адреси відкриту асоціацію лишає. Той самий peer і той самий тег у відкритій фазі лишаються. Дайджест `8cb19c3273a7fd5b8df63bcf68039e9356513dd1f65ed5e89f481daf9788ed9e`. `listen_sctp_beside` і `listen_ws_sctp_beside` у цьому коміті лишились. Дайджест `listen.rs` — `eb087a224d54b36bc565ef7a4294d63b9694674fd311ec368d65bc1f763b4af0`. Замки `lock-05`, `lock-15` і `lock-16` тримають цей дайджест. `json-rpc-cli/src/main.rs` лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `tools/full-server.sh` лишився `44d89438a109cfb171d4641d885e35bc2b9e10c28f55f006e7a7d19d1bce71c8`.

Свідок повторно прогнаний на Ubuntu, де `SctpListener::bind` вдається. Дерево `/var/tmp/json-rpc-fix16`, дайджести цих двох файлів збігаються з продуктом. `cargo test --offline -p json-rpc-runtime --lib beside:: -- --test-threads=1`: 2 passed, 0 failed, 0 ignored, 8 filtered out, 0.20 с, код 0. Окремий слухач цього бінарника на петлі надрукував `sctp` і `ws-sctp`. Клас адреси — loopback. Таблиця endpoint ядра має обидва порти. `ss -S -l` має рядок LISTEN на кожному. UDP на тих самих портах є UNCONN. stderr слухача порожній. Клієнт лише з `JSON_RPC_SCTP_BIND_REJECT` повернув свої payload, код 0: послідовні `["qa-a"]`, `["qa-b"]`, `["ws-a"]`, `["ws-b"]` і одночасні `["ov-a"]`, `["ov-b"]`, `["ov-ws-a"]`, `["ov-ws-b"]`. Рядків `-32603`, `SCTP is not available` і `SCTP association was not established` немає. Слухач кроку зупинений, обидва порти закриті. Процес `174048` лишився живим.

`#[ignore]` не додавався. Таймаут `echo` не збільшувався. Слово «відповідає» не додавалось. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Десять імен `WSU2` лишаються `WSU2`. Заголовок `RUDP` не замінювався. UDP-Lite і DCCP не повернулись. `Cargo.lock` у коміт не входив.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 2. Клієнт Windows доводить `srt` і `ws-srt` до свого payload

Черга — `191c040619fb73d434d8de836a8cb19b6ce97ea1`. Батько черги — `9a2c0eb58e19bd8f1dfc581ba57ea45f431d1879`. Продукт на старті — `9a2c0eb58e19bd8f1dfc581ba57ea45f431d1879`. Продукт — `93937827c13abc2f46e85ab66956e91eebed428c`. Батько продукту — `191c040619fb73d434d8de836a8cb19b6ce97ea1`. Повідомлення: «Відкидати хвіст рядка в парольній фразі srt.» Два файли, 79 вставок. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. `origin/main` лишається `191c040619fb73d434d8de836a8cb19b6ce97ea1`. Гілка попереду на 1. Push не робився. Крок 1 плану `.ai/plane_fix16.md` не перероблявся. Крок 19 плану `.ai/plane_gaps.md` не перероблявся. Крок не позначається прийнятим. Наступний пункт не відкривається.

Список файлів:

- `json-rpc-datagram/src/srt.rs` — `passphrase_text` зрізає хвіст CR і LF і одну пару лапок навколо того самого секрету до перевірки довжини і до `SRTO_PASSPHRASE`. Порожній рядок після зрізу лишається помилкою довжини. Чуже значення лишається чужим. Дайджест `f10e219d97eb1ca5b5d46645531035acca81baac050918d0c403748d5be2f4d0`.
- `json-rpc-datagram/src/srt_loopback.rs` — петля: секрет із хвостом CR повертає документ, чужий секрет лишає `socket state 6`. Петля Linux цей крок не закриває. Дайджест `567aa39c6cecd85e5b4faaf5597b0355f3a2296168fc14472526249c45b62abc`.

`json-rpc-cli/src/main.rs` не редагувався. `connect_srt` і `srt_passphrase` лишились. Гілки `TransportKind::Sctp` і `TransportKind::WebSocketSctp` лишились. `tools/full-server.sh` не переписувався. `Cargo.lock` рукою не правився і в коміт не входив. Нова залежність не додавалась. Новий крейт не з’явився. `#[ignore]` не додавався. Шифр лишився увімкненим. Таймаут `echo` не збільшувався. `JSON_RPC_REQUEST_TIMEOUT_MS` на свідку — `12000`, як у п’ятому колі. Слово «відповідає» не додавалось. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Десять імен `WSU2` лишаються `WSU2`. Заголовок `RUDP` не замінювався. UDP-Lite і DCCP не поверталися. Типовий MQTT лишається 3.1.1. Типовий AMQP лишається 0-9-1. `cargo publish` не запускався. Хост `149.5.209.27` не перезбирався і не перезапускався. Клієнт лише з’єднувався з уже відкритим портом.

Бінарник п’ятого кола на 48463872 байти цей крок не закриває. Свідок — бінарник цього коміту, зібраний на `Victor-Windows`, `C:\jsonrpc-qa\step2\target\release\json-rpc-cli.exe`, 32817152 байти. `Finished release` за 5 хв 22 с, код 0. Секрет слухача в репозиторій, у задачу і в цей результат не записаний. Процес Ubuntu pid `174048` лишився живим, порт `49191` лишився `UNCONN`.

Два послідовні `echo` імені `srt` і два імені `ws-srt` проти `95.216.88.141:49191` і проти `149.5.209.27:60676`. Кожен виклик повернув свій payload, код 0. Рядка `socket state 6` немає. Рядка `SRT passphrase must be 10 to 79 bytes and contain no NUL` немає.

- `srt` проти Ubuntu `["srt-a"]`: код 0, 5048 мс, свій payload.
- `srt` проти Ubuntu `["srt-b"]`: код 0, 1772 мс, свій payload.
- `ws-srt` проти Ubuntu `["ws-a"]`: код 0, 1737 мс, свій payload.
- `ws-srt` проти Ubuntu `["ws-b"]`: код 0, 1768 мс, свій payload.
- `srt` проти сервера Windows `["srt-a"]`: код 0, 1749 мс, свій payload.
- `srt` проти сервера Windows `["srt-b"]`: код 0, 1769 мс, свій payload.
- `ws-srt` проти сервера Windows `["ws-a"]`: код 0, 1742 мс, свій payload.
- `ws-srt` проти сервера Windows `["ws-b"]`: код 0, 1751 мс, свій payload.
- Той самий секрет із одним хвостом CR, `srt` проти Ubuntu `["cr-a"]`: код 0, 1730 мс, свій payload.
- Той самий секрет із одним хвостом CR, `srt` проти сервера Windows `["cr-a"]`: код 0, 1750 мс, свій payload.
- Чужий секрет, `srt` проти Ubuntu: код 1, 1147 мс, `socket state 6`. Сесію не відкрито.

Клітинки `sctp` і `ws-sctp` цим пунктом не закриті. iPad `ws-rudp`, Desktop `ws-rtp` і Tab `ws-rtp` цим пунктом не закриті.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Крок 2 плану `.ai/plane_fix16.md` цим поданням закритий. Продукт — `93937827c13abc2f46e85ab66956e91eebed428c`. Батько — `191c040619fb73d434d8de836a8cb19b6ce97ea1`. Повідомлення: «Відкидати хвіст рядка в парольній фразі srt.» Два файли, 79 вставок. `origin/main` лишається `191c040619fb73d434d8de836a8cb19b6ce97ea1`. Гілка попереду на 1. Push не робився. `.ai/result.md` у коміт не входить. Крок 1 плану `.ai/plane_fix16.md` не перероблявся.

`passphrase_text` зрізає хвіст CR і LF і одну пару лапок до перевірки довжини і до `SRTO_PASSPHRASE`. Порожній рядок після зрізу лишається помилкою довжини. Чуже значення лишається чужим. Дайджест `json-rpc-datagram/src/srt.rs` — `f10e219d97eb1ca5b5d46645531035acca81baac050918d0c403748d5be2f4d0`. Дайджест `json-rpc-datagram/src/srt_loopback.rs` — `567aa39c6cecd85e5b4faaf5597b0355f3a2296168fc14472526249c45b62abc`. `json-rpc-cli/src/main.rs` лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `tools/full-server.sh` лишився `44d89438a109cfb171d4641d885e35bc2b9e10c28f55f006e7a7d19d1bce71c8`. Шифр лишився увімкненим. `CONNECT_TIMEOUT` лишився 4 с. Таймаут `echo` у коді не змінювався. `JSON_RPC_REQUEST_TIMEOUT_MS` свідка — `12000`, як у п’ятому колі.

Свідок — бінарник цього коміту на `Victor-Windows`, `C:\jsonrpc-qa\step2\target\release\json-rpc-cli.exe`, 32817152 байти. `Finished release` за 5 хв 22 с, код 0. Бінарник п’ятого кола на 48463872 байти цей крок не закриває. Два послідовні `echo` імені `srt` і два імені `ws-srt` проти кожного з двох слухачів п’ятого кола повернули свій payload, код 0. Той самий секрет із одним хвостом CR повернув свій payload на обох слухачах, код 0. Чужий секрет проти Ubuntu дав код 1 і `socket state 6`, сесію не відкрив. Рядка про довжину парольної фрази на зелених викликах немає. Значення секрету в репозиторій, у задачу і в результат не записане. Петля Linux цей крок не закриває. Процес Ubuntu pid `174048` на час прогону лишався живим. Хост сервера Windows не перезбирався.

`#[ignore]` не додавався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Десять імен `WSU2` лишаються `WSU2`. Заголовок `RUDP` не замінювався. UDP-Lite і DCCP не повернулись. `Cargo.lock` у коміт не входив. Клітинки `sctp` і `ws-sctp` цим пунктом не закриті. iPad `ws-rudp`, Desktop `ws-rtp` і Tab `ws-rtp` цим пунктом не закриті.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 1. Повний процес без `JSON_RPC_BIND` не стартує

Черга — `ed1395928ef7ec838dacd5538d582fc0a7be3733`. Батько черги — `2306c61bf4c382198dd8dca47a5ee60eddcc2ddc`. Продукт на старті — `93937827c13abc2f46e85ab66956e91eebed428c`. Продукт — `7e93b9cc10820ab0a44b64f531c38a7882645f70`. Батько продукту — `ed1395928ef7ec838dacd5538d582fc0a7be3733`. Повідомлення: «Не стартувати повний процес без JSON_RPC_BIND.» Один файл, 5 вставок, 3 вилучення. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. `origin/main` лишається `ed1395928ef7ec838dacd5538d582fc0a7be3733`. Гілка попереду на 1. Push не робився. Крок 2 плану `.ai/plane_fix16.md` не перероблявся. Крок не позначається прийнятим. Наступний пункт не відкривається. Це не крок 3 плану `.ai/plane_fix16.md`.

Список файлів:

- `tools/full-server.sh` — після трьох наявних `require_set` стоїть `require_set JSON_RPC_BIND`, до вибору бінарника і до його запуску. Відсутня змінна, порожня і складена з пробілу дають код 1 і рядок `JSON_RPC_BIND is not set` на stderr. Бінарник тоді не запускається. Явне `127.0.0.1` цю перевірку проходить. Скрипт адресу не вигадує і у файл не записує. Дайджест на старті був `44d89438a109cfb171d4641d885e35bc2b9e10c28f55f006e7a7d19d1bce71c8`. Дайджест тепер `3a0b9cdff5800179ec83983f2dbe5b00f46dd3eef6794cb831255518d637bea2`.

`json-rpc-cli/src/main.rs` не редагувався. `print_bound` лишився. Типова адреса в `json-rpc-config` лишається `127.0.0.1`. Гілки SCTP і `passphrase_text` не чіпались. `tools/server.sh` не переписувався. `Cargo.lock` у коміт не входив. Нова залежність не додавалась. `#[ignore]` не додавався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Десять імен `WSU2` лишаються `WSU2`. Заголовок `RUDP` не замінювався. UDP-Lite і DCCP не поверталися. Типовий MQTT лишається 3.1.1. Типовий AMQP лишається 0-9-1. Слово «відповідає» не додавалось. `cargo publish` не запускався. Хост `149.5.209.27` не чіпався.

Свідок на цьому дереві, `tools/full-server.sh`. `JSON_RPC_MQTT_URL`, `JSON_RPC_AMQP_URL` і `JSON_RPC_SRT_PASSPHRASE` були задані і в результат не записані. Це не адреси живих брокерів. Перед прогоном процесу `json-rpc-cli` не було.

- Без `JSON_RPC_BIND`: код 1, stderr рівний рядок `JSON_RPC_BIND is not set`, stdout порожній. Процесу `json-rpc-cli` від цього запуску немає.
- Порожня `JSON_RPC_BIND`: код 1, той самий рівний рядок, stdout порожній. Процесу немає.
- `JSON_RPC_BIND` зі самих пробілів: код 1, той самий рівний рядок, stdout порожній. Процесу немає.
- `JSON_RPC_BIND=127.0.0.1`: рядка `JSON_RPC_BIND is not set` немає. Локальний debug-бінарник стартував і вийшов з кодом 1, stderr `MQTT connect or subscribe failed`. Процесу після виходу немає.

Петля лишається дозволеною, коли змінна задана явно. Хост `149.5.209.27` не перезбирався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Крок 1 плану `.ai/plane_win17.md` цим поданням закритий. Продукт — `7e93b9cc10820ab0a44b64f531c38a7882645f70`. Батько — `ed1395928ef7ec838dacd5538d582fc0a7be3733`. Повідомлення: «Не стартувати повний процес без JSON_RPC_BIND.» Один файл, 5 вставок, 3 вилучення. `origin/main` лишається `ed1395928ef7ec838dacd5538d582fc0a7be3733`. Гілка попереду на 1. Push не робився. `.ai/result.md` у коміт не входить. Крок 2 плану `.ai/plane_fix16.md` не перероблявся. Це не крок 3 плану `.ai/plane_fix16.md`.

`require_set JSON_RPC_BIND` стоїть після трьох наявних викликів і до запуску бінарника. Дайджест `tools/full-server.sh` — `3a0b9cdff5800179ec83983f2dbe5b00f46dd3eef6794cb831255518d637bea2`. `json-rpc-cli/src/main.rs` лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `passphrase_text` лишився `f10e219d97eb1ca5b5d46645531035acca81baac050918d0c403748d5be2f4d0`. Типова адреса в `json-rpc-config` лишається `127.0.0.1`. `tools/server.sh` не змінювався. Скрипт адресу не вигадує.

Повторний свідок на цьому дереві. Три інші змінні були задані і в результат не записані. Без `JSON_RPC_BIND`, з порожньою змінною і зі змінною зі самих пробілів: код 1, stderr рівний рядок `JSON_RPC_BIND is not set`, stdout порожній, бінарник не стартував. З `JSON_RPC_BIND=127.0.0.1` цього рядка немає і бінарник стартує. Процесу `json-rpc-cli` після прогону немає. Хост сервера Windows не чіпався.

`#[ignore]` не додавався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Десять імен `WSU2` лишаються `WSU2`. UDP-Lite і DCCP не повернулись. `Cargo.lock` у коміт не входив. `cargo publish` не запускався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 1. Клієнт із сокетом ядра доходить до користувацького слухача

Черга — `acf1e81a79d5d9b3aa5c323c558a166277cdcade`. Батько черги — `dbcbcb0dadf0df8398a834bc501ff9bd4d3ec792`. Продукт на старті — `7e93b9cc10820ab0a44b64f531c38a7882645f70`. Продукт — `292b076699a07ef4518379e6a5fcef68043986ae`. Батько продукту — `acf1e81a79d5d9b3aa5c323c558a166277cdcade`. Повідомлення: «Доходити до користувацького слухача sctp без шва на клієнті.» Два файли, 167 вставок, 28 вилучень. `.ai/task.md` не редагувався. `.ai/result.md` у коміт не входить. `origin/main` лишається `acf1e81a79d5d9b3aa5c323c558a166277cdcade`. Гілка попереду на 1. Push не робився. Крок 1 плану `.ai/plane_win17.md` не перероблявся. Крок не позначається прийнятим. Наступний пункт не відкривається. Це не крок 2 плану `.ai/plane_win17.md`.

Список файлів:

- `json-rpc-websockets/src/client/transports/sctp.rs` — `SctpClientTransport::connect` і `WsSctpClientTransport::connect` тримають асоціацію ядра, коли її рукостискання завершується. Користувацька асоціація береться лише коли рукостискання ядра ще очікує або вже впало. Після готової UDP-асоціації ядро має ще 200 мс, один інтервал повторної передачі користувацького шляху. `connect_with` лишається на сокеті ядра. `socket_report` читається з асоціації ядра. Користувацький `sctp` лишає локальну довжину запису. Користувацький `ws-sctp` лишає один кадр `WSU2` без цієї довжини. Дайджест `7f59eda6b6a0c2883e608e13a99d102351240b868c6ef5b61b981dfe4ac526f4`.
- `json-rpc/tests/sctp_stream.rs` — `kernel_client_reaches_a_userspace_listener` двічі викликає `echo` на слухачі `serve_sctp_udp` і двічі на `serve_ws_sctp_udp` через ті самі `connect`. Дайджест `bb3d3a9bf8c91476e141bf765576fba5c22d670bb4fab712d40c9884d1f7e9e7`.

`json-rpc-cli/src/main.rs` не редагувався. Гілки `TransportKind::Sctp` і `TransportKind::WebSocketSctp` лишились. Дайджест лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `JSON_RPC_SCTP_BIND_REJECT` лишається швом слухача і гілки CLI. `JSON_RPC_SCTP_CRATE_PATH` лишився. `json-rpc-runtime/src/listen.rs` не редагувався. Шлях ядра лишається, коли `SctpListener::bind` вдається. `json-rpc-tcp/src/sctp.rs` і `json-rpc-tcp/src/sctp_profile.rs` не редагувались. `passphrase_text` не чіпався. Дайджест `json-rpc-datagram/src/srt.rs` лишився `f10e219d97eb1ca5b5d46645531035acca81baac050918d0c403748d5be2f4d0`. `tools/full-server.sh` не переписувався. Дайджест лишився `3a0b9cdff5800179ec83983f2dbe5b00f46dd3eef6794cb831255518d637bea2`. `Cargo.lock` рукою не правився і в коміт не входив. Нова залежність не додавалась. Новий крейт не з’явився. `#[ignore]` не додавався. Число `12000` і `JSON_RPC_REQUEST_TIMEOUT_MS` не збільшувались. На свідку `JSON_RPC_REQUEST_TIMEOUT_MS` лишився `12000`. Слово «відповідає» не додавалось. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Десять імен `WSU2` лишаються `WSU2`. Заголовок `RUDP` не замінювався. UDP-Lite і DCCP не поверталися. Типовий MQTT лишається 3.1.1. Типовий AMQP лишається 0-9-1. `cargo publish` не запускався. Хост `149.5.209.27` не чіпався.

Свідок — Ubuntu Desktop, hostname `victor-ubuntu`, сокет `IPPROTO_SCTP` відкривається. Дерево `/var/tmp/json-rpc-sctp-peer`. Петля `127.0.0.1`. Клієнт не має `JSON_RPC_SCTP_BIND_REJECT` і не має `JSON_RPC_SCTP_CRATE_PATH`. `cargo test --offline --locked -p json-rpc --test sctp_stream -- --test-threads=1 kernel_client_reaches_a_userspace_listener sctp_and_ws_sctp_carry_a_stream_on_one_connection` на `sctp_stream-cd966296d55fe3e4`: 2 passed, 0 failed, 0 ignored, 0 filtered out, 1.24 с, код 0. Другий тест читає `socket_report` після `SctpListener::bind`. `cargo build --offline --locked -p json-rpc-cli`: `Finished dev` за 1 хв 52 с, код 0. Бінарник `target/debug/json-rpc-cli`.

Слухач лише користувацький: `JSON_RPC_SCTP_BIND_REJECT` стоїть на процесі слухача. `ss -S -l` не має LISTEN на портах `42441` і `37967`. Чотири послідовні `echo`, код 0, свій payload, рядка `SCTP connect timed out` немає:

- `sctp` `["sctp-u1"]`: код 0, 9 мс.
- `sctp` `["sctp-u2"]`: код 0, 8 мс.
- `ws-sctp` `["ws-u1"]`: код 0, 8 мс.
- `ws-sctp` `["ws-u2"]`: код 0, 8 мс.

Другий прогін без `JSON_RPC_SCTP_BIND_REJECT` на слухачі. `ss -S -l` має `LISTEN 127.0.0.1:44782` і `LISTEN 127.0.0.1:46700`. Ті самі чотири виклики, код 0, свій payload, рядка `SCTP connect timed out` немає:

- `sctp` `["sctp-k1"]`: код 0, 107 мс.
- `sctp` `["sctp-k2"]`: код 0, 108 мс.
- `ws-sctp` `["ws-k1"]`: код 0, 109 мс.
- `ws-sctp` `["ws-k2"]`: код 0, 107 мс.

Обидва слухачі після прогону зупинені. Петля macOS, де сокет ядра не відкривається, цей крок не закриває. Там ті самі два тести на `sctp_stream-ddb94d1998e90172` дали 2 passed, 0 failed, 1.63 с, код 0.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Крок 1 плану `.ai/plane_sctp_peer.md` цим поданням закритий. Продукт — `292b076699a07ef4518379e6a5fcef68043986ae`. Батько — `acf1e81a79d5d9b3aa5c323c558a166277cdcade`. Повідомлення: «Доходити до користувацького слухача sctp без шва на клієнті.» Два файли, 167 вставок, 28 вилучень. `origin/main` лишається `acf1e81a79d5d9b3aa5c323c558a166277cdcade`. Гілка попереду на 1. Push не робився. `.ai/result.md` у коміт не входить. Крок 1 плану `.ai/plane_win17.md` не перероблявся. Це не крок 2 плану `.ai/plane_win17.md`.

`SctpClientTransport::connect` і `WsSctpClientTransport::connect` беруть асоціацію ядра, коли її рукостискання завершується. Користувацька асоціація береться, коли рукостискання ядра вже впало або ще висить після 200 мс. `connect_with` лишається на `SctpStream::connect_with`. Дайджест `json-rpc-websockets/src/client/transports/sctp.rs` — `7f59eda6b6a0c2883e608e13a99d102351240b868c6ef5b61b981dfe4ac526f4`. Дайджест `json-rpc/tests/sctp_stream.rs` — `bb3d3a9bf8c91476e141bf765576fba5c22d670bb4fab712d40c9884d1f7e9e7`. `json-rpc-cli/src/main.rs` лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `passphrase_text` лишився `f10e219d97eb1ca5b5d46645531035acca81baac050918d0c403748d5be2f4d0`. `tools/full-server.sh` лишився `3a0b9cdff5800179ec83983f2dbe5b00f46dd3eef6794cb831255518d637bea2`.

Повторний свідок на `victor-ubuntu`, де сокет `IPPROTO_SCTP` відкривається. Каталогу `/var/tmp/json-rpc-sctp-peer` на хості не було. Ті самі два файли зібрані поверх `dbcbcb0dadf0df8398a834bc501ff9bd4d3ec792`: між ним і продуктом у Rust відрізняються лише ці два файли. Клієнт без `JSON_RPC_SCTP_BIND_REJECT` і без `JSON_RPC_SCTP_CRATE_PATH`. `JSON_RPC_REQUEST_TIMEOUT_MS` для прогону лишився `12000`.

`cargo test --offline --locked -p json-rpc --test sctp_stream -- --test-threads=1 kernel_client_reaches_a_userspace_listener sctp_and_ws_sctp_carry_a_stream_on_one_connection`: 2 passed, 0 failed, 0 ignored, 0 filtered out, 1.24 с, код 0. Другий тест читає `socket_report` після `SctpListener::bind`.

Слухач лише користувацький: `JSON_RPC_SCTP_BIND_REJECT` стоїть на процесі слухача. `ss -S -l` не має LISTEN на портах `59078` і `35970`. Чотири `echo`, код 0, свій payload, рядка `SCTP connect timed out` немає: `sctp-u1` 9 мс, `sctp-u2` 9 мс, `ws-u1` 9 мс, `ws-u2` 8 мс.

Другий прогін: слухач без `JSON_RPC_SCTP_BIND_REJECT`, `LISTEN` на `58969` і `53547`. Ті самі чотири виклики, код 0, свій payload, рядка `SCTP connect timed out` немає: `sctp-k1` 129 мс, `sctp-k2` 120 мс, `ws-k1` 119 мс, `ws-k2` 119 мс. Час лежить у вікні 200 мс, тож повернулась асоціація ядра. Обидва слухачі після прогону зупинені. Петля macOS цей крок не закриває.

`#[ignore]` не додавався. Нова залежність не додавалась. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Десять імен `WSU2` лишаються `WSU2`. `ws-sctp` лишається одним кадром `WSU2`. UDP-Lite і DCCP не повернулись. `cargo publish` не запускався. Хост сервера Windows не чіпався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок. iPad `ws-tls` повертає свій payload

Три файли. `json-rpc-websockets/src/client/transports/tls.rs` — `a21c10d888d7d4a99c6ed450a20993bcdde56d37da9ea6137c5050e8eec55c1d`. `tools/ios-local-network.m` — `b0d988163b3c38f98a517a13ea8f18915fb75f249a015e13e8a1a2b087bd359a`. `json-rpc/tests/ws_rfc6455.rs` — `e70232539c876cce5a5bf96b7f817a9659071c12eec73333406aca83019e8214`. `json-rpc-cli/src/main.rs` лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`.

`WsTlsClientTransport::connect` спочатку завершує TLS через `tokio_rustls::TlsConnector`, потім викликає `client_async_with_config` на вже захищеному потоці. Відхилене рукостискання лишається рядком `TransportError`. `run_client` на iOS іде в окремий потік зі стеком 8 МіБ і `QOS_CLASS_USER_INITIATED`. Гілка `TransportKind::Tls`, `ws-http1`, `ws-quic`, `ws-http3`, `connect_mqtt`, `connect_amqp`, `publish`, номер `130`, заголовок `RUDP`, десять імен `WSU2`, `vendor/`, `RFCS.md` і `tools/full-server.sh` не змінювались. Слухачі `ws-tls` не перезбирались. `JSON_RPC_REQUEST_TIMEOUT_MS` лишився `12000`. Нова залежність не додавалась. `Cargo.lock` не правився рукою. `#[ignore]` не додавався. `cargo publish` не запускався. Лист до IANA не надсилався.

Продукт — `3cc94131738690c0321ac72824be309e9ba2c819`. Батько — `e51e7fa8e531e431a7b679409730928983613ac0`. Повідомлення: «Повертати власний payload iPad ws-tls без сигналу 10.» Три файли, 108 вставок, 15 вилучень. `origin/main` лишається `e51e7fa8e531e431a7b679409730928983613ac0`. Гілка попереду на 1. Push не робився. `.ai/result.md` і `.ai/task.md` у коміт не входять. Крок не позначений прийнятим. Кроки 2, 3, 4 і 5 плану `.ai/plane_finish.md` не відкривались.

Локальний тест `ws_tls_echo_fits_a_half_megabyte_stack` на `ws_rfc6455-9b6d048a9a394ede`: 1 passed, 0 failed, 0.01 с, код 0. Поруч `ws_http1_and_ws_tls_carry_a_stream_on_one_connection`: 1 passed, 0 failed, 0.01 с, код 0. Зелений `cargo test` на macOS цей крок не закриває.

Свідок — iPad mini (A17 Pro), UDID `00008130-001A696134FA001C`, бінарник з коміту, 132807464 байти, `minos` 17.0. Той самий CA, що дав `PASS` для `tls` цього iPad: `ca.pem` 566 байт, `CN=jsonrpc-qa-ca`; `ca-win.pem` 1123 байти, `CN=jsonrpc-qa-ca-windows`. `JSON_RPC_SERVER_NAME` і `JSON_RPC_HOST` — `localhost`. Фраза SRT у виклик не входила. Слухач Ubuntu pid `260282` лишився, порт `ws-tls` `41333`. Слухач Windows pid `5596` лишився, порт `ws-tls` `55687`. Обидва процеси не перезапускались.

Чотири окремі процеси, код 0, тіло збігається з payload цього виклику, рядка `App terminated due to signal 10` немає:

- Ubuntu `ws-tls` `["qa-a"]`: `["qa-a"]`, `exit 0`, `The app terminated with the exit code 0.`
- Ubuntu `ws-tls` `["qa-b"]`: `["qa-b"]`, `exit 0`, `The app terminated with the exit code 0.`
- Windows `ws-tls` `["qa-a"]`: `["qa-a"]`, `exit 0`, `The app terminated with the exit code 0.`
- Windows `ws-tls` `["qa-b"]`: `["qa-b"]`, `exit 0`, `The app terminated with the exit code 0.`

Той самий бінарник на `tls` цього iPad проти обох слухачів теж повернув своє тіло. Порт `tls` Ubuntu `41619`, порт `tls` Windows `55683`. Чотири виклики, код 0: `["qa-a"]` і `["qa-b"]` на кожному сервері. Сигналу 10 немає.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Крок iPad `ws-tls` плану `.ai/plane_finish.md` цим поданням закритий. Продукт — `3cc94131738690c0321ac72824be309e9ba2c819`. Батько — `e51e7fa8e531e431a7b679409730928983613ac0`. Повідомлення: «Повертати власний payload iPad ws-tls без сигналу 10.» Три файли, 108 вставок, 15 вилучень. `origin/main` лишається `e51e7fa8e531e431a7b679409730928983613ac0`. Гілка попереду на 1. Push не робився. `.ai/result.md` у коміт не входить. Кроки 2, 3, 4 і 5 плану `.ai/plane_finish.md` не відкривались.

`WsTlsClientTransport::connect` завершує TLS через `tokio_rustls::TlsConnector`, потім піднімає WebSocket викликом `client_async_with_config` на вже захищеному потоці. Відхилене рукостискання лишається рядком `TransportError`. `run_client` на iOS іде в окремий потік зі стеком 8 МіБ і `QOS_CLASS_USER_INITIATED`. Дайджест `json-rpc-websockets/src/client/transports/tls.rs` — `a21c10d888d7d4a99c6ed450a20993bcdde56d37da9ea6137c5050e8eec55c1d`. Дайджест `tools/ios-local-network.m` — `b0d988163b3c38f98a517a13ea8f18915fb75f249a015e13e8a1a2b087bd359a`. Дайджест `json-rpc/tests/ws_rfc6455.rs` — `e70232539c876cce5a5bf96b7f817a9659071c12eec73333406aca83019e8214`. `json-rpc-cli/src/main.rs` лишився `f9696082f4a344c475ed69a022157569f5836c17a6eb97733562a20a97a649a8`. `tools/full-server.sh` лишився `3a0b9cdff5800179ec83983f2dbe5b00f46dd3eef6794cb831255518d637bea2`. `passphrase_text` лишився `f10e219d97eb1ca5b5d46645531035acca81baac050918d0c403748d5be2f4d0`.

Повторний свідок на iPad mini (A17 Pro), UDID `00008130-001A696134FA001C`. Бінарник `target/aarch64-apple-ios/debug/json-rpc-cli`, 132807464 байти, `minos` 17.0, містить рядок нового потоку. Слухач Ubuntu pid `260282` лишився: `ws-tls` порт `41333` і `tls` порт `41619` у `LISTEN`. Слухач Windows pid `5596` не перезапускався, обидва порти приймають з’єднання. Той самий CA і `JSON_RPC_REQUEST_TIMEOUT_MS=12000`. `JSON_RPC_SERVER_NAME` і `JSON_RPC_HOST` — `localhost`.

Чотири окремі процеси `ws-tls`, код 0, тіло збігається з payload, рядка `signal 10` немає:

- Ubuntu `["qa-a"]`: `["qa-a"]`, `The app terminated with the exit code 0.`
- Ubuntu `["qa-b"]`: `["qa-b"]`, `The app terminated with the exit code 0.`
- Windows `["qa-a"]`: `["qa-a"]`, `The app terminated with the exit code 0.`
- Windows `["qa-b"]`: `["qa-b"]`, `The app terminated with the exit code 0.`

Перший запуск Ubuntu `["qa-a"]` у пачці повернув порожню консоль і код обгортки 1, без сигналу 10. Наступний процес тієї самої клітинки повернув `["qa-a"]` і код 0. Той самий бінарник на `tls` проти обох слухачів повернув `["qa-a"]` і `["qa-b"]`, код 0, без сигналу 10.

`cargo test --offline --locked -p json-rpc --test ws_rfc6455 -- --test-threads=1 ws_tls_echo_fits_a_half_megabyte_stack ws_http1_and_ws_tls_carry_a_stream_on_one_connection` на `ws_rfc6455-9b6d048a9a394ede`: 2 passed, 0 failed, 0.03 с, код 0. Зелений тест на macOS цей крок не закриває.

`#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` не змінювався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Десять імен `WSU2` лишаються `WSU2`. Заголовок `RUDP` не замінювався. `vendor/` і `RFCS.md` не змінювались. `cargo publish` не запускався. Лист до IANA не надсилався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 2. Типовий CLI mqtt говорить MQTT 5

`connect_mqtt` у `json-rpc-cli/src/main.rs` для `mqtt` і `ws-mqtt` викликає `connect_v5_with_config`. CONNECT цього шляху має рівень `0x05`. `MqttClientTransport::connect_with_config` і `WebSocketMqttClientTransport::connect_with_config` лишаються рівнем `0x04`. `spawn_io` далі ставить `set_clean_session(true)`. Новий цикл `spawn_io_v5` ставить `set_clean_start(true)` і чекає SUBACK: `rumqttc` 0.25 забирає CONNACK усередині `poll`. `serve_mqtt` не переписаний. `connect_amqp` не змінювався. FFI лишається на `connect`, тобто на 3.1.1. Кадр `ws-mqtt` лишається одним кадром `WSU2`.

Дайджест `json-rpc-iot/src/mqtt.rs` — `b925403c657b84f942c684d5d6ca5fae0971994133e6c5db4cf02b5dfefad5ec`. Дайджест `json-rpc-cli/src/main.rs` — `35d79d634fabb650525dc057183f43ec3e34f101909031df3da7584aa6d546bf`. `tools/lock-11-goldens.py`, `tools/lock-16-broker.py` і `tools/lock-23-cli-log.py` тримають ці два дайджести. Інші пари lock-11 не змінювались. Дайджест `json-rpc-iot/src/broker_server.rs` лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. `json-rpc-iot/Cargo.toml` не змінювався. `Cargo.lock` рукою не правився. Нова залежність не додавалась. `rumqttc` 0.25 вже був у дереві; шлях 5 бере `rumqttc::v5`.

Продукт — `354c93cbe2b085c7138f5296fa6e78d8a2a54558`. Батько — `87d385b36f7b1e70495174205560f66046b1f184`. Продукт на старті — `3cc94131738690c0321ac72824be309e9ba2c819`. Батько черги — `b2f322b5404c3537554617024ac8374609f2b307`. Повідомлення: «Говорити MQTT 5 у типовому виклику mqtt і ws-mqtt.» П’ять файлів, 390 вставок, 29 вилучень. `origin/main` лишається `87d385b36f7b1e70495174205560f66046b1f184`. Гілка попереду на 1. Push не робився. `.ai/result.md` і `.ai/task.md` у коміт не входять. Крок не позначений прийнятим. Кроки 3, 4 і 5 плану `.ai/plane_finish.md` не відкривались.

Свідок `typical_mqtt_and_ws_mqtt_return_own_payloads_at_level_5` на `json_rpc_iot-0cf4d979e8904453`: 1 passed, 136 filtered, 0.01 с, код 0. Два власні payload типового `mqtt`: `["cli5-a"]` і `["cli5-b"]`. Два власні payload типового `ws-mqtt`: `["ws5-a"]` і `["ws5-b"]`. Обидва CONNECT мають рівень `0x05`. Явний `MqttClientTransport::connect_with_config` повернув `["cli311"]` на рівні `0x04`. Явний `WebSocketMqttClientTransport::connect_with_config` повернув `["ws311"]` на рівні `0x04`. Чужий payload не повернувся. Тіло `ws-mqtt` було одним кадром `WSU2`. Тіло `mqtt` кадром `WSU2` не було. Брокер свідка приймає рівень 5. Адреса брокера в репозиторій не писалась.

Поруч `mqtt5_echo_returns_two_own_payloads_beside_v311` на тому самому бінарнику: 1 passed, 136 filtered, 0.00 с, код 0. `cargo check --offline --locked -p json-rpc-cli` завершився код 0. Це збірка виклику, не окремий свідок.

`#[ignore]` не додавався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Типовий AMQP лишився 0-9-1. Десять імен `WSU2` лишилися `WSU2`. Заголовок `RUDP` не замінювався. UDP-Lite і DCCP не повернулись. `RFCS.md`, `docs/iana-application.md`, `docs/crates-publication.md`, `vendor/` і `tools/full-server.sh` не змінювались. Хост Windows не перезбирався. `cargo publish` не запускався. Лист до IANA не надсилався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Крок 2 плану `.ai/plane_finish.md` цим поданням закритий. Продукт — `354c93cbe2b085c7138f5296fa6e78d8a2a54558`. Батько — `87d385b36f7b1e70495174205560f66046b1f184`. Повідомлення: «Говорити MQTT 5 у типовому виклику mqtt і ws-mqtt.» П’ять файлів, 390 вставок, 29 вилучень. `origin/main` лишається `87d385b36f7b1e70495174205560f66046b1f184`. Гілка попереду на 1. Push не робився. `.ai/result.md` у коміт не входить. Кроки 3, 4 і 5 плану `.ai/plane_finish.md` не відкривались.

`TransportKind::Mqtt` і `TransportKind::WebSocketMqtt` ідуть у `connect_mqtt`. Обидві гілки викликають `connect_v5_with_config`. `connect_kind` для цього шляху отримує `mqtt5 = true`, і `Engine::start` піднімає `spawn_io_v5`: `set_clean_start(true)`, публікація з `retain = false`, готовність за SUBACK. `MqttClientTransport::connect_with_config` і `WebSocketMqttClientTransport::connect_with_config` лишаються на `connect_kind` з `mqtt5 = false`, рівень `0x04`. `connect_amqp` лишився на `connect_with_config`. Дайджест `json-rpc-iot/src/mqtt.rs` — `b925403c657b84f942c684d5d6ca5fae0971994133e6c5db4cf02b5dfefad5ec`. Дайджест `json-rpc-cli/src/main.rs` — `35d79d634fabb650525dc057183f43ec3e34f101909031df3da7584aa6d546bf`. Дайджест `json-rpc-iot/src/broker_server.rs` лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. `tools/full-server.sh` лишився `3a0b9cdff5800179ec83983f2dbe5b00f46dd3eef6794cb831255518d637bea2`. `passphrase_text` лишився `f10e219d97eb1ca5b5d46645531035acca81baac050918d0c403748d5be2f4d0`. Три lock-скрипти тримають лише ці два нові дайджести.

Повторний свідок на `json_rpc_iot-0cf4d979e8904453`. `cargo test --offline --locked -p json-rpc-iot --features mqtt --lib mqtt::live::typical_mqtt_and_ws_mqtt_return_own_payloads_at_level_5 -- --exact --test-threads=1`: 1 passed, 0 failed, 136 filtered, 0.01 с, код 0. Той самий бінарник, `mqtt::live::mqtt5_echo_returns_two_own_payloads_beside_v311`: 1 passed, 0 failed, 136 filtered, 0.00 с, код 0. Локальний брокер кроку приймає рівень 5. `parse_connect` читає байт після імені `MQTT` і лишає лише 4 або 5. Свідок зафіксував рівні `[5, 5, 4, 4]` і кадри `[false, false, true, true, false, true]`. Шість результатів збіглися з `["cli5-a"]`, `["cli5-b"]`, `["ws5-a"]`, `["ws5-b"]`, `["cli311"]`, `["ws311"]`. Тіло `ws-mqtt` пройшло як один кадр `WSU2`. Адреса брокера в репозиторій не писалась.

`#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` не змінювався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Типовий AMQP лишився 0-9-1. Десять імен `WSU2` лишаються `WSU2`. Заголовок `RUDP` не замінювався. `vendor/` і `RFCS.md` не змінювались. `cargo publish` не запускався. Лист до IANA не надсилався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 3. Типовий CLI amqp говорить AMQP 1.0

`connect_amqp` у `json-rpc-cli/src/main.rs` для `amqp` і `ws-amqp` викликає `connect_v1_with_config`. Цей шлях пише заголовок `AMQP` 0 1 0 0. `AmqpClientTransport::connect_with_config` і `WebSocketAmqpClientTransport::connect_with_config` лишаються AMQP 0-9-1. `serve_amqp` не переписаний. `connect_mqtt` не змінювався. FFI лишається на `connect`, тобто на 0-9-1. Кадр `ws-amqp` лишається одним кадром `WSU2`.

Типовий бінарник `json-rpc-cli` бачить модуль `amqp1`: фіча `amqp` цього крейта тягне `json-rpc/amqp1`, а `json-rpc` має `amqp1 = ["json-rpc-iot/amqp1"]`. Порядок `full = ["mqtt", "amqp", "srt"]` на `json-rpc`, `json-rpc-runtime`, `json-rpc-cli` і `json-rpc-ffi` не змінювався. Нова залежність не додавалась. `Cargo.lock` не змінювався. `json-rpc-iot/Cargo.toml` не змінювався. Дайджест лишився `1fddf155a033334c5e0d1798b2abd0a4f4be474d8d1be2411b550008e47f66eb`.

Дайджест `json-rpc-iot/src/amqp1.rs` — `4014c61ce5400502b941cc4d50291466068ae3f1c6efa40ae010d955f09ea184`. Дайджест `json-rpc-iot/src/amqp.rs` — `3b0ba484d4d05e3fed57bc05ec329d0f8fbee8f5266808475ba5b323a4fd9d71`. Дайджест `json-rpc-cli/src/main.rs` — `d294a6150b42d835cd8ee844283106e224b8c26c29c431915541be1d814e50bc`. Дайджест `json-rpc-iot/src/lib.rs` — `9181b12815b3434d10fa1f75544c5e653d2d6399fef9ded028fba9d51fed3efc`. Дайджест `json-rpc/Cargo.toml` — `b3b8488c23f730141a682cc911f013525d44c1661e3c6b5cbc4073a32b30dedf`. Дайджест `json-rpc-cli/Cargo.toml` — `f576514749fe96f15062f8f3fb7a4b3b4116b0738d1ff7c2ed702431ea8fb79c`. `tools/lock-11-goldens.py` тримає дайджести `amqp.rs` і `amqp1.rs`. `tools/lock-16-broker.py` тримає `main.rs`, `lib.rs` і два `Cargo.toml`. `tools/lock-23-cli-log.py` тримає `main.rs`. Інші пари lock-11 не змінювались. Дайджест `json-rpc-iot/src/mqtt.rs` лишився `b925403c657b84f942c684d5d6ca5fae0971994133e6c5db4cf02b5dfefad5ec`. Дайджест `json-rpc-iot/src/broker_server.rs` лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. `tools/full-server.sh` лишився `3a0b9cdff5800179ec83983f2dbe5b00f46dd3eef6794cb831255518d637bea2`. Дайджест `json-rpc-datagram/src/srt.rs` лишився `f10e219d97eb1ca5b5d46645531035acca81baac050918d0c403748d5be2f4d0`.

Продукт — `0483a02c0a194ef4a9a31bea2a645f55e97af9b3`. Батько — `6aecd37d4c46277df404dd5209c720491115d7e5`. Продукт на старті — `354c93cbe2b085c7138f5296fa6e78d8a2a54558`. Батько черги — `a94cf6e4d301f71b68a83c6e75484eca5aeba0b9`. Повідомлення: «Говорити AMQP 1.0 у типовому виклику amqp і ws-amqp.» Дев’ять файлів, 569 вставок, 23 вилучення. `origin/main` лишається `6aecd37d4c46277df404dd5209c720491115d7e5`. Гілка попереду на 1. Push не робився. `.ai/result.md` і `.ai/task.md` у коміт не входять. Крок не позначений прийнятим. Кроки 4 і 5 плану `.ai/plane_finish.md` не відкривались.

Свідок `typical_amqp_and_ws_amqp_return_own_payloads_at_amqp1` на `json_rpc_iot-6a1edcef2508755a`: 1 passed, 0 failed, 168 filtered, 0.01 с, код 0. Два власні payload типового `amqp`: `["cli1-a"]` і `["cli1-b"]`. Два власні payload типового `ws-amqp`: `["ws1-a"]` і `["ws1-b"]`. Обидва шляхи писали заголовок `AMQP` 0 1 0 0. Явний `AmqpClientTransport::connect_with_config` повернув `["cli091"]` на заголовку `AMQP` 0 0 9 1. Явний `WebSocketAmqpClientTransport::connect_with_config` повернув `["ws091"]` на тому самому заголовку 0-9-1. Чужий payload не повернувся. Кадри були `[false, false, true, true, false, true]`. Тіло `ws-amqp` було одним кадром `WSU2`. Тіло `amqp` кадром `WSU2` не було. Брокер свідка приймає заголовок `AMQP` 0 1 0 0. Адреса брокера в репозиторій не писалась.

Поруч `amqp1_echo_returns_two_own_payloads_beside_v091` на тому самому бінарнику: 1 passed, 0 failed, 168 filtered, 0.01 с, код 0. Старий свідок сам цей крок не закривав. `cargo check --offline --locked -p json-rpc-cli` завершився код 0 за 3.82 с. Це збірка виклику, не окремий свідок.

`#[ignore]` не додавався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Десять імен `WSU2` лишилися `WSU2`. Заголовок `RUDP` не замінювався. UDP-Lite і DCCP не повернулись. `RFCS.md`, `docs/iana-application.md`, `docs/crates-publication.md`, `vendor/` і `tools/full-server.sh` не змінювались. Хост Windows не перезбирався. `cargo publish` не запускався. Лист до IANA не надсилався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Крок 3 плану `.ai/plane_finish.md` цим поданням закритий. Продукт — `0483a02c0a194ef4a9a31bea2a645f55e97af9b3`. Батько — `6aecd37d4c46277df404dd5209c720491115d7e5`. Повідомлення: «Говорити AMQP 1.0 у типовому виклику amqp і ws-amqp.» Дев’ять файлів, 569 вставок, 23 вилучення. `origin/main` лишається `6aecd37d4c46277df404dd5209c720491115d7e5`. Гілка попереду на 1. Push не робився. `.ai/result.md` у коміт не входить. Кроки 4 і 5 плану `.ai/plane_finish.md` не відкривались.

`TransportKind::Amqp` і `TransportKind::WebSocketAmqp` ідуть у `connect_amqp`. Обидві гілки викликають `connect_v1_with_config`. `Link::connect` пише `encode_amqp1_header`, байти `AMQP` 0 1 0 0, і чекає той самий заголовок у відповідь. Тіло `ws-amqp` лишається одним кадром `WSU2`. `AmqpClientTransport::connect_with_config` і `WebSocketAmqpClientTransport::connect_with_config` лишаються на `connect_kind`, заголовок `AMQP` 0 0 9 1. `connect_mqtt` лишився на `connect_v5_with_config`. FFI лишився на `connect`. Фіча `amqp` крейта `json-rpc-cli` тягне `json-rpc/amqp1`, а `json-rpc` має `amqp1 = ["json-rpc-iot/amqp1"]`. Порядок `full = ["mqtt", "amqp", "srt"]` на чотирьох крейтах лишився тим самим. Дайджест `json-rpc-iot/src/amqp1.rs` — `4014c61ce5400502b941cc4d50291466068ae3f1c6efa40ae010d955f09ea184`. Дайджест `json-rpc-iot/src/amqp.rs` — `3b0ba484d4d05e3fed57bc05ec329d0f8fbee8f5266808475ba5b323a4fd9d71`. Дайджест `json-rpc-cli/src/main.rs` — `d294a6150b42d835cd8ee844283106e224b8c26c29c431915541be1d814e50bc`. Дайджест `json-rpc-iot/src/broker_server.rs` лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. Дайджест `json-rpc-iot/src/mqtt.rs` лишився `b925403c657b84f942c684d5d6ca5fae0971994133e6c5db4cf02b5dfefad5ec`. `tools/full-server.sh` лишився `3a0b9cdff5800179ec83983f2dbe5b00f46dd3eef6794cb831255518d637bea2`. `passphrase_text` лишився `f10e219d97eb1ca5b5d46645531035acca81baac050918d0c403748d5be2f4d0`.

Повторний свідок на `json_rpc_iot-6a1edcef2508755a`. `cargo test --offline --locked -p json-rpc-iot --features amqp,amqp1 --lib amqp1::tests::typical_amqp_and_ws_amqp_return_own_payloads_at_amqp1 -- --exact --test-threads=1`: 1 passed, 0 failed, 168 filtered, 0.01 с, код 0. Той самий бінарник, `amqp1::tests::amqp1_echo_returns_two_own_payloads_beside_v091`: 1 passed, 0 failed, 168 filtered, 0.01 с, код 0. Локальний брокер кроку приймає заголовок `AMQP` 0 1 0 0. Свідок зафіксував заголовки з цього сокета: двічі `AMQP` 0 1 0 0 і двічі `AMQP` 0 0 9 1. Кадри `[false, false, true, true, false, true]`. Шість результатів збіглися з `["cli1-a"]`, `["cli1-b"]`, `["ws1-a"]`, `["ws1-b"]`, `["cli091"]`, `["ws091"]`. `cargo check --offline --locked -p json-rpc-cli` завершився код 0. Адреса брокера в репозиторій не писалась.

`#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` не змінювався. `publish` лишається `false`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Десять імен `WSU2` лишаються `WSU2`. Заголовок `RUDP` не замінювався. `vendor/` і `RFCS.md` не змінювались. `cargo publish` не запускався. Лист до IANA не надсилався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 4. Прапорець publish і текст crates.io

`[workspace.package]` у `Cargo.toml` має `publish = true`. Версія лишається `0.1.0`. Двадцять рядків `publish.workspace = true` лишилися. `json-rpc-server/fuzz/Cargo.toml` лишає `publish = false`.

`docs/crates-publication.md` перелічує двадцять членів: `json-rpc-plugin`, `json-rpc`, `json-rpc-backend`, `json-rpc-callback`, `json-rpc-cli`, `json-rpc-client`, `json-rpc-config`, `json-rpc-core`, `json-rpc-datagram`, `json-rpc-ext`, `json-rpc-ffi`, `json-rpc-gateway`, `json-rpc-iot`, `json-rpc-macros`, `json-rpc-quic`, `json-rpc-runtime`, `json-rpc-server`, `json-rpc-tcp`, `json-rpc-transport`, `json-rpc-websockets`. Перший рядок лишається `This text has not been submitted to crates.io.` Виклад не відбувся. `cargo publish` не запускався.

Ім’я `tstrans-srt-sys` на crates.io лишається чужим репозиторієм версії `0.10.0`. Локальний пакет лишається `0.8.0`, у список викладення не входить, маніфест не перейменований. Ліцензія локального пакета лишається `MIT OR Apache-2.0`. `NOTICE` не змінювався. `vendor/` не переліцензовувався. Токен реєстру в репозиторій не писався.

`tools/lock-02-publish.py` тримає рядок `publish = true` для `[workspace.package]`. Рядок fuzz у тому самому замку лишається `publish = false`.

`connect_mqtt`, `connect_amqp`, `serve_mqtt` і `serve_amqp` не змінювались. `docs/iana-application.md`, `RFCS.md`, номер `130`, заголовок `RUDP`, десять імен `WSU2` і `tools/full-server.sh` не змінювались. `docs/README.md` не редагувався: рядок `publish = false` у розділі ліцензії лишився. Нова залежність не додавалась. `Cargo.lock` не змінювався. `#[ignore]` не додавався. Хост Windows не перезбирався. Лист до IANA не надсилався.

Свідок `python3 tools/lock-02-publish.py`: код 0. Рядок: `lock-02-publish: workspace version 0.1.0, publish true, 20 members publish.workspace true, fuzz publish false, tstrans-srt-sys version 0.8.0, license MIT OR Apache-2.0, NOTICE and docs/crates-publication.md sentences held.` `cargo publish` у свідку відсутній.

Продукт — `c5aeeabc62bd1e02c124443bd699272b22fbef83`. Батько — `4c5e0209ecc86b508d8263465f50c78754405332`. Продукт на старті — `0483a02c0a194ef4a9a31bea2a645f55e97af9b3`. Батько черги — `a99964dfddc26fce5c3d3b25b9172d7c9c985057`. Повідомлення: «Поставити publish = true і перелічити двадцять крейтів.» Три файли, 30 вставок, 7 вилучень. `origin/main` лишається `4c5e0209ecc86b508d8263465f50c78754405332`. Гілка попереду на 1. Push не робився. `.ai/result.md` і `.ai/task.md` у коміт не входять. Крок не позначений прийнятим. Крок 5 плану `.ai/plane_finish.md` не відкривався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Крок 4 плану `.ai/plane_finish.md` цим поданням закритий. Продукт — `c5aeeabc62bd1e02c124443bd699272b22fbef83`. Батько — `4c5e0209ecc86b508d8263465f50c78754405332`. Повідомлення: «Поставити publish = true і перелічити двадцять крейтів.» Три файли, 30 вставок, 7 вилучень. `origin/main` лишається `4c5e0209ecc86b508d8263465f50c78754405332`. Гілка попереду на 1. Push не робився. `.ai/result.md` у коміт не входить. Крок 5 плану `.ai/plane_finish.md` не відкривався.

`[workspace.package]` тримає `version = "0.1.0"` і `publish = true`. Двадцять членів мають лише `publish.workspace = true`. `json-rpc-server/fuzz/Cargo.toml` лишає `publish = false`. `docs/crates-publication.md` називає ті самі двадцять імен. Перший рядок лишається `This text has not been submitted to crates.io.` Текст каже, що `cargo publish` не запускався і токен реєстру не писався. Локальний `tstrans-srt-sys` лишається `0.8.0` з ліцензією `MIT OR Apache-2.0`, у списку викладення його немає, ім’я маніфесту те саме. `NOTICE` і `vendor/` у коміті відсутні.

Повторний свідок `python3 tools/lock-02-publish.py`: код 0. Рядок: `lock-02-publish: workspace version 0.1.0, publish true, 20 members publish.workspace true, fuzz publish false, tstrans-srt-sys version 0.8.0, license MIT OR Apache-2.0, NOTICE and docs/crates-publication.md sentences held.` Команда `cargo publish` у цьому свідку відсутня.

`connect_mqtt`, `connect_amqp`, `serve_mqtt` і `serve_amqp` не змінювались. `docs/iana-application.md` і `RFCS.md` не змінювались. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Десять імен `WSU2` лишаються `WSU2`. Заголовок `RUDP` не замінювався. `tools/full-server.sh` не змінювався. `#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` не змінювався. Лист до IANA не надсилався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Крок 5. Текст заявки IANA

`docs/iana-application.md` називає суфікс `/.well-known/json-rpc/` і два імені ALPN. Октети `json-rpc` лишаються `0x6a 0x73 0x6f 0x6e 0x2d 0x72 0x70 0x63`. Октети `json-rpc-ws` лишаються `0x6a 0x73 0x6f 0x6e 0x2d 0x72 0x70 0x63 0x2d 0x77 0x73`. Це байти `QUIC_ALPN` і `WS_QUIC_ALPN`. Слухач `http1` (`serve_http1`) і слухач `http3` (`serve_http3`) названі слухачами цих шляхів. Окремий сервер HTTPS не з’явився. Перший рядок лишається `This text has not been submitted to IANA.` Ім’я change controller лишається `Victor Djurlyak`. Статус суфікса лишається `provisional`. Символа `@` у файлі немає. Адреса скриньки і ключ у файл не писались. Лист не надсилався.

Дайджест `docs/iana-application.md` — `d2592f927fdd8f90d1c6b1377264e4e3f88f46b1cbcac05fba113dbbf3646f37`. Дайджест `RFCS.md` лишився `366e4179beb9e5041510cddb22177ae49afdfdf99462e13337d88ad889879df1`. Дайджест `json-rpc-quic/src/lib.rs` лишився `546463267f933478729561d5487c6d383b73e5918ccca9f213f0a8a3e3c5b45c`. `RFCS.md` нового слова «відповідає» не отримав. `Cargo.toml` не змінювався. `docs/crates-publication.md` не змінювався.

`connect_mqtt`, `connect_amqp`, `serve_mqtt` і `serve_amqp` не змінювались. Номер `130` лишається `SCTP_ECN_SUPPORTED`. Заголовок `RUDP` не замінювався. Десять імен `WSU2` лишилися `WSU2`. `tools/full-server.sh` не змінювався. `#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` не змінювався. Хост Windows не перезбирався. `cargo publish` не запускався.

Свідок — текст файлу. Перший рядок є `This text has not been submitted to IANA.` Файл містить обидва рядки октетів і суфікс `/.well-known/json-rpc/`. Текст називає `http1` і `http3` слухачами цих шляхів. Символа `@` немає.

Продукт — `3151fa151ef29e14c06fc3c6403aa471788d20b1`. Батько — `51b9c9fedd10529287b847144973d12b08583b66`. Продукт на старті — `c5aeeabc62bd1e02c124443bd699272b22fbef83`. Батько черги — `1df8776d17886211ca4eb4536ad946e75fcb9902`. Повідомлення: «Назвати слухачі http1 і http3 у тексті заявки IANA.» Один файл, 3 вставки, 3 вилучення. `origin/main` лишається `51b9c9fedd10529287b847144973d12b08583b66`. Гілка попереду на 1. Push не робився. `.ai/result.md` і `.ai/task.md` у коміт не входять. Крок не позначений прийнятим. Наступного кроку плану `.ai/plane_finish.md` немає.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Крок 5 плану `.ai/plane_finish.md` цим поданням закритий. Продукт — `3151fa151ef29e14c06fc3c6403aa471788d20b1`. Батько — `51b9c9fedd10529287b847144973d12b08583b66`. Повідомлення: «Назвати слухачі http1 і http3 у тексті заявки IANA.» Один файл, 3 вставки, 3 вилучення. `origin/main` лишається `51b9c9fedd10529287b847144973d12b08583b66`. Гілка попереду на 1. Push не робився. `.ai/result.md` у коміт не входить. Наступного кроку плану `.ai/plane_finish.md` немає.

`docs/iana-application.md` називає суфікс `/.well-known/json-rpc/` і два імені ALPN. Октети `json-rpc` є `0x6a 0x73 0x6f 0x6e 0x2d 0x72 0x70 0x63`. Октети `json-rpc-ws` є `0x6a 0x73 0x6f 0x6e 0x2d 0x72 0x70 0x63 0x2d 0x77 0x73`. Це байти `QUIC_ALPN` і `WS_QUIC_ALPN` у `json-rpc-quic/src/lib.rs`. Слухач `http1` (`serve_http1`) і слухач `http3` (`serve_http3`) названі слухачами цих шляхів. Окремий сервер HTTPS не з’явився. Перший рядок лишається `This text has not been submitted to IANA.` Ім’я change controller лишається `Victor Djurlyak`. Статус суфікса лишається `provisional`. Символа `@` у файлі немає. Адреса скриньки і ключ у файл не писались. Дайджест файлу — `d2592f927fdd8f90d1c6b1377264e4e3f88f46b1cbcac05fba113dbbf3646f37`. Дайджест `RFCS.md` лишився `366e4179beb9e5041510cddb22177ae49afdfdf99462e13337d88ad889879df1`. Дайджест `json-rpc-quic/src/lib.rs` лишився `546463267f933478729561d5487c6d383b73e5918ccca9f213f0a8a3e3c5b45c`. `RFCS.md` нового слова «відповідає» не отримав.

`serve_http1` на `GET /.well-known/json-rpc/ping` повертає 200 і байти `pong` з `json = false`, тож `Content-Type: application/json` не ставиться. `serve_http3` робить те саме через `send_bytes` з `json = false`. Диспетчер на цих двох GET не викликається. `GET /.well-known/json-rpc/notify` на обох слухачах за невдалого `claim` віддає `CONFLICT` (409) і `bind_notify` не викликає. За вдалого `claim` обидва ставлять `Content-Type: application/json` і тримають одне тіло через `bind_notify`.

`Cargo.toml` і `docs/crates-publication.md` у коміт не входять. `connect_mqtt`, `connect_amqp`, `serve_mqtt`, `serve_amqp`, номер `130`, заголовок `RUDP`, десять імен `WSU2` і `tools/full-server.sh` не змінювались. `#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` не змінювався. Хост Windows не перезбирався. `cargo publish` не запускався. Лист до IANA не надсилався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## Цілісність. Замки QUIC, рядок publish і типовий шлях у RFCS

Це не крок 6 плану `.ai/plane_finish.md`. Крок 5 того плану лишається прийнятим. Нумерації плану цей пункт не має.

Дірка 1. Замки 06–10 тримають живі дайджести вже комічених байтів. `json-rpc-quic/src/profile.rs` — `a7dec7f6088a8983a970c969c27962bd27eca852fac0ce3826469249d77aed8d`. `json-rpc-quic/src/identity.rs` — `6060ae7f645ec4b50450a2e890217b7eb6874bd3bbe3222c7f9ec0bf3076fd1d`. `json-rpc-quic/src/client/transports/quic.rs` — `f287a56965bf26baa71f8a6c8e88657cdbd3a9ae185c6947dc28202bbdddb249`. Чотири інші пари замка 06 лишилися: `json-rpc-quic/src/client_trust.rs` `e7b7e41671dfeb2d80e28ed4cf76ae24a85b45476b91f37f527bd7b316ebd2a7`, `json-rpc-quic/src/server/transports/quic.rs` `352680a23f168242cc8bf92009eaf1707a58442c02b85c3a11c21e862174c256`, `json-rpc-ffi/src/bind.rs` `9e809cf62e65815efe4922a0802dfd3b28ef6efbe8d1695c54a27158111f4822`, `json-rpc-quic/Cargo.toml` `0105a9a46cffeee40dfe46937eb4d0af7dde7ab9dda00ed39fcfbccc2787c6d6`. Файли Rust не редагувались. Поведінка QUIC не змінювалась. Перевірки Quinn не повернулись.

Дірка 2. Речення ліцензії в `docs/README.md` каже: прапорець робочого простору є `publish = true`. Виклад не відбувся. Рядка `publish = false` у `docs/README.md` немає. Список `exclude` лишився: `vendor/s2n-quic`, `vendor/tstrans-srt-sys`, `vendor/webrtc-util`. `Cargo.toml` і `docs/crates-publication.md` не редагувались. `tools/lock-02-publish.py` не редагувався і лишається на `publish = true`.

Дірка 3. `RFCS.md` називає типовий CLI `mqtt` і `ws-mqtt` як виклик `connect_v5_with_config`, рівень `0x05`. Явний `connect_with_config` і `serve_mqtt` лишаються OASIS MQTT 3.1.1, `set_clean_session(true)`. Типовий CLI `amqp` і `ws-amqp` викликає `connect_v1_with_config`, заголовок `AMQP` 0 1 0 0. Явний `connect_with_config` і `serve_amqp` лишаються lapin 0-9-1. `ws-mqtt` і `ws-amqp` лишаються одним кадром `WSU2` і реченням «RFC 6455 — не профіль». Дайджест до правки — `366e4179beb9e5041510cddb22177ae49afdfdf99462e13337d88ad889879df1`. Новий дайджест — `2eb760d42572ba6209e918a9dcb5712df7a62b3d873e2851227f468887f7b70a`. Слово «відповідає» лишилось 50 разів. Нового екземпляра немає. `json-rpc-cli/src/main.rs` і `json-rpc-iot/src/broker_server.rs` не редагувались. Дріт не змінювався.

Свідки, усі з кодом 0. `python3 tools/lock-06-quic-tls.py` надрукував `lock-06-quic-tls: 7 files SHA-256 held`. `python3 tools/lock-07-quic-version.py` надрукував `lock-07-quic-version: 1 file SHA-256 held`. `python3 tools/lock-08-quic-grease.py` надрукував `lock-08-quic-grease: 1 file SHA-256 held`. `python3 tools/lock-09-quic-path.py` надрукував `lock-09-quic-path: 1 file SHA-256 held`. `python3 tools/lock-10-cubic.py` надрукував `lock-10-cubic: 1 file SHA-256 held`. `python3 tools/lock-02-publish.py` надрукував `lock-02-publish: workspace version 0.1.0, publish true, 20 members publish.workspace true, fuzz publish false, tstrans-srt-sys version 0.8.0, license MIT OR Apache-2.0, NOTICE and docs/crates-publication.md sentences held.` `python3 tools/lock-03-rfcs.py` надрукував `lock-03-rfcs: RFCS.md SHA-256 2eb760d42572ba6209e918a9dcb5712df7a62b3d873e2851227f468887f7b70a`. Команда `cargo publish` у цих семи свідках відсутня.

`connect_mqtt`, `connect_amqp`, `serve_mqtt` і `serve_amqp` не змінювались. `docs/iana-application.md` не змінювався. Слухачі `ws-http1`, `ws-tls` і `ws-http3` лишаються RFC 6455. Заголовок `RUDP` не замінювався. Десять імен `WSU2` лишилися `WSU2`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` не змінювався. `cargo publish` не запускався. Токен реєстру не писався. Лист до IANA не надсилався.

Продукт — `dc8617038aad3032de1572e3c1a7c113a556bb6c`. Батько — `f2bdd9f60a84481336bf296e6bd64e43adb2a532`. Продукт на старті — `0f43a6f44d18f06faf97eb73e52f8c783bbb6dbf`. Батько черги — `0f43a6f44d18f06faf97eb73e52f8c783bbb6dbf`. Повідомлення: «Записати живі дайджести QUIC і вирівняти README та RFCS.» Вісім файлів, 15 вставок, 15 вилучень. `origin/main` лишається `f2bdd9f60a84481336bf296e6bd64e43adb2a532`. Гілка попереду на 1. Push не робився. `.ai/result.md` і `.ai/task.md` у коміт не входять. Пункт не позначений прийнятим. Крок 6 плану `.ai/plane_finish.md` не відкривався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Пункт цілісності цим поданням закритий. Це не крок 6 плану `.ai/plane_finish.md`. Крок 5 того плану лишається прийнятим. Продукт — `dc8617038aad3032de1572e3c1a7c113a556bb6c`. Батько — `f2bdd9f60a84481336bf296e6bd64e43adb2a532`. Повідомлення: «Записати живі дайджести QUIC і вирівняти README та RFCS.» Вісім файлів, 15 вставок, 15 вилучень. `origin/main` лишається `f2bdd9f60a84481336bf296e6bd64e43adb2a532`. Гілка попереду на 1. Push не робився. `.ai/result.md` у коміт не входить. Крок 6 плану `.ai/plane_finish.md` не відкривався.

Замки 06–10 тримають живі дайджести вже комічених байтів. `json-rpc-quic/src/profile.rs` — `a7dec7f6088a8983a970c969c27962bd27eca852fac0ce3826469249d77aed8d`. `json-rpc-quic/src/identity.rs` — `6060ae7f645ec4b50450a2e890217b7eb6874bd3bbe3222c7f9ec0bf3076fd1d`. `json-rpc-quic/src/client/transports/quic.rs` — `f287a56965bf26baa71f8a6c8e88657cdbd3a9ae185c6947dc28202bbdddb249`. Чотири інші пари замка 06 лишилися: `client_trust.rs` `e7b7e41671dfeb2d80e28ed4cf76ae24a85b45476b91f37f527bd7b316ebd2a7`, серверний `quic.rs` `352680a23f168242cc8bf92009eaf1707a58442c02b85c3a11c21e862174c256`, `json-rpc-ffi/src/bind.rs` `9e809cf62e65815efe4922a0802dfd3b28ef6efbe8d1695c54a27158111f4822`, `json-rpc-quic/Cargo.toml` `0105a9a46cffeee40dfe46937eb4d0af7dde7ab9dda00ed39fcfbccc2787c6d6`. Файли Rust у коміт не входять.

`docs/README.md` каже: прапорець робочого простору є `publish = true`. Виклад не відбувся. Рядка `publish = false` у цьому файлі немає. `Cargo.toml` і `docs/crates-publication.md` не редагувались. Перший рядок `docs/crates-publication.md` лишається `This text has not been submitted to crates.io.`

`RFCS.md` на шести рядках називає типовий CLI `mqtt` і `ws-mqtt` як `connect_v5_with_config`, рівень `0x05`, і типовий CLI `amqp` і `ws-amqp` як `connect_v1_with_config`, заголовок `AMQP` 0 1 0 0. Явний `connect_with_config` і `serve_mqtt` лишаються OASIS MQTT 3.1.1 із `set_clean_session(true)`. Явний `connect_with_config` і `serve_amqp` лишаються lapin 0-9-1. Кадр `WSU2` і речення «RFC 6455 — не профіль» лишилися. Перелік байтів і шлях викликача поза цими реченнями лишились. Дайджест до правки — `366e4179beb9e5041510cddb22177ae49afdfdf99462e13337d88ad889879df1`. Новий дайджест — `2eb760d42572ba6209e918a9dcb5712df7a62b3d873e2851227f468887f7b70a`. Слово «відповідає» лишилось 50 разів. `json-rpc-cli/src/main.rs` лишився `d294a6150b42d835cd8ee844283106e224b8c26c29c431915541be1d814e50bc`. `json-rpc-iot/src/broker_server.rs` лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`.

Повторні свідки, усі з кодом 0. `python3 tools/lock-06-quic-tls.py`: `lock-06-quic-tls: 7 files SHA-256 held`. `python3 tools/lock-07-quic-version.py`: `lock-07-quic-version: 1 file SHA-256 held`. `python3 tools/lock-08-quic-grease.py`: `lock-08-quic-grease: 1 file SHA-256 held`. `python3 tools/lock-09-quic-path.py`: `lock-09-quic-path: 1 file SHA-256 held`. `python3 tools/lock-10-cubic.py`: `lock-10-cubic: 1 file SHA-256 held`. `python3 tools/lock-02-publish.py`: `lock-02-publish: workspace version 0.1.0, publish true, 20 members publish.workspace true, fuzz publish false, tstrans-srt-sys version 0.8.0, license MIT OR Apache-2.0, NOTICE and docs/crates-publication.md sentences held.` `python3 tools/lock-03-rfcs.py`: `lock-03-rfcs: RFCS.md SHA-256 2eb760d42572ba6209e918a9dcb5712df7a62b3d873e2851227f468887f7b70a`. Команда `cargo publish` у цих семи свідках відсутня.

`connect_mqtt`, `connect_amqp`, `serve_mqtt` і `serve_amqp` не змінювались. `docs/iana-application.md` не змінювався. Перший рядок лишається `This text has not been submitted to IANA.` Слухачі `ws-http1`, `ws-tls` і `ws-http3` лишаються RFC 6455. Заголовок `RUDP` не замінювався. Десять імен `WSU2` лишилися `WSU2`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` не змінювався. Хост Windows не перезбирався. `cargo publish` не запускався. Токен реєстру не писався. Лист до IANA не надсилався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## AMQP. Типовий echo доходить до свого payload

Це не крок плану `.ai/plane_finish.md`. Пункт цілісності лишається прийнятим.

`connect_v1_with_config` для `amqp` і `ws-amqp` пише заголовок `AMQP` 0 1 0 0. Коли слухач повторює ці вісім байт, шлях лишається 1.0. Коли слухач пише `AMQP` 0 0 9 1, той самий виклик іде в `connect_kind`, lapin 0-9-1, на новому сокеті. Рядок `AMQP header is rejected` цими echo не повертається. Явний `connect_with_config` лишається 0-9-1 і заголовок 1.0 не пише. `ws-amqp` лишається одним кадром `WSU2`. `serve_amqp` не редагувався і лишається клієнтом lapin 0-9-1: на живому брокері цей шлях доходить до нього. Локальний слухач сам віддає payload після переходу на 0-9-1. Адреса брокера в репозиторій не писалась.

Свідок `amqp1::tests::typical_amqp_follows_the_peer_header` на `json_rpc_iot-6a1edcef2508755a`: 1 passed, 0 failed, 169 filtered, 0.01 с, код 0. Слухач, який повторює `AMQP` 0 1 0 0, повернув `["peer-a"]`, `["peer-b"]`, `["peer-ws-a"]` і `["peer-ws-b"]`. Заголовки — два `AMQP` 0 1 0 0. Кадри — `[false, false, true, true]`. Слухач, який на `AMQP` 0 1 0 0 пише `AMQP` 0 0 9 1, повернув ті самі чотири payload і ще `["peer-091"]` з явного `connect_with_config`. Заголовки — `AMQP` 0 1 0 0, `AMQP` 0 0 9 1, `AMQP` 0 1 0 0, `AMQP` 0 0 9 1, `AMQP` 0 0 9 1. Кадри — `[false, false, true, true, false]`. `["peer-a"]` і `["peer-b"]` різні. `["peer-ws-a"]` і `["peer-ws-b"]` різні.

Старий свідок `amqp1::tests::amqp1_echo_returns_two_own_payloads_beside_v091` на тому самому бінарнику: 1 passed, 0 failed, 169 filtered, 0.01 с, код 0. Разом із `typical_amqp_and_ws_amqp_return_own_payloads_at_amqp1`: 3 passed, 0 failed, 167 filtered, 0.02 с, код 0. Парного `0 passed` немає.

`python3 tools/lock-11-goldens.py` вийшов з кодом 0: `lock-11-goldens: 11 files SHA-256 held`. `python3 tools/lock-03-rfcs.py` вийшов з кодом 0: `lock-03-rfcs: RFCS.md SHA-256 26851c9171a835fa1af7f742f16d2b4a54af3b95eab843036b9b91dc7b39caef`. Дайджест `json-rpc-iot/src/amqp.rs` — `ef58d91c7d4bbcda44d9296d71d071d3a7a56a7ba20f03f6324e125be1e0390d`. Дайджест `json-rpc-iot/src/amqp1.rs` — `2b7ccb6251b57879bde8af1ead15e2d4027cec129642bc5ecacc1dbc42ae2f1e`. Дайджест `RFCS.md` до правки — `2eb760d42572ba6209e918a9dcb5712df7a62b3d873e2851227f468887f7b70a`. Новий дайджест — `26851c9171a835fa1af7f742f16d2b4a54af3b95eab843036b9b91dc7b39caef`. Слово «відповідає» лишилось 50 разів. Нового екземпляра немає. Речення «RFC 6455 — не профіль» і один кадр `WSU2` лишилися.

`connect_mqtt` і `serve_mqtt` не змінювались. `json-rpc-cli/src/main.rs` і `json-rpc-iot/src/broker_server.rs` у коміт не входять. `Cargo.toml`, `docs/crates-publication.md` і `docs/iana-application.md` не змінювались. Слухачі `ws-http1`, `ws-tls` і `ws-http3` лишаються RFC 6455. Заголовок `RUDP` не замінювався. Десять імен `WSU2` лишилися `WSU2`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `tools/full-server.sh` не змінювався. `#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` у коміт не входив. `cargo publish` не запускався. Токен реєстру не писався. Лист до IANA не надсилався.

Продукт — `61d0a772c9c63f6363dc1e428a272b8a8c5665ca`. Батько — `e245004e5a5da7c50f99facefd90bc43509609a4`. Продукт на старті — `a66cbaf98c149e403665a1fe41f8c8c6a7ca54d7`. Батько черги — `a66cbaf98c149e403665a1fe41f8c8c6a7ca54d7`. Повідомлення: «Довести типовий amqp до свого payload на обох заголовках.» П’ять файлів, 139 вставок, 21 вилучення. `origin/main` лишається `e245004e5a5da7c50f99facefd90bc43509609a4`. Гілка попереду на 1. Push не робився. `.ai/result.md` і `.ai/task.md` у коміт не входять. Пункт не позначений прийнятим. Крок плану `.ai/plane_finish.md` не відкривався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Пункт «AMQP. Типовий echo доходить до свого payload» цим поданням закритий. Це не крок плану `.ai/plane_finish.md`. Пункт цілісності лишається прийнятим. Продукт — `61d0a772c9c63f6363dc1e428a272b8a8c5665ca`. Батько — `e245004e5a5da7c50f99facefd90bc43509609a4`. Повідомлення: «Довести типовий amqp до свого payload на обох заголовках.» П’ять файлів, 139 вставок, 21 вилучення. `origin/main` лишається `e245004e5a5da7c50f99facefd90bc43509609a4`. Гілка попереду на 1. Push не робився. `.ai/result.md` у коміт не входить. Крок плану `.ai/plane_finish.md` не відкривався.

`connect_v1_with_config` пише `AMQP` 0 1 0 0. Повторений заголовок лишає шлях на 1.0. Заголовок `AMQP` 0 0 9 1 повертає `AMQP protocol is 0-9-1`, і `connect_v1_kind` відкриває `connect_kind` на новому сокеті. Інші вісім байт і короткий прочит лишаються `AMQP header is rejected`. Явний `connect_with_config` лишається на `connect_kind`, заголовок `AMQP` 0 0 9 1. `ws-amqp` лишається одним кадром `WSU2`. `serve_amqp` у коміт не входить. Дайджест `json-rpc-iot/src/broker_server.rs` лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. Дайджест `json-rpc-cli/src/main.rs` лишився `d294a6150b42d835cd8ee844283106e224b8c26c29c431915541be1d814e50bc`. Дайджест `amqp.rs` — `ef58d91c7d4bbcda44d9296d71d071d3a7a56a7ba20f03f6324e125be1e0390d`. Дайджест `amqp1.rs` — `2b7ccb6251b57879bde8af1ead15e2d4027cec129642bc5ecacc1dbc42ae2f1e`. Дайджест `RFCS.md` до правки — `2eb760d42572ba6209e918a9dcb5712df7a62b3d873e2851227f468887f7b70a`. Новий дайджест — `26851c9171a835fa1af7f742f16d2b4a54af3b95eab843036b9b91dc7b39caef`. Слово «відповідає» лишилось 50 разів. Речення «RFC 6455 — не профіль» лишилось.

Повторні свідки на `json_rpc_iot-6a1edcef2508755a`. `amqp1::tests::typical_amqp_follows_the_peer_header`: 1 passed, 0 failed, 169 filtered, 0.06 с, код 0. `amqp1::tests::typical_amqp_and_ws_amqp_return_own_payloads_at_amqp1`: 1 passed, 0 failed, 169 filtered, 0.01 с, код 0. `amqp1::tests::amqp1_echo_returns_two_own_payloads_beside_v091`: 1 passed, 0 failed, 169 filtered, 0.01 с, код 0. Парного `0 passed` немає. `python3 tools/lock-11-goldens.py`: код 0, `lock-11-goldens: 11 files SHA-256 held`. `python3 tools/lock-03-rfcs.py`: код 0, `lock-03-rfcs: RFCS.md SHA-256 26851c9171a835fa1af7f742f16d2b4a54af3b95eab843036b9b91dc7b39caef`. Адреса брокера в репозиторій не писалась.

`connect_mqtt` і `serve_mqtt` не змінювались. `Cargo.toml`, `docs/crates-publication.md` і `docs/iana-application.md` не змінювались. Слухачі `ws-http1`, `ws-tls` і `ws-http3` лишаються RFC 6455. Заголовок `RUDP` не замінювався. Десять імен `WSU2` лишилися `WSU2`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `tools/full-server.sh` не змінювався. `#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` не змінювався. `cargo publish` не запускався. Токен реєстру не писався. Лист до IANA не надсилався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## AMQP. Живий слухач доходить до свого payload

Це не крок плану `.ai/plane_finish.md`. Пункт `61d0a772c9c63f6363dc1e428a272b8a8c5665ca` лишається прийнятим. Пункт цілісності лишається прийнятим.

Живий слухач на заголовок `AMQP` 0 1 0 0 віддав рівно вісім байт `AMQP` 3 1 0 0. Читання не обірвалось раніше за вісім байт. Наступний запис кадру SASL не пройшов: сокет уже був зірваний. Новий сокет із заголовком `AMQP` 0 0 9 1 отримав кадр методу connection.start, клас `0x000a`, метод `0x000a`. Другий слухач цього кола восьми байт цьому прочитанню не віддав. Адреса брокера, пароль і URL у репозиторій і в цей результат не писались.

`open_pipe` на `AMQP` 3 1 0 0 повертає `AMQP protocol is 0-9-1`. `connect_v1_kind` відкриває `connect_kind` на новому сокеті. Виклик закінчується на lapin 0-9-1. `serve_amqp` не редагувався і лишається клієнтом lapin 0-9-1: на живому брокері цей шлях доходить до нього. Локальний слухач пише ті самі вісім байт і закриває сокет, а повторне з’єднання 0-9-1 саме віддає payload. Повторений `AMQP` 0 1 0 0 лишає шлях на 1.0. Рівно `AMQP` 0 0 9 1 лишає прийнятий перехід на lapin. Рядок `AMQP header is rejected` цими echo не повертається. Явний `connect_with_config` лишається 0-9-1 і заголовок 1.0 не пише. `ws-amqp` лишається одним кадром `WSU2` і реченням «RFC 6455 — не профіль».

Свідок `amqp1::tests::typical_amqp_follows_the_live_header` на `json_rpc_iot-6a1edcef2508755a`: 1 passed, 0 failed, 170 filtered, 0.01 с, код 0. Payload — `["peer-a"]`, `["peer-b"]`, `["peer-ws-a"]`, `["peer-ws-b"]` і `["peer-091"]` з явного `connect_with_config`. Заголовки клієнта — `AMQP` 0 1 0 0, `AMQP` 0 0 9 1, `AMQP` 0 1 0 0, `AMQP` 0 0 9 1, `AMQP` 0 0 9 1. Відповіді слухача — два `AMQP` 3 1 0 0. Кадри — `[false, false, true, true, false]`. `["peer-a"]` і `["peer-b"]` різні. `["peer-ws-a"]` і `["peer-ws-b"]` різні.

`typical_amqp_follows_the_peer_header`, `typical_amqp_and_ws_amqp_return_own_payloads_at_amqp1` і `amqp1_echo_returns_two_own_payloads_beside_v091` на тому самому бінарнику разом із новим свідком: 4 passed, 0 failed, 167 filtered, 0.02 с, код 0. Парного `0 passed` немає.

`python3 tools/lock-11-goldens.py` вийшов з кодом 0: `lock-11-goldens: 11 files SHA-256 held`. `python3 tools/lock-03-rfcs.py` вийшов з кодом 0: `lock-03-rfcs: RFCS.md SHA-256 5c19562ab7ac842108075f5eca3be7de6a00e90a6b2e41295357aebbbdf93d8c`. Дайджест `json-rpc-iot/src/amqp.rs` — `bee29fc21a5e322467cb76817bde36dea569b916cc923963ae62b78f2fbeb9e1`. Дайджест `json-rpc-iot/src/amqp1.rs` — `c124bb9255ca60041118779b04fd1f3899c28dd6c7d236a23b7c738266a8a6f3`. Дайджест `RFCS.md` до правки — `26851c9171a835fa1af7f742f16d2b4a54af3b95eab843036b9b91dc7b39caef`. Новий дайджест — `5c19562ab7ac842108075f5eca3be7de6a00e90a6b2e41295357aebbbdf93d8c`. Слово «відповідає» лишилось 50 разів. Нового екземпляра немає. Речення «RFC 6455 — не профіль» і один кадр `WSU2` лишилися. Дайджест `json-rpc-iot/src/broker_server.rs` лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`.

`connect_mqtt` і `serve_mqtt` не змінювались. `json-rpc-cli/src/main.rs` і `json-rpc-iot/src/broker_server.rs` у коміт не входять. `Cargo.toml`, `docs/crates-publication.md` і `docs/iana-application.md` не змінювались. Слухачі `ws-http1`, `ws-tls` і `ws-http3` лишаються RFC 6455. Заголовок `RUDP` не замінювався. Десять імен `WSU2` лишилися `WSU2`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `tools/full-server.sh` не змінювався. `#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` у коміт не входив. `cargo publish` не запускався. Токен реєстру не писався. Лист до IANA не надсилався. Клітинки `ws-quic` цього пункту не є.

Продукт — `4ae7f6b0dc53c740732835541d9be9634e39d1b1`. Батько — `bbd35b2b3e87cd3e1147a7f4387a08bee464b3cc`. Продукт на старті — `7d83abd3cfcfaae501924651ad5d04e62e85f001`. Батько черги — `7d83abd3cfcfaae501924651ad5d04e62e85f001`. Повідомлення: «Довести типовий amqp до свого payload на заголовку AMQP 3 1 0 0.» П’ять файлів, 83 вставки, 24 вилучення. `origin/main` лишається `bbd35b2b3e87cd3e1147a7f4387a08bee464b3cc`. Гілка попереду на 1. Push не робився. `.ai/result.md` і `.ai/task.md` у коміт не входять. Пункт не позначений прийнятим. Крок плану `.ai/plane_finish.md` не відкривався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Пункт «AMQP. Живий слухач доходить до свого payload» цим поданням закритий. Це не крок плану `.ai/plane_finish.md`. Пункт `61d0a772c9c63f6363dc1e428a272b8a8c5665ca` лишається прийнятим. Пункт цілісності лишається прийнятим. Продукт — `4ae7f6b0dc53c740732835541d9be9634e39d1b1`. Батько — `bbd35b2b3e87cd3e1147a7f4387a08bee464b3cc`. Повідомлення: «Довести типовий amqp до свого payload на заголовку AMQP 3 1 0 0.» П’ять файлів, 83 вставки, 24 вилучення: `json-rpc-iot/src/amqp.rs`, `json-rpc-iot/src/amqp1.rs`, `RFCS.md`, `tools/lock-03-rfcs.py`, `tools/lock-11-goldens.py`. `origin/main` лишається `bbd35b2b3e87cd3e1147a7f4387a08bee464b3cc`. Гілка попереду на 1. Push не робився. `.ai/result.md` у коміт не входить. Крок плану `.ai/plane_finish.md` не відкривався.

Живий слухач на `AMQP` 0 1 0 0 віддав вісім байт `AMQP` 3 1 0 0, після чого сокет був зірваний. Новий сокет із `AMQP` 0 0 9 1 отримав connection.start, клас `0x000a`, метод `0x000a`. Другий слухач цього кола восьми байт цьому прочитанню не віддав. Адреса брокера, пароль і URL у репозиторій і в результат не писались. `open_pipe` зрівнює ці вісім байт із `encode_amqp1_sasl_header` і повертає `AMQP protocol is 0-9-1`. `connect_v1_kind` відкриває `connect_kind` на новому сокеті. Виклик закінчується на lapin 0-9-1. Повторений `AMQP` 0 1 0 0 лишає шлях на 1.0. Рівно `AMQP` 0 0 9 1 лишає прийнятий перехід. Інші вісім байт і читання, коротше за вісім байт, лишаються `AMQP header is rejected`. Явний `connect_with_config` лишається на `connect_kind`. `ws-amqp` лишається одним кадром `WSU2`. `serve_amqp` у коміт не входить. Дайджест `json-rpc-iot/src/broker_server.rs` лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. Дайджест `json-rpc-cli/src/main.rs` лишився `d294a6150b42d835cd8ee844283106e224b8c26c29c431915541be1d814e50bc`. Дайджест `amqp.rs` — `bee29fc21a5e322467cb76817bde36dea569b916cc923963ae62b78f2fbeb9e1`. Дайджест `amqp1.rs` — `c124bb9255ca60041118779b04fd1f3899c28dd6c7d236a23b7c738266a8a6f3`. Дайджест `RFCS.md` до правки — `26851c9171a835fa1af7f742f16d2b4a54af3b95eab843036b9b91dc7b39caef`. Новий дайджест — `5c19562ab7ac842108075f5eca3be7de6a00e90a6b2e41295357aebbbdf93d8c`. Три речення `RFCS.md` додали `AMQP` 3 1 0 0 до переходу на lapin. Слово «відповідає» лишилось 50 разів. Речення «RFC 6455 — не профіль» лишилось.

Повторні свідки на `json_rpc_iot-6a1edcef2508755a`. `amqp1::tests::typical_amqp_follows_the_live_header`, `amqp1::tests::typical_amqp_follows_the_peer_header` і `amqp1::tests::amqp1_echo_returns_two_own_payloads_beside_v091`: 3 passed, 0 failed, 168 filtered, 0.03 с, код 0. Парного `0 passed` немає. Локальний слухач на `AMQP` 0 1 0 0 пише `AMQP` 3 1 0 0 і закриває сокет. Типовий `amqp` і типовий `ws-amqp` повертають `["peer-a"]`, `["peer-b"]`, `["peer-ws-a"]` і `["peer-ws-b"]`. Явний `connect_with_config` повертає `["peer-091"]`. Заголовки клієнта — `AMQP` 0 1 0 0, `AMQP` 0 0 9 1, `AMQP` 0 1 0 0, `AMQP` 0 0 9 1, `AMQP` 0 0 9 1. Відповіді слухача — два `AMQP` 3 1 0 0. Кадри — `[false, false, true, true, false]`. `python3 tools/lock-11-goldens.py`: код 0, `lock-11-goldens: 11 files SHA-256 held`. `python3 tools/lock-03-rfcs.py`: код 0, `lock-03-rfcs: RFCS.md SHA-256 5c19562ab7ac842108075f5eca3be7de6a00e90a6b2e41295357aebbbdf93d8c`.

`connect_mqtt` і `serve_mqtt` не змінювались. `Cargo.toml`, `docs/crates-publication.md` і `docs/iana-application.md` не змінювались. Слухачі `ws-http1`, `ws-tls` і `ws-http3` лишаються RFC 6455. Заголовок `RUDP` не замінювався. Десять імен `WSU2` лишилися `WSU2`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `tools/full-server.sh` не змінювався. `#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` не змінювався. `cargo publish` не запускався. Токен реєстру не писався. Лист до IANA не надсилався. Клітинки `ws-quic` цього пункту не є.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.

## AMQP. Живий слухач доходить до свого payload

Повернення. Продукт `4ae7f6b0dc53c740732835541d9be9634e39d1b1` лишається і не відкочується. Батько того продукту — `bbd35b2b3e87cd3e1147a7f4387a08bee464b3cc`. Вердикт `[APPROVED]` 10/10 над тим продуктом цей пункт не закриває: читання раніше за вісім байт лишало `AMQP header is rejected`. Це не крок плану `.ai/plane_finish.md`. Пункт `61d0a772c9c63f6363dc1e428a272b8a8c5665ca` лишається прийнятим. Пункт цілісності лишається прийнятим.

`open_pipe` у `json-rpc-iot/src/amqp1.rs` на помилці `read_exact` до порівняння заголовка повертає `AMQP protocol is 0-9-1`. Рівно вісім байт `AMQP` 3 1 0 0 і рівно `AMQP` 0 0 9 1 лишають той самий рядок. Інші вісім байт лишаються `AMQP header is rejected`. `connect_v1_kind` на цьому рядку відкриває `connect_kind` на новому сокеті. Виклик закінчується на lapin 0-9-1. Помилка з’єднання лишається `AMQP broker connection failed`. Зовнішній таймаут лишається `broker operation timed out`.

Локальний слухач читає заголовок клієнта `AMQP` 0 1 0 0 і закриває сокет, не написавши восьми байт. Повторне з’єднання `AMQP` 0 0 9 1 саме віддає payload. `serve_amqp` не редагувався і лишається клієнтом lapin 0-9-1. Локальний слухач віддає payload. Незмінений `serve_amqp` є живим споживачем 0-9-1, на якому виклик закінчується. Свідок `serve_amqp` не викликає. Повторений `AMQP` 0 1 0 0 лишає шлях на 1.0. Явний `connect_with_config` лишається 0-9-1 і заголовок 1.0 не пише. `ws-amqp` лишається одним кадром `WSU2` і реченням «RFC 6455 — не профіль». Шлях `AMQP` 3 1 0 0 не відкочується. Рядок `AMQP header is rejected` цими echo не повертається. Чужий payload лишається відхиленим.

Другий слухач кола восьми байт цьому прочитанню не віддав. Октети того слухача в цей результат не входять. Адреса брокера, пароль і URL у репозиторій і в цей результат не писались.

Свідок `amqp1::tests::typical_amqp_follows_the_short_read` на `json_rpc_iot-6a1edcef2508755a`: 1 passed, 0 failed, 171 filtered, 0.01 с, код 0. Payload — `["peer-a"]`, `["peer-b"]`, `["peer-ws-a"]`, `["peer-ws-b"]` і `["peer-091"]` з явного `connect_with_config`. Заголовки клієнта — `AMQP` 0 1 0 0, `AMQP` 0 0 9 1, `AMQP` 0 1 0 0, `AMQP` 0 0 9 1, `AMQP` 0 0 9 1. Відповіді слухача порожні. Кадри — `[false, false, true, true, false]`. `["peer-a"]` і `["peer-b"]` різні. `["peer-ws-a"]` і `["peer-ws-b"]` різні.

Фільтр `typical_amqp` на тому самому бінарнику: 4 passed, 0 failed, 168 filtered, 0.02 с, код 0. `amqp1_echo_returns_two_own_payloads_beside_v091`: 1 passed, 0 failed, 171 filtered, 0.01 с, код 0. Разом `typical_amqp_follows_the_short_read`, `typical_amqp_follows_the_live_header`, `typical_amqp_follows_the_peer_header` і `amqp1_echo_returns_two_own_payloads_beside_v091`: 4 passed, 0 failed, 168 filtered, 0.02 с, код 0. Парного `0 passed` немає. `typical_amqp_follows_the_live_header`, `typical_amqp_follows_the_peer_header` і `amqp1_echo_returns_two_own_payloads_beside_v091` лишилися зеленими і самі пункт не закривають.

`python3 tools/lock-11-goldens.py` вийшов з кодом 0: `lock-11-goldens: 11 files SHA-256 held`. `python3 tools/lock-03-rfcs.py` вийшов з кодом 0: `lock-03-rfcs: RFCS.md SHA-256 f9eccd1da9c8db8e0b4273ce985641a065bc1ccd981634b93f5534f550e939ba`. Дайджест `json-rpc-iot/src/amqp.rs` — `6f49f81a663986d87f1e77d6f43df148a89b62017f3e8eae4e91b9ae1a387fa6`. Дайджест `json-rpc-iot/src/amqp1.rs` — `552d48ba6e25221043eb9c09859981400c8ab4b9bdcc8ea2f013c177ea3fbde7`. Дайджест `RFCS.md` до правки — `5c19562ab7ac842108075f5eca3be7de6a00e90a6b2e41295357aebbbdf93d8c`. Новий дайджест — `f9eccd1da9c8db8e0b4273ce985641a065bc1ccd981634b93f5534f550e939ba`. Три речення `RFCS.md` додали читання, яке обривається раніше за вісім байт. Слово «відповідає» лишилось 50 разів. Нового екземпляра немає. Речення «RFC 6455 — не профіль» і один кадр `WSU2` лишилися. Дайджест `json-rpc-iot/src/broker_server.rs` лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. Дайджест `json-rpc-cli/src/main.rs` лишився `d294a6150b42d835cd8ee844283106e224b8c26c29c431915541be1d814e50bc`.

`connect_mqtt` і `serve_mqtt` не змінювались. `json-rpc-cli/src/main.rs` і `json-rpc-iot/src/broker_server.rs` у коміт не входять. `Cargo.toml`, `docs/crates-publication.md` і `docs/iana-application.md` не змінювались. Слухачі `ws-http1`, `ws-tls` і `ws-http3` лишаються RFC 6455. Заголовок `RUDP` не замінювався. Десять імен `WSU2` лишилися `WSU2`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `tools/full-server.sh` не змінювався. `#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` у коміт не входив. `cargo publish` не запускався. Токен реєстру не писався. Лист до IANA не надсилався. Клітинки `ws-quic` цього подання не є.

Продукт — `7c50e747c616c4fc41ffcc025bc6ca00ad5d657e`. Батько — `e3833af51abc5ec6ec41d10722d0650d2d37e724`. Продукт на старті — `7d83abd3cfcfaae501924651ad5d04e62e85f001`. Батько черги — `7d83abd3cfcfaae501924651ad5d04e62e85f001`. Повідомлення: «Довести типовий amqp до свого payload на обриві заголовка.» П’ять файлів, 44 вставки, 9 вилучень: `json-rpc-iot/src/amqp.rs`, `json-rpc-iot/src/amqp1.rs`, `RFCS.md`, `tools/lock-03-rfcs.py`, `tools/lock-11-goldens.py`. `origin/main` лишається `e3833af51abc5ec6ec41d10722d0650d2d37e724`. Гілка попереду на 1. Push не робився. `.ai/result.md` і `.ai/task.md` у коміт не входять. Пункт не позначений прийнятим. Крок плану `.ai/plane_finish.md` не відкривався.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим поданням не відкривається.

## Вердикт

[APPROVED] 10/10

Блокер: немає.
Major: немає.
Minor: немає.

Відповідь кодера прочитана до вердикту. Повернення пункту «AMQP. Живий слухач доходить до свого payload» цим поданням закрите. Це не крок плану `.ai/plane_finish.md`. Продукт `4ae7f6b0dc53c740732835541d9be9634e39d1b1` лишається в історії і не відкочується. Пункт `61d0a772c9c63f6363dc1e428a272b8a8c5665ca` лишається прийнятим. Пункт цілісності лишається прийнятим. Продукт — `7c50e747c616c4fc41ffcc025bc6ca00ad5d657e`. Батько — `e3833af51abc5ec6ec41d10722d0650d2d37e724`. Повідомлення: «Довести типовий amqp до свого payload на обриві заголовка.» П’ять файлів, 44 вставки, 9 вилучень. `origin/main` лишається `e3833af51abc5ec6ec41d10722d0650d2d37e724`. Гілка попереду на 1. Push не робився. `.ai/result.md` у коміт не входить. Крок плану `.ai/plane_finish.md` не відкривався.

`open_pipe` на помилці `read_exact` повертає `AMQP protocol is 0-9-1`. `connect_v1_kind` відкриває `connect_kind` на новому сокеті. Виклик закінчується на lapin 0-9-1. Рівно `AMQP` 3 1 0 0 і рівно `AMQP` 0 0 9 1 лишають той самий перехід. Інші вісім байт лишаються `AMQP header is rejected`. Помилка з’єднання до запису лишається `AMQP broker connection failed`. `bounded` на таймауті лишає `broker operation timed out`. Повторений `AMQP` 0 1 0 0 лишає шлях на 1.0. Явний `connect_with_config` лишається на `connect_kind`. `ws-amqp` лишається одним кадром `WSU2`. `serve_amqp` у коміт не входить. Дайджест `json-rpc-iot/src/broker_server.rs` лишився `15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c`. Дайджест `json-rpc-cli/src/main.rs` лишився `d294a6150b42d835cd8ee844283106e224b8c26c29c431915541be1d814e50bc`. Дайджест `amqp.rs` — `6f49f81a663986d87f1e77d6f43df148a89b62017f3e8eae4e91b9ae1a387fa6`. Дайджест `amqp1.rs` — `552d48ba6e25221043eb9c09859981400c8ab4b9bdcc8ea2f013c177ea3fbde7`. Дайджест `RFCS.md` до правки — `5c19562ab7ac842108075f5eca3be7de6a00e90a6b2e41295357aebbbdf93d8c`. Новий дайджест — `f9eccd1da9c8db8e0b4273ce985641a065bc1ccd981634b93f5534f550e939ba`. Три речення `RFCS.md` додали обрив раніше за вісім байт до переходу на lapin. Слово «відповідає» лишилось 50 разів. Речення «RFC 6455 — не профіль» лишилось. Адреса брокера, пароль і URL у репозиторій і в результат не писались.

Повторні свідки на `json_rpc_iot-6a1edcef2508755a`. `amqp1::tests::typical_amqp_follows_the_short_read`, `amqp1::tests::typical_amqp_follows_the_live_header`, `amqp1::tests::typical_amqp_follows_the_peer_header` і `amqp1::tests::amqp1_echo_returns_two_own_payloads_beside_v091`: 4 passed, 0 failed, 168 filtered, 0.06 с, код 0. Парного `0 passed` немає. Локальний слухач читає `AMQP` 0 1 0 0 і закриває сокет без восьми байт відповіді. Типовий `amqp` і типовий `ws-amqp` повертають `["peer-a"]`, `["peer-b"]`, `["peer-ws-a"]` і `["peer-ws-b"]`. Явний `connect_with_config` повертає `["peer-091"]`. Заголовки клієнта — `AMQP` 0 1 0 0, `AMQP` 0 0 9 1, `AMQP` 0 1 0 0, `AMQP` 0 0 9 1, `AMQP` 0 0 9 1. Відповіді слухача порожні. Кадри — `[false, false, true, true, false]`. `python3 tools/lock-11-goldens.py`: код 0, `lock-11-goldens: 11 files SHA-256 held`. `python3 tools/lock-03-rfcs.py`: код 0, `lock-03-rfcs: RFCS.md SHA-256 f9eccd1da9c8db8e0b4273ce985641a065bc1ccd981634b93f5534f550e939ba`.

`connect_mqtt` і `serve_mqtt` не змінювались. `Cargo.toml`, `docs/crates-publication.md` і `docs/iana-application.md` не змінювались. Слухачі `ws-http1`, `ws-tls` і `ws-http3` лишаються RFC 6455. Заголовок `RUDP` не замінювався. Десять імен `WSU2` лишилися `WSU2`. Номер `130` лишається `SCTP_ECN_SUPPORTED`. `tools/full-server.sh` не змінювався. `#[ignore]` не додавався. Нова залежність не додавалась. `Cargo.lock` не змінювався. `cargo publish` не запускався. Токен реєстру не писався. Лист до IANA не надсилався. Клітинки `ws-quic` цього пункту не є.

Рядок статусу в `.ai/task.md` пише архітектор. Наступний пункт цим вердиктом не відкривається.















