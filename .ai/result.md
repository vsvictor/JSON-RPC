# Фаза F. Свідки брокера і libsrt

**Вердикт: [APPROVED]. Якість: 10/10.**

Свідки фіксують наявний кадр MQTT, AMQP і `reconnect`. Типові фічі `mqtt`, `amqp` і `srt` лишаються вимкненими. На цій машині відсутній URL є помилкою свідка, а Linux-тест `srt-live-transmit` у бінарник macOS не входить. Живий Mosquitto, RabbitMQ і `srt-live-transmit` тут не запускались і успіхом не позначені.

## Критичні баги та безпека (Blocker)

Немає.

## Архітектура та продуктивність (Major)

Немає.

## Стиль та читабельність (Minor)

Немає.

## Патч

Не потрібен.

## Що тримає контракт

Черга `ad4d594`. Продукт не закомічений: `json-rpc-iot/tests/brokers.rs`, `json-rpc-iot/tests/brokers/compose.yaml`, `json-rpc-iot/tests/brokers/mosquitto.conf`, `json-rpc-datagram/tests/live_transmit.rs` і dev-залежності у двох `Cargo.toml`. Виробничий MQTT, AMQP і SRT не переписані. `srt_loopback` на місці. `tools/phase-13-*.txt` і каталог `.github` не з’явились. Нового ребра графа немає.

Compose публікує Mosquitto на `127.0.0.1:18831` і RabbitMQ на `127.0.0.1:56721`. Облікові записи фікстури: `json-rpc-mqtt` / `json-rpc-mqtt-fixture` і `json-rpc-amqp` / `json-rpc-amqp-fixture`. У Mosquitto `allow_anonymous false`, файл паролів створюється на старті контейнера. Свідок `compose up` не кличе.

URL береться лише з `JSON_RPC_TEST_MQTT_URL` і `JSON_RPC_TEST_AMQP_URL`. Порожнє значення і пробіли дають panic з ім’ям змінної. Адреси за замовчуванням немає. `#[ignore]` немає. Файл зібраний за `feature = "mqtt"` або `feature = "amqp"`. Усі тести тримають один `tokio::sync::Mutex`. Тема має вигляд `json-rpc/requests/{label}-{pid}-{stamp}`, черга — `json-rpc.requests.{label}.{pid}.{stamp}`.

Кадр MQTT читається як наявний об’єкт `encode_mqtt`: `payload` є масивом байтів, поруч `reply_to`, `correlation_id`, `control: false` і `metadata` з `session.id`, `session.push_to` та `kind: rpc`. Корінь відповіді — `json-rpc/replies/`. Для `ws-mqtt` корисне навантаження починається з `WSU2`. Тіло AMQP лишається документом, кореляція стоїть у властивостях (`correlation_id`, `reply_to`, тип `json-rpc`), заголовок `json-rpc-session` несе той самий metadata. Конверта MQTT на AMQP свідок не приймає. `Debug` конфігурації як і раніше пише `<redacted>`.

Невірний пароль вимагає спочатку успішного входу фікстури. Відмова клієнта залишає `session_opened` і лічильник обробника нульовими. `reconnect` у продукті як і раніше кличе `fail_all` до нового з’єднання і старий документ не публікує. Свідок після завислого виклику перезапускає лише свій сервіс compose, вимагає закриття старого очікування і лишає лічильник рівним одному, а наступний запит рахує другим викликом. Немає `docker` або відмова `compose restart` є panic.

Свідок SRT зібраний лише `target_os = "linux"` разом із фічею `srt`. Бінарник береться з `SRT_LIVE_TRANSMIT`, якщо цей шлях є файлом, інакше з `srt-live-transmit` у `PATH`. Немає файлу — panic `srt-live-transmit is missing`. Паролі `json-rpc-live` і `json-rpc-other` лежать у межах 10–79 байтів без NUL. Слухач має побачити `json-rpc-srt-ok`. Чужий пароль має лишитись не прийнятим.

## Приймання

- `cargo test --offline -p json-rpc-iot --features mqtt --test brokers` без `JSON_RPC_TEST_MQTT_URL`: код 101. 0 пройшло, 4 упало, 0 проігноровано. Panic: `JSON_RPC_TEST_MQTT_URL is not set`.
- Те саме для `--features amqp`: код 101. 0 пройшло, 4 упало. Panic: `JSON_RPC_TEST_AMQP_URL is not set`.
- `cargo test --offline -p json-rpc-datagram --features srt --test live_transmit -- --list` на macOS: код 0, `0 tests, 0 benchmarks`. Імені `srt_live_transmit_delivers_with_the_listener_passphrase` у виводі немає.
- Без фіч `mqtt`, `amqp`, `srt`: `json-rpc-datagram` 21 пройшов, `live_transmit` 0 тестів; `json-rpc-iot` 45 пройшло, `brokers` 0 тестів. Код виходу 0. Серед 45 є `debug_redacts_the_url_and_the_password` і `connect_reports_the_missing_feature` для обох брокерів.
- `tools/check-architecture.py`: 20 крейтів, код 0.

Живий прогін із Mosquitto, RabbitMQ і `srt-live-transmit` лишається машині, де вони встановлені. Linux без бінарника цим прогоном не фарбувався.
