# Коментар до FAIL. 541f04855c63ab2abb36ec8502385af0337cb485

Джерело — коло в `.ai/test_all_clients.md`. Інших `FAIL` у тому колі немає. Сирий консольний вивід `devicectl` раннер не зберігав: у журналі лишились код процесу і рядок, який `body_of` вибрав останнім. Перший виклик лишається. Повторного `echo` для цих клітинок не було.

Спільний текст збійного боку: `The connection was invalidated. (com.apple.Mercury.error error 1001 (0x3E9))`. Код цього боку — 1. Другий бік тієї самої клітинки повернув свій payload і код 0.

## ws-amqp, iPad, Ubuntu, брокер AMQP

Очікуване: код 0 і тіло `["qa-a"]`, потім код 0 і тіло `["qa-b"]`.

Фактичне: `a=0:["qa-a"] b=1:The connection was invalidated. (com.apple.Mercury.error error 1001 (0x3E9))`.

Перший виклик дійшов до свого payload. Другий виклик не надрукував ні `["qa-b"]`, ні тексту AMQP. iPhone на цьому ж транспорті проти Ubuntu — `PASS`. Той самий iPad проти Windows — `PASS`. `amqp` без websocket на цьому iPad проти Ubuntu — `PASS`. Дев’ять не-iOS клієнтів на `ws-amqp` проти Ubuntu — `PASS`.

Коментар. Збійний бік — це обрив каналу `xcrun devicectl device process launch --console` між Mac і iPad на другому запуску. Слухач AMQP і сам транспорт у цьому колі відповідь давали: сусідній виклик і сусідні клієнти отримали свій payload. Текст не є відмовою кадру AMQP.

## udp, iPad, Ubuntu

Очікуване: код 0 і тіло `["qa-a"]`, потім код 0 і тіло `["qa-b"]`.

Фактичне: `a=0:["qa-a"] b=1:The connection was invalidated. (com.apple.Mercury.error error 1001 (0x3E9))`.

Перший виклик дійшов до свого payload. Другий — той самий текст Mercury, код 1. iPad `rtp` проти того самого Ubuntu — `PASS`. iPad `udp` проти Windows — `PASS`. Усі не-iOS клієнти на `udp` проти Ubuntu — `PASS`.

Коментар. Той самий обрив консолі `devicectl` на другому запуску. Датаграма Ubuntu в цьому колі жива: перший виклик цієї клітинки вже повернув `["qa-a"]`, а `rtp` поруч на тому самому iPad теж `PASS`.

## udp, iPhone, Ubuntu

Очікуване: код 0 і тіло `["qa-a"]`, потім код 0 і тіло `["qa-b"]`.

Фактичне: `a=1:The connection was invalidated. (com.apple.Mercury.error error 1001 (0x3E9)) b=0:["qa-b"]`.

Тут навпаки: перший запуск обірвався, другий повернув свій payload. iPhone `udp` проти Windows — `PASS`. iPhone `ws-udp` проти Ubuntu — `PASS`.

Коментар. Той самий текст і той самий код 1, але вже на першому із двох запусків. Наступний запуск тієї самої клітинки пройшов. Отже, це не стійка відмова `udp` на iPhone і не відмова слухача Ubuntu. Який із двох запусків падає, від клітинки до клітинки міняється.

## rtp, iPhone, Ubuntu

Очікуване: код 0 і тіло `["qa-a"]`, потім код 0 і тіло `["qa-b"]`.

Фактичне: `a=1:The connection was invalidated. (com.apple.Mercury.error error 1001 (0x3E9)) b=0:["qa-b"]`.

Перший запуск обірвався текстом Mercury. Другий повернув `["qa-b"]`. iPad `rtp` проти Ubuntu — `PASS`. iPhone `rtp` проти Windows — `PASS`. iPhone `ws-rtp` проти Ubuntu — `PASS`. Усі не-iOS клієнти на `rtp` проти Ubuntu — `PASS`.

Коментар. Знову перший запуск без чистого виходу, другий запуск зі своїм payload. Слухач `rtp` на Ubuntu в цьому колі відповіді давав.

## Чому текст саме такий

Цього речення немає ні в Rust-коді, ні в `tools/ios-local-network.m`. Обробник Local Network у застосунку друкує `nw state <стан> code <код>`. Рядок `The connection was invalidated. (com.apple.Mercury.error error 1001 (0x3E9))` друкує `devicectl`, коли XPC-канал CoreDevice до пристрою інвалідується. Домен `com.apple.Mercury.error` і код 1001 — це формулювання Apple для обірваного developer-з’єднання Mac із пристроєм, не код JSON-RPC і не текст транспорту.

Запуск iOS у цьому колі був `xcrun devicectl device process launch --console --terminate-existing`. iPad і iPhone йшли паралельно, кожен зі своїм пристроєм і з одним запуском за раз. Поруч у той самий час працювали решта дев’ять клієнтів. Обгортка на один запуск — 45 с. Якби спрацювала вона, код був би 124 і текст `client timeout`. Тут код 1 і речення Mercury, тобто канал `devicectl` обірвався раніше за дедлайн обгортки.

`body_of` залишає останній рядок, у якому є підрядок `invalid`. Слово `invalidated` під цей фільтр підпадає. Якби в тому ж виводі був і payload, у журнал усе одно потрапило б речення Mercury. Окремо код: `ipad_code` ставить 0, якщо у виводі є рядок `exit 0`. На збійному боці код 1, тож рядок `exit 0` там не з’явився. Запуск не дійшов до чистого виходу застосунку. Це стикується з обривом консолі `devicectl` до того, як застосунок надрукував `exit 0`. Журнал при цьому не показує текст відмови сервера.

Тригер Local Network перед `json_rpc_cli_main` відкриває окремий TCP `nw_connection` на ту саму адресу, зокрема й на порти `udp` і `rtp`. Свій стан він пише як `nw state`, не як речення Mercury. Цей тригер не є джерелом збереженого тексту.

Підсумок. Чотири `FAIL` — один флак каналу запуску iOS через `devicectl`, по одному боку виклику. Це не відмова payload, не відмова AMQP, не відсутність слухача Ubuntu і не відмінність Windows. Матриця Windows для цих імен на обох iOS-клієнтах вже `PASS`, і сусідній виклик кожної з чотирьох клітинок вже повернув свій payload.
