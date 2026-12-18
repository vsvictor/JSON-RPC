# Пари без реалізації або без підтримки

Дата: 2026-12-13. Джерело — жива матриця в `.ai/rusk_result.md` того самого дня і межі сокета в дереві. Цей файл не відкриває `.ai/task.md` і продукт не змінює.

Тут лише імена, які на цій парі не мають сокета. Клієнт друкує `SCTP is not available`, `UDP-Lite is not available` або `DCCP is not available` ще до обміну, або слухач на сервері не з’являється, бо ядро відхилило той самий сокет. Користувацький стек SCTP, UDP-Lite і DCCP цей рядок не додає: межа ядра вже прийнята.

`coap`, зависання `srt` і `ws-srt` на `armeabi-v7a` і UDP-Lite там, де сокет на обох кінцях відкрився, у цю таблицю не входять. Вони в `.ai/bugfixing.md`.

## Слухачі цього кола

Ubuntu Server підняв `sctp`, `ws-sctp`, `udplite`, `ws-udplite`. Рядків `dccp` і `ws-dccp` не було.

Windows Server підняв спільний набір і не підняв `sctp`, `ws-sctp`, `udplite`, `ws-udplite`, `dccp`, `ws-dccp`. Процес лишився живим. Текст відмови SCTP — `SCTP is not available`. Текст UDP-Lite — `UDP-Lite is not available`.

`dccp` і `ws-dccp` не відкрились на жодному кінці цього кола, включно з обома Linux. Android на DCCP дає відмову ядра. macOS, iOS і Windows до сокета не доходять: гілка поза Linux і Android повертає `DCCP is not available` без `socket`.

## Таблиця пар

«Клієнт до сокета» означає рядок відмови цього клієнта, навіть коли Ubuntu слухач уже мав. «Сервер без слухача» означає, що клієнт сокет відкрив або відмовив своїм рядком, а на Windows рядка слухача не було.

| Пара | Імена без підтримки | Де обривається |
|---|---|---|
| macOS → Ubuntu | `sctp`, `ws-sctp`, `udplite`, `ws-udplite`, `dccp`, `ws-dccp` | клієнт до сокета |
| macOS → Windows | `sctp`, `ws-sctp`, `udplite`, `ws-udplite`, `dccp`, `ws-dccp` | клієнт до сокета; слухачів цих імен на Windows немає |
| iPad → Ubuntu | `sctp`, `ws-sctp`, `udplite`, `ws-udplite`, `dccp`, `ws-dccp` | клієнт до сокета |
| iPad → Windows | `sctp`, `ws-sctp`, `udplite`, `ws-udplite`, `dccp`, `ws-dccp` | клієнт до сокета; слухачів цих імен на Windows немає |
| Ubuntu Desktop → Ubuntu | `dccp`, `ws-dccp` | обидва кінці: `DCCP is not available`, слухача немає |
| Ubuntu Desktop → Windows | `sctp`, `ws-sctp`, `udplite`, `ws-udplite`, `dccp`, `ws-dccp` | SCTP: клієнт сокет має, слухача немає, `SCTP connect timed out after 5000ms`. UDP-Lite: слухача немає. DCCP: обидва кінці без сокета |
| Tab A11 → Ubuntu | `sctp`, `ws-sctp`, `dccp`, `ws-dccp` | клієнт до сокета, хоча SCTP на Ubuntu слухав |
| Tab A11 → Windows | `sctp`, `ws-sctp`, `udplite`, `ws-udplite`, `dccp`, `ws-dccp` | SCTP і DCCP: клієнт до сокета. UDP-Lite: слухача на Windows немає |
| Huawei DRA-LX9 → Ubuntu | `sctp`, `ws-sctp`, `dccp`, `ws-dccp` | клієнт до сокета, хоча SCTP на Ubuntu слухав |
| Huawei DRA-LX9 → Windows | `sctp`, `ws-sctp`, `udplite`, `ws-udplite`, `dccp`, `ws-dccp` | SCTP і DCCP: клієнт до сокета. UDP-Lite: слухача на Windows немає |
| Ноутбук Windows → Ubuntu | `sctp`, `ws-sctp`, `udplite`, `ws-udplite`, `dccp`, `ws-dccp` | клієнт до сокета, хоча SCTP і UDP-Lite на Ubuntu слухали |
| Ноутбук Windows → Windows | `sctp`, `ws-sctp`, `udplite`, `ws-udplite`, `dccp`, `ws-dccp` | клієнт до сокета; слухачів цих імен на Windows немає |
| Клієнт на самому Windows Server → Ubuntu | `sctp`, `ws-sctp`, `udplite`, `ws-udplite`, `dccp`, `ws-dccp` | клієнт до сокета |
| Клієнт на самому Windows Server → свій `127.0.0.1` | `sctp`, `ws-sctp`, `udplite`, `ws-udplite`, `dccp`, `ws-dccp` | клієнт до сокета; слухачів цих імен немає |

`sctp` і `ws-sctp` на парі Ubuntu Desktop → Ubuntu у таблиці відсутні: обидва payload пройшли. Це єдина пара цього кола, де SCTP має підтримку на обох кінцях і прогін її пройшов.

## Поза таблицею

MQTT, AMQP, `ws-mqtt` і `ws-amqp` реалізацію мають. У цьому колі брокер не ставився, тож `broker operation timed out` не є відсутністю протоколу і не є дефектом пари. У `.ai/bugfixing.md` їх немає.

Transport ping цей CLI не запускає. Це не пара транспортів.

Спільний набір, який пройшов на обох серверах у клієнтів, що дійшли до матриці, сюди не входить: tcp, udp, tls, quic, http1, http3, ws-tcp, ws-http1, ws-tls, ws-quic, ws-http3, rtp, rudp, ws-udp, ws-rtp, ws-rudp, ws-coap. `srt` і `ws-srt` теж пройшли на всіх парах, крім зависань Huawei, а ті зависання лежать у плані.
