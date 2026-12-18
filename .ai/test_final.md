# Повний прогін пар клієнт-сервер і клієнт-брокер

Дата: 2026-12-13. Усі шість клієнтів були в мережі. Видалені `dccp`, `ws-dccp`, `udplite`, `ws-udplite` у прогін не входили. Методу `ping` сервер не реєструє, transport ping не виконувався.

Оракул: два окремі процеси клієнта викликають `echo` з різними payload. PASS означає код 0 на обох і другий payload саме від другого виклику.

Клієнти: macOS, Ubuntu Desktop `192.168.0.173`, Tab A11, Huawei DRA-LX9, iPad mini `00008130-001A696134FA001C`, ноутбук `r32` на `192.168.0.150`. Телефон SM-F761B не брав участі. `149.5.209.27` був тільки сервером.

Брокери на `95.216.88.141`: MQTT `1883` читав Ubuntu, MQTT `1884` і AMQP `5672` читав Windows. `ws-mqtt` і `ws-amqp` йдуть на ті самі порти. Після сокетної матриці чергу AMQP тимчасово передано Ubuntu, знято `amqp` і `ws-amqp` усіх клієнтів проти Ubuntu, потім чергу повернуто на Windows. Контрольний `echo` після повернення отримав власний payload.

## Матриця проти Ubuntu

| Транспорт | macOS | Desktop | Tab A11 | Huawei | iPad | r32 |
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
| coap | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## Матриця проти Windows

| Транспорт | macOS | Desktop | Tab A11 | Huawei | iPad | r32 |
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
| coap | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-coap | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | PASS | PASS | PASS | PASS | PASS | PASS |

## FAIL

`sctp` і `ws-sctp`:

- Desktop проти Ubuntu: PASS.
- Desktop проти Windows: `SCTP connect timed out after 5000ms`. Слухача SCTP на Windows не було.
- macOS, Tab A11, Huawei, iPad і `r32` проти обох серверів: `SCTP is not available` до сокета.

`coap` на обох серверах:

- `r32` ішов першим. Другий виклик повернув перший payload `["lap-1"]`.
- macOS, Desktop, Tab A11 і Huawei після нього отримували `["lap-1"]` на обидва виклики, а не свій payload.
- iPad: `request rpc.negotiate timed out after 8000 ms`.
- `ws-coap` на всіх шести клієнтах і обох серверах PASS.

Інших FAIL немає. Усі чотири брокерні імена PASS на всіх шести клієнтах проти того сервера, який у цей момент читав брокер.

## Прогін coap і ws-coap, 2026-12-14

Окремий прогін лише `coap`, `ws-coap` і чотирьох брокерних імен. Усі шість клієнтів були в мережі. Телефон SM-F761B не брав участі. `149.5.209.27` був тільки сервером. Transport ping не виконувався. Клієнти мали лише CA.

Оракул: два окремі процеси, `echo`, різні payload. PASS означає код 0 на обох і текст кожної відповіді дорівнює payload саме цього виклику.

Порядок на `coap`: macOS, Desktop, Tab A11, Huawei, `r32`, iPad. Слухачі цього прогону: Ubuntu pid 112248, `coap` `95.216.88.141:60330`, `ws-coap` `95.216.88.141:42511`; Windows pid 1672, `coap` `149.5.209.27:56572`, `ws-coap` `149.5.209.27:51851`. MQTT `1883` читав Ubuntu, MQTT `1884` і AMQP `5672` читав Windows. Окремі процеси Mosquitto. Після сокетних пар чергу AMQP передано Ubuntu (pid 121376), знято `amqp` і `ws-amqp` усіх клієнтів, потім чергу повернуто на Windows. Контрольний `echo` `["restore-1"]` повернув свій payload, код 0.

### Клієнт-сервер

| Транспорт | Сервер | macOS | Desktop | Tab A11 | Huawei | iPad | r32 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| coap | Ubuntu | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-coap | Ubuntu | PASS | PASS | PASS | PASS | PASS | PASS |
| coap | Windows | FAIL | FAIL | FAIL | FAIL | FAIL | FAIL |
| ws-coap | Windows | PASS | PASS | PASS | PASS | PASS | PASS |

### Клієнт-брокер

| Транспорт | Хто читав брокер | macOS | Desktop | Tab A11 | Huawei | iPad | r32 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| mqtt | Ubuntu `1883` | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | Ubuntu `1883` | PASS | PASS | PASS | PASS | PASS | PASS |
| mqtt | Windows `1884` | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-mqtt | Windows `1884` | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | Windows `5672` | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | Windows `5672` | PASS | PASS | PASS | PASS | PASS | PASS |
| amqp | Ubuntu `5672` | PASS | PASS | PASS | PASS | PASS | PASS |
| ws-amqp | Ubuntu `5672` | PASS | PASS | PASS | PASS | PASS | PASS |

### FAIL `coap`

- macOS ішов першим. Обидва сервери: код 0, перший виклик `["mac-1"]`, другий теж `["mac-1"]`.
- Desktop, Tab A11, Huawei і `r32` після нього, на обох серверах: код 0 і обидва виклики повернули `["mac-1"]`. Їхні `ws-coap` і брокерні виклики в тому самому прогоні повернули власний payload.
- iPad на обох серверах: `request rpc.negotiate timed out after 8000 ms` на кожному з двох викликів.

`ws-coap` і всі чотири брокерні імена PASS на всіх шести клієнтах. Після прогону AMQP знову читає Windows, Ubuntu лишився лише на MQTT `1883`.

## Прогін coap і ws-coap, 2026-12-14 08:16

Новий прогін. У мережі були macOS, Ubuntu Desktop, Tab A11, Huawei і iPad. `r32` на `192.168.0.150` — BLOCKED: TCP/22 закритий, один скан `192.168.0.0/24` знайшов SSH лише на `.98` і `.173`, ping до `.150` не має маршруту. Телефон SM-F761B не брав участі. Хост `149.5.209.27` був тільки сервером. Transport ping не виконувався. Клієнти мали лише CA.

Оракул: два окремі процеси, `echo`, різні payload. PASS означає код 0 на обох і текст кожної відповіді дорівнює payload саме цього виклику.

На кожному хості були два слухачі. Повний сервер `JSON-RPC-pair` і окремий процес `server coap ws-coap` з дерева `JSON-RPC-matrix`. Брокерних URL у matrix-процесів немає, тому брокерні імена зняті лише з повних серверів. Порядок на `coap`: macOS, Desktop, Tab A11, Huawei, iPad.

Повний Ubuntu pid 121427: `coap` `95.216.88.141:47747`, `ws-coap` `95.216.88.141:39665`, MQTT `1883`. Повний Windows pid 4152: `coap` `149.5.209.27:63717`, `ws-coap` `149.5.209.27:52086`, MQTT `1884`, AMQP `5672`. Matrix Ubuntu pid 124549: `coap` `56659`, `ws-coap` `56291`. Matrix Windows pid 2820: `coap` `53661`, `ws-coap` `53662`. Ці чотири процеси не перезапускались під час сокетного прогону.

Після сокетних пар AMQP знято з повного Windows, не зупиняючи matrix pid 2820. Повний Ubuntu pid 125649 читав `5672`. П'ять доступних клієнтів пройшли `amqp` і `ws-amqp`. Чергу повернуто на Windows. Контрольний `echo` `["restore-1"]` повернув свій payload, код 0. Matrix-процеси лишились живими.

### Повний сервер, клієнт-сервер

| Транспорт | Сервер | macOS | Desktop | Tab A11 | Huawei | iPad | r32 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| coap | Ubuntu | FAIL | FAIL | FAIL | FAIL | FAIL | BLOCKED |
| ws-coap | Ubuntu | FAIL | PASS | FAIL | FAIL | FAIL | BLOCKED |
| coap | Windows | FAIL | FAIL | FAIL | FAIL | FAIL | BLOCKED |
| ws-coap | Windows | FAIL | PASS | FAIL | FAIL | FAIL | BLOCKED |

### Matrix `server coap ws-coap`

| Транспорт | Сервер | macOS | Desktop | Tab A11 | Huawei | iPad | r32 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| coap | Ubuntu | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-coap | Ubuntu | PASS | FAIL | PASS | PASS | PASS | BLOCKED |
| coap | Windows | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-coap | Windows | PASS | FAIL | PASS | PASS | PASS | BLOCKED |

### Клієнт-брокер

| Транспорт | Хто читав брокер | macOS | Desktop | Tab A11 | Huawei | iPad | r32 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| mqtt | Ubuntu `1883` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-mqtt | Ubuntu `1883` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| mqtt | Windows `1884` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-mqtt | Windows `1884` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| amqp | Windows `5672` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-amqp | Windows `5672` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| amqp | Ubuntu `5672` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-amqp | Ubuntu `5672` | PASS | PASS | PASS | PASS | PASS | BLOCKED |

### FAIL

`coap` на повному сервері, обидва хости:

- macOS ішов першим. Код 0, другий виклик повернув `["mac-1"]`.
- Desktop, Tab A11 і Huawei: код 0, обидва виклики повернули `["mac-1"]`.
- iPad: обидва виклики повернули `["mac-1"]`.

`ws-coap` на повному сервері, обидва хости:

- Desktop: PASS, власні `["desk-1"]` і `["desk-2"]`.
- macOS, Tab A11 і Huawei: `request rpc.negotiate timed out after 5000 ms` на кожному виклику.
- iPad: `request rpc.negotiate timed out after 8000 ms` на кожному виклику.

`ws-coap` на matrix:

- Desktop проти Ubuntu: `Connection refused (os error 111)` на обох викликах. Процес pid 124549 і порт `56291` після цього лишились тими самими.
- Desktop проти Windows: TIMEOUT 20 с на обох викликах. Процес pid 2820 і порт `53662` лишились тими самими.
- macOS, Tab A11, Huawei і iPad: PASS на обох matrix-слухачах.

`coap` на обох matrix-слухачах PASS у всіх п'яти доступних клієнтів: кожен отримав свій `-1`, потім свій `-2`.

Брокерні імена PASS на всіх п'яти доступних клієнтах проти того повного сервера, який у цей момент читав брокер. Після прогону AMQP знову читає повний Windows, повний Ubuntu лишився лише на MQTT `1883`.

## Прогін coap і ws-coap, 2026-12-14 09:02

Новий прогін. `r32` на `192.168.0.150` — BLOCKED: TCP/22 закритий, клієнт заданий як недоступний. Huawei DRA-LX9 — BLOCKED: до першого виклику adb віддав `device not found`, USB-пристрій більше не з'явився. Телефон SM-F761B не брав участі. Хост `149.5.209.27` був тільки сервером. Transport ping не виконувався. Клієнти мали лише CA.

Оракул: два окремі процеси, `echo`, різні payload. PASS означає код 0 на обох і текст кожної відповіді дорівнює payload саме цього виклику.

Порядок на `coap`: macOS, Desktop, Tab A11, iPad. Два слухачі на хост. Повний Ubuntu pid 129733, лог `server-pair.log`: `coap` `95.216.88.141:35175`, `ws-coap` `95.216.88.141:52178`, MQTT `1883`, без AMQP. Повний Windows pid 3968: `coap` `149.5.209.27:50218`, `ws-coap` `149.5.209.27:50219`, MQTT `1884`, AMQP `5672`. Matrix Ubuntu pid 124549: `coap` `56659`, `ws-coap` `56291`. Matrix Windows pid 2820: `coap` `53661`, `ws-coap` `53662`. Ці процеси не перезапускались під час сокетного прогону. Matrix не має брокерного URL.

Після сокетних пар AMQP знято з повного Windows, matrix pid 2820 лишився. Повний Ubuntu pid 130298 читав `5672`. macOS, Desktop, Tab A11 і iPad пройшли `amqp` і `ws-amqp`. Чергу повернуто. Контрольний `echo` `["restore-1"]` повернув свій payload, код 0.

### Повний сервер, клієнт-сервер

| Транспорт | Сервер | macOS | Desktop | Tab A11 | Huawei | iPad | r32 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| coap | Ubuntu | PASS | PASS | PASS | BLOCKED | PASS | BLOCKED |
| ws-coap | Ubuntu | PASS | FAIL | PASS | BLOCKED | PASS | BLOCKED |
| coap | Windows | PASS | PASS | PASS | BLOCKED | PASS | BLOCKED |
| ws-coap | Windows | PASS | FAIL | PASS | BLOCKED | PASS | BLOCKED |

### Matrix `server coap ws-coap`

| Транспорт | Сервер | macOS | Desktop | Tab A11 | Huawei | iPad | r32 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| coap | Ubuntu | PASS | PASS | PASS | BLOCKED | PASS | BLOCKED |
| ws-coap | Ubuntu | PASS | FAIL | PASS | BLOCKED | PASS | BLOCKED |
| coap | Windows | PASS | PASS | PASS | BLOCKED | PASS | BLOCKED |
| ws-coap | Windows | PASS | FAIL | PASS | BLOCKED | PASS | BLOCKED |

### Клієнт-брокер

| Транспорт | Хто читав брокер | macOS | Desktop | Tab A11 | Huawei | iPad | r32 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| mqtt | Ubuntu `1883` | PASS | PASS | PASS | BLOCKED | PASS | BLOCKED |
| ws-mqtt | Ubuntu `1883` | PASS | PASS | PASS | BLOCKED | PASS | BLOCKED |
| mqtt | Windows `1884` | PASS | PASS | PASS | BLOCKED | PASS | BLOCKED |
| ws-mqtt | Windows `1884` | PASS | PASS | PASS | BLOCKED | PASS | BLOCKED |
| amqp | Windows `5672` | PASS | PASS | PASS | BLOCKED | PASS | BLOCKED |
| ws-amqp | Windows `5672` | PASS | PASS | PASS | BLOCKED | PASS | BLOCKED |
| amqp | Ubuntu `5672` | PASS | PASS | PASS | BLOCKED | PASS | BLOCKED |
| ws-amqp | Ubuntu `5672` | PASS | PASS | PASS | BLOCKED | PASS | BLOCKED |

### FAIL

`coap` на всіх чотирьох слухачах PASS у macOS, Desktop, Tab A11 і iPad: кожен отримав свій `-1`, потім свій `-2`. Залипання чужого payload у цьому прогоні не було.

`ws-coap` FAIL лише в Desktop, на всіх чотирьох слухачах:

- Повний Ubuntu `52178` і matrix Ubuntu `56291`: `Connection refused (os error 111)` на обох викликах.
- Повний Windows `50219` і matrix Windows `53662`: TIMEOUT 20 с на обох викликах.
- Ті самі порти одразу після цього дали PASS для Tab A11 і пізніше для iPad. Pid слухачів не змінився.

Брокерні імена PASS на macOS, Desktop, Tab A11 і iPad проти того повного сервера, який у цей момент читав брокер. Після прогону AMQP знову читає повний Windows pid 4352, повний Ubuntu pid 130349 лишився лише на MQTT `1883`. Matrix pid 124549 і 2820 живі.

## Прогін coap і ws-coap, 2026-12-14 09:50

Новий прогін. `r32` на `192.168.0.150` — BLOCKED: TCP/22 закритий, клієнт заданий як недоступний. Huawei DRA-LX9 знову в adb. Телефон SM-F761B не брав участі. Хост `149.5.209.27` був тільки сервером. Transport ping не виконувався. Клієнти мали лише CA.

Оракул: два окремі процеси, `echo`, різні payload. PASS означає код 0 на обох і текст кожної відповіді дорівнює payload саме цього виклику.

Порядок: macOS, Desktop, Tab A11, Huawei, iPad. Кожен отримав свій `-1`, потім свій `-2`. Чужого payload не було.

Повний Ubuntu pid 130349: `coap` `95.216.88.141:53093`, `ws-coap` `95.216.88.141:60134`, MQTT `1883`, без AMQP. Повний Windows pid 4352: `coap` `149.5.209.27:50246`, `ws-coap` `149.5.209.27:50247`, MQTT `1884`, AMQP `5672`. Matrix Ubuntu pid 124549: `coap` `56659`, `ws-coap` `56291`. Matrix Windows pid 2820: `coap` `53661`, `ws-coap` `53662`. Сокети звірені з pid. Matrix без брокерного URL.

Бінар Desktop на диску: 14 грудня 07:29, 482 556 496 байт, рядка `.well-known/coap` немає, рядок `WSU2` є. Tab A11: 14 грудня 07:43. Huawei: 14 грудня 07:45.

Після сокетних пар AMQP знято з повного Windows, matrix pid 2820 лишився. Повний Ubuntu pid 131289 читав `5672`. П'ять клієнтів пройшли `amqp` і `ws-amqp`. Чергу повернуто. Контрольний `echo` `["restore-1"]` повернув свій payload, код 0.

### Повний сервер, клієнт-сервер

| Транспорт | Сервер | macOS | Desktop | Tab A11 | Huawei | iPad | r32 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| coap | Ubuntu | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-coap | Ubuntu | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| coap | Windows | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-coap | Windows | PASS | PASS | PASS | PASS | PASS | BLOCKED |

### Matrix `server coap ws-coap`

| Транспорт | Сервер | macOS | Desktop | Tab A11 | Huawei | iPad | r32 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| coap | Ubuntu | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-coap | Ubuntu | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| coap | Windows | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-coap | Windows | PASS | PASS | PASS | PASS | PASS | BLOCKED |

### Клієнт-брокер

| Транспорт | Хто читав брокер | macOS | Desktop | Tab A11 | Huawei | iPad | r32 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| mqtt | Ubuntu `1883` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-mqtt | Ubuntu `1883` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| mqtt | Windows `1884` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-mqtt | Windows `1884` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| amqp | Windows `5672` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-amqp | Windows `5672` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| amqp | Ubuntu `5672` | PASS | PASS | PASS | PASS | PASS | BLOCKED |
| ws-amqp | Ubuntu `5672` | PASS | PASS | PASS | PASS | PASS | BLOCKED |

FAIL у цьому прогоні немає. Єдиний непокритий клієнт — `r32`, BLOCKED. Після прогону AMQP знову читає повний Windows pid 5732, повний Ubuntu pid 131336 лишився лише на MQTT `1883`. Matrix pid 124549 і 2820 живі.
