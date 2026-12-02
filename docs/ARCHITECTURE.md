# Залежності крейтів

Стрілка `A --> B` означає, що крейт A залежить від B у production-графі.
Зовнішні бібліотеки на цій діаграмі не показані.
Опціональних внутрішніх ребер немає: кожне ребро нижче є прямою залежністю маніфесту.

`json-rpc-plugin` внутрішніх залежностей не має.

```mermaid
flowchart TD
    CLI["json-rpc-cli"] --> Facade["json-rpc"]
    CLI --> Config["json-rpc-config"]
    Config --> Facade
    FFI["json-rpc-ffi"] --> Facade

    Facade --> Client["json-rpc-client"]
    Facade --> Server["json-rpc-server"]
    Facade --> Runtime["json-rpc-runtime"]
    Facade --> Transport["json-rpc-transport"]
    Facade --> Core["json-rpc-core"]
    Facade --> TCP["json-rpc-tcp"]
    Facade --> Datagram["json-rpc-datagram"]
    Facade --> QUIC["json-rpc-quic"]
    Facade --> IoT["json-rpc-iot"]
    Facade --> WS["json-rpc-websockets"]

    Transport --> Core
    Client --> Core
    Client --> Transport
    Server --> Core
    Server --> Transport
    Server --> Macros["json-rpc-macros"]
    Runtime --> Core
    Runtime --> Server
    Runtime --> Transport
    Runtime --> TCP
    Runtime --> Datagram
    Runtime --> QUIC
    Runtime --> IoT
    Runtime --> WS

    WS --> TCP
    WS --> Datagram
    WS --> QUIC
    WS --> IoT
    WS --> Core
    WS --> Transport
    TCP --> Core
    TCP --> Transport
    Datagram --> Core
    Datagram --> Transport
    QUIC --> Core
    QUIC --> Transport
    IoT --> Core
    IoT --> Transport

    Backend["json-rpc-backend"] --> Core
    Backend --> Gateway["json-rpc-gateway"]
    Backend --> Runtime
    Backend --> Server
    Backend --> Transport
    Gateway --> Core
    Gateway --> Transport
    Gateway --> Callback["json-rpc-callback"]
    Ext["json-rpc-ext"] --> Core
    Callback --> Core
```

**Головний інваріант:** `json-rpc-core` містить wire-типи і не має runtime.
`json-rpc-transport` містить контракти транспортів.
Сімейства `tcp`, `datagram`, `quic`, `iot`, `websockets` залежать від core і transport
і не залежать від клієнта чи диспетчера.
`json-rpc-server` є диспетчером.
`json-rpc-runtime` збирає диспетчер із сімействами.
`json-rpc` є фасадом.

Чотири крейти, які політика графа тримає явно:

| Крейт | Внутрішні залежності | Роль |
|---|---|---|
| `json-rpc-gateway` | core, transport, callback | Кадр шлюзу і серверний адаптер |
| `json-rpc-backend` | core, gateway, runtime, server, transport | Збірка backend |
| `json-rpc-ext` | core | Методи `events.*` |
| `json-rpc-callback` | core | Кодек зворотного виклику |

`json-rpc-callback` і `json-rpc-ext` не залежать від `json-rpc-server`,
`json-rpc-client`, `json-rpc-transport` і жодного транспортного сімейства.
Зокрема callback не залежить від `json-rpc-quic`.
Кодек callback лишається у своєму крейті.

Норма графа виконується `tools/check-architecture.py`.
Дозволені зовнішні залежності core: `bytes`, `serde`, `serde_json`, `aes-gcm`, `sha2`.
