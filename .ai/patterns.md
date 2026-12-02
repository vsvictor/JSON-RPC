# Патерни проєктування та архітектурні патерни

Робочий набір для архітектурних рішень. Закритого переліку всіх патернів немає: мови патернів відкриті. Патерн береться, коли збігаються проблема і сили, що його породжують, і в тій самій відповіді називається ціна. Каталог не є чеклістом.

Джерела, з яких зібрано перелік:

- GoF: Gamma, Helm, Johnson, Vlissides. Design Patterns, 1994. 23 патерни.
- GRASP: Larman. 9 правил розподілу відповідальності.
- POSA 1: Buschmann, Meunier, Rohnert, Sommerlad, Stal, 1996. 8 архітектурних і 8 дизайн-патернів.
- POSA 2: Schmidt, Stal, Rohnert, Buschmann, 2000. 17 патернів. Зміст звірено з сайтом Шмідта.
- PoEAA: Fowler. Каталог на martinfowler.com/eaaCatalog, зміст 2003. 51 патерн.
- EIP: Hohpe, Woolf, 2003. 65 записів.
- DDD: Evans. Стратегічні та тактичні патерни.
- Architectural styles: Ports and Adapters (Cockburn), Onion (Palermo), Clean Architecture (Martin), Richards / Ford, Azure Architecture Center (сторінка стилів оновлена 2026-11-04).
- Richardson: microservices.io, індекс мови патернів. Близько 53 записів на момент читання.
- Azure Cloud Design Patterns: каталог від 2026-05-03, сторінка оновлена 2026-11-24. 44 патерни.

Core J2EE (Alur) у набір не входить: це каталог платформи EJB. Azure AI agent orchestration patterns у цей перелік не входять: сторінку не включено.

Одна й та сама ідея зустрічається в кількох каталогах під різними іменами. У відповіді називати одне ім'я і каталог, з якого воно взяте.

## Архітектурні патерни. POSA 1

Рівень цілої системи.

| Патерн | Що фіксує |
|---|---|
| Layers | Залежності йдуть лише вниз, кожен шар має одну відповідальність |
| Pipes and Filters | Обробка як незалежні кроки з власним масштабуванням |
| Blackboard | Спільна дошка, до якої незалежні експерти дописують частковий розв'язок |
| Broker | Розподілені компоненти говорять через посередника, а не напряму |
| Model-View-Controller | Модель, представлення і керування розділені, зміни поширюються механізмом оновлення |
| Presentation-Abstraction-Control | Ієрархія агентів для інтерактивної системи з кількома незалежними частинами UI |
| Microkernel | Мінімальне ядро плюс внутрішні й зовнішні сервери. Розширення без зміни ядра |
| Reflection | Структура і поведінка системи доступні й змінні в runtime |

## Архітектурні стилі

Стиль задає обмеження, з яких випливають властивості. Це не патерн у сенсі Alexander.

Ports and Adapters (Cockburn): домен усередині, порти як контракти, адаптери зовні. Onion (Palermo) і Clean Architecture (Martin) тримають той самий закон залежностей на різних радіусах. Три одразу не накладаються.

Richards / Ford:

- Layered
- Pipeline
- Microkernel
- Service-based
- Event-driven
- Space-based
- Orchestration-driven SOA
- Microservices

Azure Architecture Center, шість стилів. Сама сторінка каже, що список неповний:

| Стиль | Залежності | Домен |
|---|---|---|
| N-tier | Горизонтальні яруси | Традиційний бізнес-домен, рідкі оновлення |
| Web-Queue-Worker | Фронт і воркер розв'язані чергою | Простий домен із важкими задачами |
| Microservices | Вертикальні сервіси через API, дані приватні | Складний домен, часті зміни |
| Event-driven | Producer / consumer, окремий вид на підсистему | IoT і реалтайм |
| Big data | Розбиття великого набору, паралельна обробка локальних шматків | Пакетний і потоковий аналіз |
| Big compute | Дані на тисячі ядер | Симуляція та інтенсивні обчислення |

## DDD. Evans

Стратегічні:

- Ubiquitous Language
- Bounded Context
- Core Domain, Supporting Subdomain, Generic Subdomain
- Context Map: Partnership, Shared Kernel, Customer-Supplier, Conformist, Anticorruption Layer, Open Host Service, Published Language, Separate Ways

Тактичні:

- Entity
- Value Object
- Aggregate, Aggregate Root
- Domain Event
- Domain Service
- Repository
- Factory
- Module
- Specification

## GoF. 23 патерни

Рівень підсистеми. Об'єктна декомпозиція 1994 року.

Породжувальні:

- Abstract Factory
- Builder
- Factory Method
- Prototype
- Singleton

Структурні:

- Adapter
- Bridge
- Composite
- Decorator
- Facade
- Flyweight
- Proxy

Поведінкові:

- Chain of Responsibility
- Command
- Interpreter
- Iterator
- Mediator
- Memento
- Observer
- State
- Strategy
- Template Method
- Visitor

На мові з володінням і сумами типів Iterator, Strategy і Template Method уже є в мові. Singleton і форму GoF туди не переносять.

## GRASP. Larman

Правила розподілу відповідальності, не структури:

- Information Expert
- Creator
- Controller
- Low Coupling
- High Cohesion
- Polymorphism
- Pure Fabrication
- Indirection
- Protected Variations

## POSA 1. Дизайн-рівень

- Whole-Part
- Master-Slave
- Proxy
- Command Processor
- View Handler
- Forwarder-Receiver
- Client-Dispatcher-Server
- Publisher-Subscriber

Ідіома: Counted Pointer.

## POSA 2. Конкурентність і мережа

Доступ до сервісу:

- Wrapper Facade
- Component Configurator
- Interceptor
- Extension Interface

Події:

- Reactor
- Proactor
- Asynchronous Completion Token
- Acceptor-Connector

Синхронізація:

- Scoped Locking
- Strategized Locking
- Thread-Safe Interface
- Double-Checked Locking Optimization

Конкурентність:

- Active Object
- Monitor Object
- Half-Sync/Half-Async
- Leader/Followers
- Thread-Specific Storage

Double-Checked Locking у каталозі є. На слабких моделях пам'яті без правильного бар'єра він хибний. У дизайн його не ставити.

## PoEAA. Fowler. 51 патерн

Логіка домену:

- Transaction Script
- Domain Model
- Table Module
- Service Layer

Джерело даних:

- Table Data Gateway
- Row Data Gateway
- Active Record
- Data Mapper

Object-relational, поведінка:

- Unit of Work
- Identity Map
- Lazy Load

Object-relational, структура:

- Identity Field
- Foreign Key Mapping
- Association Table Mapping
- Dependent Mapping
- Embedded Value
- Serialized LOB
- Single Table Inheritance
- Class Table Inheritance
- Concrete Table Inheritance
- Inheritance Mappers

Object-relational, метадані:

- Metadata Mapping
- Query Object
- Repository

Веб-представлення:

- Model View Controller
- Page Controller
- Front Controller
- Template View
- Transform View
- Two Step View
- Application Controller

Розподіл:

- Remote Facade
- Data Transfer Object

Офлайн-конкурентність:

- Optimistic Offline Lock
- Pessimistic Offline Lock
- Coarse-Grained Lock
- Implicit Lock

Сесія:

- Client Session State
- Server Session State
- Database Session State

Базові:

- Gateway
- Mapper
- Layer Supertype
- Separated Interface
- Registry
- Value Object
- Money
- Special Case
- Plugin
- Service Stub
- Record Set

## EIP. Hohpe / Woolf. 65 записів

Чотири стилі інтеграції:

- File Transfer
- Shared Database
- Remote Procedure Invocation
- Messaging

Система повідомлень:

- Message Channel
- Message
- Pipes and Filters
- Message Router
- Message Translator
- Message Endpoint

Канали:

- Point-to-Point Channel
- Publish-Subscribe Channel
- Datatype Channel
- Invalid Message Channel
- Dead Letter Channel
- Guaranteed Delivery
- Channel Adapter
- Messaging Bridge
- Message Bus

Конструкція повідомлення:

- Command Message
- Document Message
- Event Message
- Request-Reply
- Return Address
- Correlation Identifier
- Message Sequence
- Message Expiration
- Format Indicator

Маршрутизація:

- Content-Based Router
- Message Filter
- Dynamic Router
- Recipient List
- Splitter
- Aggregator
- Resequencer
- Composed Message Processor
- Scatter-Gather
- Routing Slip
- Process Manager
- Message Broker

Трансформація:

- Envelope Wrapper
- Content Enricher
- Content Filter
- Claim Check
- Normalizer
- Canonical Data Model

Кінцева точка:

- Messaging Gateway
- Messaging Mapper
- Transactional Client
- Polling Consumer
- Event-Driven Consumer
- Competing Consumers
- Message Dispatcher
- Selective Consumer
- Durable Subscriber
- Idempotent Receiver
- Service Activator

Керування:

- Control Bus
- Detour
- Wire Tap
- Message History
- Message Store
- Smart Proxy
- Test Message
- Channel Purger

## Мікросервіси. Richardson

Стиль:

- Monolithic architecture
- Microservice architecture

Межі сервісу:

- Decompose by business capability
- Decompose by subdomain
- Self-contained Service
- Service per team

Перехід:

- Strangler Application
- Anti-corruption layer

Дані й співпраця:

- Database per Service
- Shared database
- Saga
- Command-side replica
- API Composition
- CQRS
- Domain event
- Event sourcing

Транзакційні повідомлення:

- Transactional outbox
- Transaction log tailing
- Polling publisher

Тести:

- Consumer-driven contract test
- Consumer-side contract test
- Service component test

Деплой:

- Multiple service instances per host
- Service instance per host
- Service instance per VM
- Service instance per Container
- Serverless deployment
- Service deployment platform

Наскрізні речі:

- Microservice chassis
- Externalized configuration
- Service Template

Комунікація:

- Remote Procedure Invocation
- Messaging
- Domain-specific protocol
- Idempotent Consumer

Зовнішній API:

- API Gateway
- Backend for frontend

Discovery:

- Client-side discovery
- Server-side discovery
- Service registry
- Self registration
- 3rd party registration

Надійність:

- Circuit Breaker

Безпека:

- Access Token

Спостережність:

- Log aggregation
- Application metrics
- Audit logging
- Distributed tracing
- Exception tracking
- Health check API
- Log deployments and changes

UI:

- Server-side page fragment composition
- Client-side UI composition

Мікросервісний стиль має умову: складний домен, частий темп змін, зрілий деплой. Інакше лишається N-tier або модульний моноліт.

## Cloud Design Patterns. Azure Architecture Center

44 технологічно нейтральні патерни. Кожен має ціну по стовпах Well-Architected Framework.

- Ambassador. Допоміжний сервіс надсилає мережеві запити від імені споживача.
- Anti-Corruption Layer. Фасад або адаптер між новою системою і спадковою.
- Asynchronous Request-Reply. Фронт одразу відповідає, важка робота йде асинхронно.
- Backends for Frontends. Окремий бекенд на кожен вид клієнта.
- Bulkhead. Пул ізолює ресурс, щоб відмова однієї частини не забрала решту.
- Cache-Aside. Дані читаються в кеш на вимогу зі сховища.
- Choreography. Кожен сервіс сам вирішує, коли і як обробити крок. Центрального оркестратора немає.
- Circuit Breaker. Після порога помилок виклик відсікається, поки залежність не відновиться.
- Claim Check. Велике тіло лежить у сховищі, по шині йде лише посилання.
- Compensating Transaction. Крок розподіленої операції скасовується власною компенсуючою дією.
- Competing Consumers. Кілька споживачів паралельно читають один канал.
- Compute Resource Consolidation. Кілька задач ділять одну обчислювальну одиницю.
- CQRS. Читання і запис розведені по різних інтерфейсах і моделях.
- Deployment Stamps. Незалежні копії компонентів разом із даними.
- Event Sourcing. Стан зберігається як журнал подій, що лише дописується.
- External Configuration Store. Конфігурація винесена з пакета деплою.
- Federated Identity. Автентифікацію виконує зовнішній провайдер.
- Gatekeeper. Окремий хост перевіряє і чистить запит до того, як він дійде до закритого бекенда.
- Gateway Aggregation. Шлюз збирає кілька викликів в одну відповідь клієнту.
- Gateway Offloading. Спільна функція (TLS, throttling) винесена на шлюз.
- Gateway Routing. Один ендпоінт розкладає запити по сервісах.
- Geode. Вузли в різних регіонах, кожен може обслужити клієнта будь-якого регіону.
- Health Endpoint Monitoring. Зовнішня перевірка б'є у функціональний ендпоінт здоров'я.
- Idempotent Consumer. Повторна доставка дає той самий ефект, що й одна.
- Index Table. Окремий індекс над полями, по яких ідуть часті запити.
- Leader Election. Один екземпляр координує решту.
- Materialized View. Заздалегідь зібране представлення під форму запиту.
- Messaging Bridge. Міст між несумісними системами повідомлень.
- Pipes and Filters. Складна обробка розкладена на окремі перевикористовувані кроки.
- Priority Queue. Вищий пріоритет обробляється раніше.
- Publisher-Subscriber. Видавець не знає підписників. Доставка асинхронна.
- Quarantine. Зовнішній артефакт проходить перевірку якості до того, як навантаження його споживає.
- Queue-Based Load Leveling. Черга згладжує пікове навантаження на сервіс.
- Rate Limiting. Споживання ресурсу обмежене, щоб не зловити throttling залежності.
- Retry. Тимчасова відмова повторюється з обмеженням спроб.
- Saga. Узгодженість даних між сервісами через послідовність локальних транзакцій.
- Scheduler Agent Supervisor. Координація набору дій по розподілених сервісах.
- Sequential Convoy. Пов'язані повідомлення йдуть у заданому порядку і не блокують інші групи.
- Sharding. Горизонтальне розбиття сховища.
- Sidecar. Супутній процес або контейнер із наскрізною функцією.
- Static Content Hosting. Статика віддається зі сховища, повз сервер застосунку.
- Strangler Fig. Спадкова система замінюється шматками, поки фасад не переключить увесь трафік.
- Throttling. Споживання обмежене з боку застосунку, тенанта або сервісу.
- Valet Key. Клієнт отримує обмежений ключ і ходить у ресурс напряму.

Поєднання, які каталог називає явно:

- Retry разом із Circuit Breaker: короткі збої повторюються, стійка відмова відсікається.
- Queue-Based Load Leveling разом із Competing Consumers: черга згладжує пік, споживачі розбирають її паралельно.
- Gateway Routing, Gateway Aggregation і Gateway Offloading на одному ендпоінті.
- Saga на Compensating Transaction: частковий збій розподіленої операції має зворотний крок.

Saga без Idempotent Consumer і без компенсації дає подвійне застосування команди.

## Одна ідея, кілька імен

| Ідея | Де зустрічається |
|---|---|
| Поступова заміна спадкової системи | Strangler Fig (Azure), Strangler Application (Richardson) |
| Шар перекладу між моделями | Anti-Corruption Layer (Azure, DDD, Richardson) |
| Велике тіло поза шиною | Claim Check (EIP, Azure) |
| Відсікання хворої залежності | Circuit Breaker (Richardson, Azure) |
| Читання окремо від запису | CQRS (Richardson, Azure) |
| Узгодженість без розподіленої транзакції | Saga (Richardson, Azure) |
| Повторна доставка безпечна | Idempotent Receiver (EIP), Idempotent Consumer (Richardson, Azure) |
| Обробка кроками | Pipes and Filters (POSA 1, EIP, Azure) |
| Окремий бекенд на клієнта | Backend for frontend (Richardson), Backends for Frontends (Azure) |
| Винесення конфігурації | Externalized configuration (Richardson), External Configuration Store (Azure) |
