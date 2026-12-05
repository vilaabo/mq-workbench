# mq-workbench

[![build](https://github.com/vilaabo/mq-workbench/actions/workflows/build.yml/badge.svg)](https://github.com/vilaabo/mq-workbench/actions/workflows/build.yml)
[![license](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[English](README.md) | **Русский**

HTTP-верстак для очередей **IBM MQ**: browse, put, get, purge, синхронный запрос-ответ и заглушки интеграций на WireMock — из Postman, curl или любого HTTP-клиента, на любой ОС. Кроссплатформенная альтернатива классической Windows-утилите RFHUtil.

Правило API умещается в строчку: **тело сообщения = HTTP-тело** (JSON, XML, бинарь — как есть), **метаданные MQMD и RFH2 = HTTP-заголовки `X-MQ-*`**.

```mermaid
flowchart LR
    QA["Postman / curl / автотесты"] -->|"REST · заголовки X-MQ-*"| API

    subgraph WB["mq-workbench"]
        API["REST API<br>browse · put · get · purge · rpc"]
        RESP["респондер"]
    end

    subgraph MQ["IBM MQ"]
        ANYQ[("любая очередь")]
        REQ[("APP.REQUEST.Q")]
        REP[("APP.REPLY.Q")]
    end

    API <--> ANYQ
    SUT["тестируемая система"] -->|"запрос"| REQ
    REQ --> RESP
    RESP -->|"POST /mq/{operation}"| WM["стабы WireMock"]
    WM -->|"тело + заголовки X-MQ-*"| RESP
    RESP -->|"ответ с корреляцией"| REP
    REP --> SUT
```

> [!WARNING]
> **На любом общем хосте задавайте `API_TOKEN`.** Без него любой, кто дотянется до HTTP-порта, сможет читать, писать и **необратимо очищать** все очереди, доступные заданному пользователю MQ. Даже с токеном эти возможности есть у каждого, кто его знает: это инструмент для тестирования — не выставляйте его в интернет и подключайте только к тестовым менеджерам очередей.

## Возможности

- **Browse** очередей без удаления сообщений — поля MQMD, свойства RFH2/JMS и превью тел, с постраничным обходом глубоких очередей
- **Отправка** с полным контролем MQMD и свойствами RFH2 (`X-MQ-Usr-*`, `X-MQ-Prop-*` или `X-MQ-Properties`)
- **Чтение или изъятие** одного сообщения по MsgId; **очистка** очереди без выкачивания тел по сети
- **`POST /rpc`** — полный round-trip запрос-ответ одним HTTP-вызовом: положить и дождаться скоррелированного ответа
- **Респондеры** — фоновые слушатели, превращающие WireMock в полноценную заглушку MQ-интеграции
- Разбор цепочек заголовков: RFH2 (включая RFH2→RFH2) и MQDLH, поэтому в dead-letter очереди видна причина как `dlh.Reason`
- Stateless: соединение с MQ на каждый запрос — обрывы сети и рестарты менеджера очередей не требуют рестарта сервиса
- Ошибки MQ маппятся на честные HTTP-статусы с символьными именами кодов (`MQRC_UNKNOWN_OBJECT_NAME` → 404)
- **Swagger UI** на `/swagger`, спека OpenAPI 3.0 на `/openapi.json`
- Необязательный **токен API** для общих стендов, с кнопкой **Authorize** в Swagger UI

## Быстрый старт

Требуется **JDK 21** (для запуска jar) и доступный менеджер очередей IBM MQ. Docker нужен только для e2e-наборов.

Скачайте `mq-workbench.jar` из [релизов](https://github.com/vilaabo/mq-workbench/releases) или соберите сами:

```bash
./gradlew shadowJar    # -> app/build/libs/mq-workbench.jar
```

```bash
java -jar mq-workbench.jar \
  --host=localhost --port=1414 \
  --channel=DEV.APP.SVRCONN --qmgr=QM1 \
  --user=app --password=passw0rd
```

Положить сообщение и прочитать его обратно:

```bash
curl -X POST http://localhost:8080/queues/DEV.QUEUE.1/messages \
  -H 'Content-Type: application/json' \
  -H 'X-MQ-Properties: {"operation":"CreateOrder"}' \
  -d '{"orderId": 42}'

curl http://localhost:8080/queues/DEV.QUEUE.1/messages
```

Дальше открывайте **http://localhost:8080/swagger** — там весь остальной API.

### Конфигурация

Источники в порядке приоритета: аргументы командной строки → переменные окружения → файл `.env` в рабочей директории (см. [.env.example](.env.example)).

| Аргумент | Переменная | Обязательный | По умолчанию | Назначение |
|---|---|---|---|---|
| `--host` | `MQ_HOST` | да | — | Хост менеджера очередей |
| `--port` | `MQ_PORT` | да | — | Порт listener-а |
| `--channel` | `MQ_CHANNEL` | да | — | Канал подключения (server connection channel) |
| `--qmgr` | `MQ_QMGR` | да | — | Имя менеджера очередей |
| `--user` | `MQ_USER` | нет | — | Пользователь MQ; если задан, включается аутентификация MQCSP |
| `--password` | `MQ_PASSWORD` | нет | — | Пароль MQ |
| `--api-port` | `API_PORT` | нет | `8080` | Порт, на котором слушает HTTP API |
| `--api-token` | `API_TOKEN` | нет | — | Токен доступа к HTTP API; см. [Аутентификация](#аутентификация) |
| `--responders` | `RESPONDERS_FILE` | нет | — | JSON-файл с респондерами, которые нужно поднять автоматически |

`MQ_PASSWORD` и `API_TOKEN` лучше задавать переменными окружения или в `.env`: аргументы командной строки видны всем пользователям хоста в `ps`. Значения в `.env` можно брать в кавычки (`API_TOKEN="..."`).

### Аутентификация

Если задан `API_TOKEN`, каждый вызов, кроме `GET /health`, `/swagger` и `/openapi.json`, должен нести заголовок `Authorization: Bearer <API_TOKEN>`, иначе ответ — `401`. В Swagger UI нажмите **Authorize** и вставьте токен — дальше «Try it out» отправляет его с каждым вызовом.

```bash
export API_TOKEN=$(openssl rand -hex 32)   # раздайте команде
curl -H "Authorization: Bearer $API_TOKEN" http://stand:8080/responders
```

Без токена API открыт всем, кто дотянется до порта, — нормально на своём ноутбуке, но не на общем стенде. В этом режиме сервис всё равно отклоняет меняющие состояние запросы (`POST`, `DELETE`), которые браузер отправляет с другого сайта (`403`): случайно открытая страница не сможет положить сообщение или запустить респондер, пересылающий ваши очереди на чужой адрес. curl, Postman и тестовый код заголовок `Origin` не отправляют, и проверка их не затрагивает.

## API

Интерактивная документация: **`/swagger`** — генерируется из аннотаций при сборке, поэтому не может разойтись с кодом. Операции сгруппированы по двум задачам сервиса: **queues** (ручная работа с очередями и сообщениями, запрос-ответ) и **responders** (листенеры с ответами из WireMock). Машиночитаемая спека: `/openapi.json`.

### GET /health

Открывает и сразу закрывает соединение с менеджером очередей. `200` с `{"status","qmgr","host","version"}` либо `403` / `502` / `500` с именем кода MQ.

### GET /queues/{queue}

Атрибуты очереди: `depth`, `maxDepth`, `maxMessageLength`, `openInputCount`, `openOutputCount`, `getInhibited`, `putInhibited`. Только локальные очереди — удалённые и алиасы опросить нельзя, для них будет `400`.

### GET /queues/{queue}/messages?limit=200

Просмотр без удаления. Возвращает `queue`, `depth`, `returned`, `moreAvailable`, `nextAfter` и `messages[]`.

По каждому сообщению: поля MQMD, `properties` и `bodyPreview` (первые 2000 символов текста; `null` для бинарных тел). Полей формата два — они соответствуют двум заголовкам ответа при чтении одного сообщения:

| Поле | Заголовок | Что означает |
|---|---|---|
| `mqmdFormat` | `X-MQ-Mqmd-Format` | Формат на проводе: `MQHRF2`, если сообщение несёт RFH2, `MQDEAD` в dead-letter очереди |
| `bodyFormat` | `X-MQ-Format` | Формат самого тела после снятия заголовков, например `MQSTR` |

Тела ограничены 256 КБ на сообщение (флаг `bodyTruncated`) и 64 МБ на ответ; полное тело отдаёт эндпоинт одного сообщения. `limit` — от 1 до 1000, по умолчанию 200.

Порядок сообщений — тот, в котором их отдаёт MQ: при стандартном `MSGDLVSQ(PRIORITY)` сначала идут приоритетные, а не те, что положили раньше.

**Постраничный обход.** Пока `moreAvailable` равно true, повторяйте запрос с `after=<nextAfter>`:

```bash
curl 'http://localhost:8080/queues/DEV.QUEUE.1/messages?limit=100'
curl 'http://localhost:8080/queues/DEV.QUEUE.1/messages?limit=100&after=414D5120...'
```

Если сообщение из `after` за это время забрали, ответ будет `404` — начните обход заново.

### GET /queues/{queue}/messages/{msgId}

Одно сообщение по MsgId (hex), **без удаления**. Тело сообщения возвращается телом ответа: текст перекодируется в UTF-8, `Content-Type` определяется по содержимому; бинарь приходит как `application/octet-stream`. С `?raw=true` отдаются байты ровно как в очереди.

Метаданные приходят заголовками ответа — теми же именами, что принимает POST, поэтому копирование заголовков воспроизводит сообщение:

```
X-MQ-Message-Id, X-MQ-Correlation-Id, X-MQ-Message-Type, X-MQ-Format (формат тела),
X-MQ-Mqmd-Format, X-MQ-Character-Set, X-MQ-Encoding, X-MQ-Priority, X-MQ-Persistence,
X-MQ-Expiry, X-MQ-Put-DateTime, X-MQ-Reply-To-Queue, X-MQ-Reply-To-Queue-Manager,
X-MQ-User-Id, X-MQ-Put-Appl-Name, X-MQ-Body-Truncated,
X-MQ-Usr-<имя>           по одному на свойство папки usr
X-MQ-Prop-<папка.имя>    по одному на свойство прочих папок (jms.*, mcd.*, dlh.*)
X-MQ-Properties          все свойства одним JSON-объектом, имена с точным регистром
X-MQ-Encoded-Headers     какие значения заголовков URL-закодированы (не-ASCII)
X-MQ-Properties-Omitted  появляется, если свойства не поместились в бюджет заголовков
```

### DELETE /queues/{queue}/messages/{msgId}

То же самое, но сообщение **забирается** из очереди (destructive get). Ответ — само сообщение, так что ничего не теряется.

### POST /queues/{queue}/messages

Положить сообщение. Тело запроса становится телом сообщения:

- текст (JSON/XML/plain) перекодируется из кодировки запроса в целевой CCSID (`X-MQ-Character-Set`, по умолчанию 1208 = UTF-8);
- при `Content-Type: application/octet-stream` или `X-MQ-Format: NONE` байты уходят нетронутыми.

| Заголовок | Значение | По умолчанию |
|---|---|---|
| `X-MQ-Message-Type` | `DATAGRAM` / `REQUEST` / `REPLY` / `REPORT` либо число | `DATAGRAM` |
| `X-MQ-Format` | формат **тела**, до 8 символов (`NONE` = бинарь) | `MQSTR` |
| `X-MQ-Character-Set` | CCSID тела | `1208` |
| `X-MQ-Encoding` | MQMD Encoding | платформенный |
| `X-MQ-Message-Id` / `X-MQ-Correlation-Id` | hex, до 48 символов (24 байта) | генерирует MQ / нули |
| `X-MQ-Reply-To-Queue` / `X-MQ-Reply-To-Queue-Manager` | строка | пусто |
| `X-MQ-Priority` | 0–9 | из определения очереди |
| `X-MQ-Persistence` | 0 / 1 / 2 | из определения очереди |
| `X-MQ-Expiry` | десятые доли секунды, `-1` = без ограничения | `-1` |
| `X-MQ-Usr-<имя>` | одно свойство папки usr | — |
| `X-MQ-Prop-<папка.имя>` | одно свойство другой папки RFH2 | — |
| `X-MQ-Properties` | все свойства одним JSON-объектом | — |

Ответ `201` с `{"queue","messageId","correlationId"}` и заголовком `Location`, указывающим на новое сообщение.

`X-MQ-Message-Type: REQUEST` без `X-MQ-Reply-To-Queue` отвергает сам MQ — сервис возвращает это как `400` с `MQRC_MISSING_REPLY_TO_Q`.

### DELETE /queues/{queue}/messages

Очистить очередь — **необратимая операция**. Тела по сети не передаются (truncated get с нулевым буфером), поэтому очистка десятков тысяч сообщений занимает секунды. Ответ: `{"queue","purged","remaining"}`, где `remaining` — то, что успели положить во время очистки.

### POST /rpc?requestQueue=A&replyQueue=B&timeoutSeconds=30&correlation=msgId

Синхронный запрос-ответ одним вызовом — для интеграций, которые читают запрос из одной очереди и отвечают в другую:

1. Тело и заголовки `X-MQ-*` (в точности как в POST) уходят в `requestQueue`; `ReplyToQ` автоматически ставится равным `replyQueue`, тип сообщения по умолчанию `REQUEST`.
2. Сервис ждёт ответ на `replyQueue` до `timeoutSeconds` (1..300, по умолчанию 30) и возвращает его так же, как чтение одного сообщения, плюс заголовок `X-MQ-Request-Message-Id`.

`correlation=msgId` (по умолчанию, стандарт MQ) ищет ответ по `CorrelId = MsgId запроса`. `correlation=corrId` (passthrough) — по `CorrelId = CorrelId запроса`; такой режим требует `X-MQ-Correlation-Id` и отправляет запрос с флагом `MQRO_PASS_CORREL_ID`, чтобы интеграции, соблюдающие MQMD Report, ответили как надо.

При таймауте возвращается `504`, но запрос уже лежит в очереди, и ответ можно забрать позже: MsgId запроса — в `X-MQ-Request-Message-Id`, ожидавшийся CorrelId — в `X-MQ-Correlation-Id`.

```bash
curl -X POST 'http://localhost:8080/rpc?requestQueue=APP.REQUEST.Q&replyQueue=APP.REPLY.Q' \
  -H 'Content-Type: application/json' \
  -H 'X-MQ-Properties: {"operation":"CreateOrder"}' \
  -d '{"customer":"ACME","amount":150300}'
```

## Респондеры: заглушки MQ-интеграций через WireMock

Респондер — фоновый слушатель, изображающий интеграцию, которая общается через очереди:

```
запрос → requestQueue → [респондер] → POST {wiremockUrl}/mq/{operation} → стаб WireMock
очередь ответов ← ответное сообщение с корреляцией ← тело ответа стаба
```

```bash
curl -X POST http://localhost:8080/responders -H 'Content-Type: application/json' -d '{
  "name": "orders-stub",
  "requestQueue": "APP.REQUEST.Q",
  "replyQueue": "APP.REPLY.Q",
  "wiremockUrl": "http://localhost:8888"
}'
```

| Поле | Обязательное | По умолчанию | Назначение |
|---|---|---|---|
| `name` | да | — | Уникальное имя; оно же идентификатор в `/responders/{name}` |
| `requestQueue` | да | — | Очередь, которую слушает респондер |
| `wiremockUrl` | да | — | Базовый URL WireMock (схема и хост обязательны) |
| `replyQueue` | нет | — | Очередь ответов на случай, когда в запросе нет MQMD `ReplyToQ` |
| `pathTemplate` | нет | `/mq/{operation}` | Путь стаба; `{operation}` подставляется |
| `operationProperty` | нет | `operation` | Какое свойство RFH2 выбирает стаб |
| `correlation` | нет | `auto` | `auto` соблюдает флаги MQMD Report из запроса (как узел MQReply в IIB/ACE); `msgId` — CorrelId ответа := MsgId запроса; `corrId` — passthrough |
| `wiremockTimeoutSeconds` | нет | `10` | Таймаут HTTP-вызова стаба, 1..120 |
| `useRequestReplyToQueue` | нет | `true` | Предпочитать `ReplyToQ` запроса очереди `replyQueue` |

Ответ отправляется на пару (`ReplyToQ`, `ReplyToQMgr`), поэтому запрос-ответ между разными менеджерами очередей тоже работает.

**Матчинг стабов.** В WireMock уходит тело сообщения плюс заголовки `X-MQ-Operation`, `X-MQ-Properties`, `X-MQ-Message-Id` и `X-MQ-Correlation-Id` — стабы можно матчить по URL, заголовку или телу. Текстовые тела перед вызовом перекодируются в UTF-8, поэтому матчеры по телу работают для сообщений в любом CCSID.

**Управление ответом.** Метаданные ответа стаб задаёт своими HTTP-заголовками: `X-MQ-Properties`, `X-MQ-Format`, `X-MQ-Character-Set`, `X-MQ-Message-Type`, `X-MQ-Expiry`. **HTTP 204 означает «промолчать»** — интеграция не отвечает вовсе, и так проверяется обработка таймаутов в тестируемой системе. Любой ответ не-2xx считается ошибкой в статистике, ответ при этом не отправляется.

**Управление респондерами.**

| Эндпоинт | Что делает |
|---|---|
| `POST /responders` | Создать и запустить; `201` с `Location` |
| `GET /responders` | Список всех с живой статистикой |
| `GET /responders/{name}` | Статус одного |
| `DELETE /responders/{name}` | Остановить и удалить; возвращает итоговую статистику |

Статистика по каждому респондеру: `state` (`STARTING` → `RUNNING`, `RECONNECTING` пока менеджер очередей недоступен, `STOPPED` после удаления), `received`, `replied`, `silenced` (стаб ответил 204), `errors` и `lastError`.

`DELETE` отвечает только после фактической остановки слушателя, поэтому пересоздание респондера с тем же именем никогда не оставит двух конкурентов на одной очереди.

Респондеры переживают рестарт менеджера очередей (автоматическое переподключение с нарастающей паузой), но живут в памяти процесса. Чтобы они поднимались вместе с сервисом, передайте `--responders=file.json` (или `RESPONDERS_FILE`) с массивом таких же объектов конфигурации; битая запись пропускается с записью в лог и не мешает остальным.

## RFH2 и свойства сообщений

- **Чтение.** Свойства принудительно материализуются как RFH2 (`MQGMO_PROPERTIES_FORCE_MQRFH2`) и разбираются сервисом — независимо от того, выставило их JMS-приложение, IIB/ACE или они пришли физическим заголовком RFH2. Поля папки `usr` сохраняют свои имена (`operation`), поля прочих папок получают префикс папки (`jms.Dst`). Формат тела, CCSID и кодировка берутся из RFH2, а тело отдаётся уже без заголовка.
- **Запись.** `X-MQ-Usr-<имя>`, `X-MQ-Prop-<папка.имя>` и `X-MQ-Properties` наполняют один и тот же набор; при конфликте побеждает `X-MQ-Properties`. Ключи с точкой записываются в родные папки, поэтому повторная отправка просмотренного сообщения сохраняет раскладку по папкам. Синтетические ключи `dlh.*` (они появляются при чтении dead-letter заголовка) при записи игнорируются.
- **Регистр.** Имена свойств в MQ регистрозависимы (`operation` ≠ `Operation`), а имена HTTP-заголовков — нет, и некоторые клиенты их нормализуют: Python `urllib` превращает `X-MQ-Usr-operation` в `X-Mq-Usr-Operation`. Postman и curl регистр сохраняют. Когда регистр важен, используйте `X-MQ-Properties`: JSON внутри **значения** заголовка не меняется никогда.
- Не-ASCII значения свойств в заголовках ответа URL-кодируются, а `X-MQ-Encoded-Headers` перечисляет, какие именно. Если свойства не помещаются в бюджет заголовков, появляется `X-MQ-Properties-Omitted` — полный набор всегда доступен через browse, у JSON-тела такого ограничения нет.

## Маппинг ошибок

Все ошибки — JSON `{"error","details","mqCompletionCode","mqReasonCode","cause"}`, где `details` — символьное имя кода MQ (или обычное сообщение для ошибок ввода).

| Ситуация | HTTP |
|---|---|
| 2085 нет такой очереди, 2033 нет такого сообщения | 404 |
| 2035 нет прав | 403 |
| 2042 занята эксклюзивно, 2016/2051 get/put запрещён, 2053 очередь полна | 409 |
| 2030/2031/2218 сообщение больше лимита | 413 |
| 2043/2045/2068 неподходящий тип объекта (удалённая очередь или алиас), 2142 битый заголовок | 400 |
| 2013/2026/2027/2029/2047/2050/2110/2111 некорректное поле MQMD в заголовке `X-MQ-*` | 400 |
| Некорректное значение параметра или заголовка (проверка до обращения к MQ) | 400 |
| Нет токена API или он неверный (задан `API_TOKEN`) | 401 |
| Меняющий состояние запрос со страницы другого сайта (без `API_TOKEN`) | 403 |
| 2009/2058/2059/2537/2538/2540 проблемы соединения, канала или менеджера очередей | 502 |
| Таймаут RPC | 504 |
| Любой другой код возврата MQ | 500 |

## Ограничения

- **Один общий токен API и нет TLS на стороне HTTP.** Персональных токенов и прав нет; если токен идёт через недоверенную сеть, поставьте перед сервисом прокси с TLS. TLS до MQ тоже не настраивается: только обычный TCP с опциональной парой пользователь/пароль через MQCSP.
- **Один менеджер очередей на процесс.** Для разных стендов поднимайте отдельные экземпляры.
- Респондеры хранятся в памяти; чтобы они пережили рестарт, используйте файл респондеров.
- Сообщения читаются и отвечаются вне syncpoint. Если сервис умрёт между чтением запроса и отправкой ответа, это сообщение потеряется — для тестового инструмента приемлемо, для продуктивного трафика нет.
- В browse тела обрезаются до 256 КБ на сообщение; за полным телом идите в эндпоинт одного сообщения.
- Очереди с символом `/` в имени через путь недоступны.

## Тестирование

Unit-тестам менеджер очередей не нужен, они запускаются при сборке: `./gradlew test`. Они проверяют конфигурацию, контроль доступа и HTTP-слой целиком — маршруты, спецификацию OpenAPI и Swagger UI.

Два e2e-набора гоняются против настоящего IBM MQ (и WireMock для респондеров) — суммарно 73 проверки: put/browse/get/consume/purge, свойства RFH2 и реплей папок, постраничный обход, RPC round-trip и таймаут, бинарные тела, UTF-8/UTF-16, валидация ввода, коды ошибок, жизненный цикл и статистика респондеров.

```bash
# 1. IBM MQ Advanced for Developers (на Apple Silicon добавьте --platform linux/amd64)
docker run -d --name mq -e LICENSE=accept -e MQ_QMGR_NAME=QM1 \
  -e MQ_APP_PASSWORD=passw0rd -p 11414:1414 icr.io/ibm-messaging/mq:latest

# 2. WireMock — нужен только для набора респондеров (в этом образе есть UI на /__admin/webapp)
docker run -d --name wiremock -p 8888:8080 holomekc/wiremock-gui:latest

# 3. сам сервис
java -jar app/build/libs/mq-workbench.jar --host=localhost --port=11414 \
  --channel=DEV.APP.SVRCONN --qmgr=QM1 --user=app --password=passw0rd --api-port=18080

# 4. наборы (Python 3, только стандартная библиотека)
python3 e2e/e2e.py
python3 e2e/responder-e2e.py
```

Оба скрипта читают `MQWB_URL` (по умолчанию `http://localhost:18080`) и `MQWB_TOKEN` (если сервис запущен с `API_TOKEN`); набор респондеров читает ещё и `WIREMOCK_URL` (по умолчанию `http://localhost:8888`). Скрипты убирают за собой; им нужны очереди `DEV.QUEUE.1..3` — в образе для разработчиков они есть сразу.

## Планы

- Блокирующее ожидание сообщения для автотестов (`GET /queues/{q}/wait?...`)
- Фильтры в browse (`?contains=`, `?property=`)
- Хаос-режимы респондеров (задержки, дубли ответов, битые тела)
- Реплей из dead-letter очереди (вернуть сообщение в исходную очередь назначения)

## Участие в проекте

Issues и pull request'ы приветствуются, на английском или русском. Пожалуйста, держите оба README синхронными и прогоняйте оба e2e-набора против локального менеджера очередей перед тем, как открывать PR: CI собирает проект и гоняет unit-тесты, но обращаться к MQ ему не к чему.

## Структура проекта

```
app/src/main/java/me/waldemar/
├── MqApi.java               HTTP-слой: маршруты, заголовки X-MQ-*, OpenAPI, маппинг ошибок
├── ApiSecurity.java         контроль доступа: токен API, защита от межсайтовых запросов
├── OpenApiDocs.java         достройка OpenAPI: разделы, авторизация, версия Swagger UI
├── MqService.java           операции с очередями: browse/get/put/purge/rpc/queueInfo
├── Messages.java            кодек MQMessage: MQMD, цепочки RFH2/MQDLH, работа с кодировками
├── MqConnectionFactory.java соединение на каждый запрос (+ аутентификация MQCSP)
├── AppConfig.java           конфигурация из CLI / переменных окружения / .env
├── MqArgs.java              разбор аргументов командной строки
├── StoredMessage.java       разобранное сообщение
├── PutOptions.java          параметры отправки
├── Responder.java           фоновый слушатель: очередь -> WireMock -> ответ
├── ResponderConfig.java     конфигурация респондера и её валидация
├── ResponderManager.java    реестр респондеров
└── ResponderStatus.java     конфигурация респондера + живая статистика
app/src/test/java/me/waldemar/   unit-тесты, MQ не нужен
e2e/
├── e2e.py                   набор по основному API (55 проверок)
└── responder-e2e.py         набор по респондерам (18 проверок)
```

## Лицензия

MIT — см. [LICENSE](LICENSE).
