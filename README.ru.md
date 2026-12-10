# mq-workbench

[![build](https://github.com/vilaabo/mq-workbench/actions/workflows/build.yml/badge.svg)](https://github.com/vilaabo/mq-workbench/actions/workflows/build.yml)
[![license](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[English](README.md) | **Русский**

mq-workbench — небольшой сервис, который даёт **IBM MQ** HTTP API. Тестировщики и разработчики работают с ним из curl, Postman, Swagger UI или автотестов, на любой ОС — вместо десктопных утилит вроде RFHUtil — чтобы:

- **работать с очередями**: смотреть сообщения, класть тестовое сообщение, дожидаться ответа, очищать очередь;
- **подменять MQ-интеграцию**: *респондер* отвечает на запросы тестируемой системы стабами WireMock, и тесту не нужна настоящая соседняя система.

Всё API держится на одном правиле: **тело сообщения = HTTP-тело** (JSON, XML, бинарь — как есть), **поля MQMD и свойства сообщения = HTTP-заголовки `X-MQ-*`**.

## Два способа работы

**1. Вы работаете с очередями** — руками или из автотеста:

```mermaid
flowchart LR
    you["Вы или автотест<br>curl · Postman<br>Swagger UI"] -->|"REST API"| api["mq-workbench"]
    api -->|"просмотр · отправка · чтение · очистка"| mq[("IBM MQ")]
```

**2. Респондер подменяет интеграцию.** Тестируемая система кладёт запрос (1), респондер забирает его (2) и спрашивает у стаба WireMock, что ответить (3, 4), кладёт этот ответ в очередь ответов (5), а тестируемая система его читает (6) — как будто ответила настоящая интеграция.

```mermaid
flowchart LR
    sut["Тестируемая система"] -->|"1. запрос"| mq[("IBM MQ")]
    mq -->|"2. запрос"| r["респондер<br>в mq-workbench"]
    r -->|"3. POST /mq/CreateOrder"| wm["стаб WireMock"]
    wm -->|"4. ответ стаба"| r
    r -->|"5. ответ"| mq
    mq -->|"6. ответ"| sut
```

| Хочу… | Вызов | Как |
|---|---|---|
| посмотреть, что лежит в очереди | `GET /queues/{queue}/messages` | [рецепт 1](#1-заглянуть-в-очередь) |
| положить сообщение | `POST /queues/{queue}/messages` | [рецепт 2](#2-отправить-сообщение) |
| дождаться ответа и забрать его | `DELETE /queues/{queue}/messages/next?correlationId=…&waitSeconds=30` | [рецепт 1](#1-заглянуть-в-очередь) |
| отправить запрос и получить ответ одним вызовом | `POST /rpc?requestQueue=…&replyQueue=…` | [рецепт 3](#3-запрос-и-ответ-одним-вызовом) |
| заменить MQ-интеграцию заглушкой | `PUT /responders/{name}` + маппинги WireMock | [рецепт 4](#4-респондер-за-5-минут) |
| очистить очередь, удалить респондер | `DELETE /queues/{queue}/messages`, `DELETE /responders/{name}` | [рецепт 5](#5-уборка) |

> [!WARNING]
> **На любом общем хосте задавайте `API_TOKEN`.** Без него любой, кто дотянется до HTTP-порта, сможет читать, класть и **необратимо очищать** все очереди, доступные MQ-пользователю сервиса. Даже с токеном эти возможности есть у каждого, кто его знает. Это инструмент для тестирования: не выставляйте его в интернет и подключайте только к тестовым менеджерам очередей.

**Содержание:** [Быстрый старт](#быстрый-старт) · [Повседневные задачи](#повседневные-задачи) · [Если что-то пошло не так](#если-что-то-пошло-не-так) · [Справочник](#справочник) · [Глоссарий](#глоссарий) · [Разработка](#разработка)

## Быстрый старт

Нужен менеджер очередей и **JDK 21** (для jar) или **Docker** (для образа).

**На своём ноутбуке.** Одноразовый менеджер очередей — IBM MQ Advanced for Developers. `LICENSE=accept` означает, что вы принимаете лицензию IBM на этот образ:

```bash
docker run -d --name mq -p 1414:1414 \
  -e LICENSE=accept -e MQ_QMGR_NAME=QM1 -e MQ_APP_PASSWORD=passw0rd \
  icr.io/ibm-messaging/mq:latest          # Apple Silicon: добавьте --platform linux/amd64
```

Он стартует примерно за минуту; в нём есть канал `DEV.APP.SVRCONN`, пользователь `app` и очереди `DEV.QUEUE.1`, `DEV.QUEUE.2`, `DEV.QUEUE.3`.

Затем сам сервис. Скачайте `mq-workbench.jar` из [релизов](https://github.com/vilaabo/mq-workbench/releases) или соберите: `./gradlew shadowJar` (→ `app/build/libs/mq-workbench.jar`):

```bash
java -jar mq-workbench.jar --host=localhost --port=1414 \
  --channel=DEV.APP.SVRCONN --qmgr=QM1 --user=app --password=passw0rd
```

Проверка: `curl http://localhost:8080/health/ready` отвечает `200`, как только менеджер очередей доступен. Откройте **http://localhost:8080/swagger** (или просто http://localhost:8080/) — там любой вызов можно попробовать в браузере. `java -jar mq-workbench.jar --help` выводит все настройки.

`Cannot start: port 8080 is already in use` — порт занят другой копией сервиса (или другой программой): остановите её или запустите с `--api-port=8081` (`API_PORT`).

**На общем стенде.** [compose.yml](compose.yml) запускает сервис рядом с уже существующими менеджером очередей и WireMock:

```bash
cp .env.example .env    # MQ_HOST, MQ_PORT, MQ_CHANNEL, MQ_QMGR, MQ_USER/MQ_PASSWORD, WIREMOCK_URL, API_TOKEN
docker compose up -d --build
```

- Образ собирается из исходников, так что JDK на стенде не нужен. Релизные образы: `ghcr.io/vilaabo/mq-workbench:<версия>` (а также `:<major>.<minor>` и `:latest`).
- `WIREMOCK_URL` — WireMock стенда: его вызывают респондеры, созданные без `wiremockUrl`, так что в телах запросов адрес не нужен.
- Внутри контейнера `localhost` — это сам контейнер: `MQ_HOST`, `WIREMOCK_URL` и собственный `wiremockUrl` респондера должны быть доступны из него (в Docker Desktop хост-машина — `host.docker.internal`).
- Респондеры сохраняются в `/data/responders.json` на томе `responders` и переживают пересоздание контейнера; при запуске через `docker run` смонтируйте том на `/data`.
- `MQWB_PORT` в `.env` меняет опубликованный порт (по умолчанию `8080`); дополнительные опции JVM — в `JAVA_TOOL_OPTIONS`.
- Healthcheck контейнера вызывает `/health/live`. При `docker stop` респондеры возвращают в очередь сообщение, которое обрабатывали; `stop_grace_period: 30s` оставляет на это время.

Все настройки: [Конфигурация](#конфигурация).

## Повседневные задачи

Каждый пример — готовый к копированию `curl -i` (`-i` показывает заголовки ответа, а в них метаданные сообщения). Сначала задайте две переменные:

```bash
MQWB=http://localhost:8080                 # где работает mq-workbench
AUTH="Authorization: Bearer $API_TOKEN"    # токен стенда; если у сервиса токена нет, заголовок ничему не мешает
```

`DEV.QUEUE.1..3` есть в образе для разработчиков из быстрого старта. `APP.REQUEST.Q` и `APP.REPLY.Q` — это очереди вашей интеграции; в образе для разработчиков используйте вместо них `DEV.QUEUE.2` и `DEV.QUEUE.3`.

### 1. Заглянуть в очередь

Просмотр (browse) — сообщения остаются в очереди:

```bash
curl -i -H "$AUTH" "$MQWB/queues/DEV.QUEUE.1/messages?limit=50"
```

Ответ — JSON: по каждому сообщению поля MQMD, `properties` и первые 2000 символов тела (`bodyPreview`). Если `moreAvailable` равно `true`, следующую страницу даёт `after=<nextAfter>`:

```bash
curl -i -H "$AUTH" "$MQWB/queues/DEV.QUEUE.1/messages?limit=50&after=414D5120514D3120202020202020202067F3A55E01230040"
```

Найти сообщения по свойству или тексту можно, отфильтровав JSON, например jq: `curl -s -H "$AUTH" "$MQWB/queues/DEV.QUEUE.1/messages" | jq '.messages[] | select(.properties.operation == "CreateOrder")'`. Сам сервис фильтрует только по CorrelId (`correlationId=`).

Прочитать одно сообщение (оно остаётся в очереди). Тело приходит телом ответа, метаданные — заголовками `X-MQ-*`. Подставьте MsgId из просмотра или `next` — первое сообщение очереди:

```bash
curl -i -H "$AUTH" "$MQWB/queues/DEV.QUEUE.1/messages/414D5120514D3120202020202020202067F3A55E01230040"
```

Забрать из очереди ответ на свой запрос, подождав его до 30 с, — обычный шаг автотеста после отправки запроса:

```bash
curl -i -X DELETE -H "$AUTH" "$MQWB/queues/APP.REPLY.Q/messages/next?correlationId=414D5120514D3120202020202020202067F3A55E01230040&waitSeconds=30"
```

`404` с `code: NO_MESSAGE` — подходящее сообщение за это время не пришло. Идентификаторы можно копировать с JMS-префиксом `ID:` (`ID:414D51…`).

*Swagger UI:* `GET /queues/{queue}/messages` (просмотр), `GET` или `DELETE /queues/{queue}/messages/{messageId}` (прочитать или забрать одно) → **Try it out** → **Execute**.

### 2. Отправить сообщение

```bash
curl -i -X POST -H "$AUTH" "$MQWB/queues/DEV.QUEUE.1/messages" \
  -H 'Content-Type: application/json' \
  -H 'X-MQ-Properties: {"operation":"CreateOrder","channel":"web"}' \
  -H 'X-MQ-Message-Type: REQUEST' \
  -H 'X-MQ-Reply-To-Queue: DEV.QUEUE.2' \
  -H 'X-MQ-Expiry: 5m' \
  -d '{"orderId": 42}'
```

Ответ — `201` с `{"queue","messageId","correlationId"}`.

- **Свойства:** все сразу в `X-MQ-Properties` (JSON, имена сохраняют регистр) или по одному на заголовок: `X-MQ-Usr-operation: CreateOrder`.
- **MQMD:** `X-MQ-Message-Type`, `X-MQ-Reply-To-Queue`, `X-MQ-Correlation-Id`, `X-MQ-Priority`, `X-MQ-Persistence` (`PERSISTENT`), `X-MQ-Expiry` (`30s`, `5m`), `X-MQ-Character-Set`… — полный список в разделе [Заголовки сообщения](#заголовки-сообщения).
- **Бинарное тело:** `Content-Type: application/octet-stream` (или `X-MQ-Format: NONE`) кладёт байты как есть.
- **Копия сообщения:** заголовки прочитанного сообщения можно отправить обратно как есть; служебные, вроде `X-MQ-Put-DateTime`, игнорируются.
- Опечатка в имени заголовка — `400` с подсказкой: `Unknown header X-MQ-ReplyToQ. Did you mean X-MQ-Reply-To-Queue?`

*Swagger UI:* `POST /queues/{queue}/messages` → **Try it out** → заполните очередь, тело и нужные поля `X-MQ-*`.

### 3. Запрос и ответ одним вызовом

Для интеграции, которая читает запросы из одной очереди и отвечает в другую. Сервис кладёт запрос (с `ReplyToQ` = `replyQueue`, тип `REQUEST`) и ждёт ответ, у которого CorrelId равен MsgId запроса:

```bash
curl -i -X POST -H "$AUTH" "$MQWB/rpc?requestQueue=APP.REQUEST.Q&replyQueue=APP.REPLY.Q&timeoutSeconds=30" \
  -H 'Content-Type: application/json' \
  -H 'X-MQ-Properties: {"operation":"CreateOrder"}' \
  -d '{"customer":"ACME","amount":150300}'
```

- `200`: ответ — точно как при чтении сообщения, плюс `X-MQ-Request-Message-Id`.
- `504` с `code: RPC_TIMEOUT`: ответ не пришёл вовремя. Запрос уже лежит в очереди; опоздавший ответ заберите рецептом 1, подставив `X-MQ-Correlation-Id` из этого ответа в `correlationId`.
- Интеграция копирует в ответ CorrelId запроса? Добавьте `correlation=corrId` и заголовок `X-MQ-Correlation-Id`.

*Swagger UI:* `POST /rpc` → **Try it out**.

### 4. Респондер за 5 минут

Респондер слушает очередь и отвечает на каждый запрос тем, что вернёт стаб WireMock. Стаб выбирается по URL: `POST {wiremockUrl}/mq/{operation}`, где `{operation}` — значение свойства `operation` из запроса.

**Шаг 1 — запустите WireMock** (если на стенде он уже есть, пропустите):

```bash
docker run -d --name wiremock -p 8888:8080 wiremock/wiremock:3.13.2
```

Запустите mq-workbench с `--wiremock-url=http://localhost:8888` (или `WIREMOCK_URL`), чтобы респондеры вызывали этот WireMock, не называя его; на стенде это обычно уже настроено.

**Шаг 2 — добавьте два стаба.** Первый отвечает на запросы `CreateOrder`, у которых свойство `channel` равно `web`, а в теле есть `customer`; он возвращает JSON-тело и ставит ответу свойство `status`. Второй отвечает на `CancelOrder` кодом `204`: респондер забирает запрос и **молчит** — так проверяют, как тестируемая система обрабатывает таймаут.

```bash
curl -i -X POST http://localhost:8888/__admin/mappings -H 'Content-Type: application/json' -d '{
  "request": {
    "method": "POST",
    "url": "/mq/CreateOrder",
    "headers": { "X-MQ-Usr-channel": { "equalTo": "web" } },
    "bodyPatterns": [ { "matchesJsonPath": "$.customer" } ]
  },
  "response": {
    "status": 200,
    "headers": { "Content-Type": "application/json", "X-MQ-Usr-status": "ACCEPTED" },
    "jsonBody": { "orderId": 42, "status": "ACCEPTED" }
  }
}'

curl -i -X POST http://localhost:8888/__admin/mappings -H 'Content-Type: application/json' -d '{
  "request": { "method": "POST", "url": "/mq/CancelOrder" },
  "response": { "status": 204 }
}'
```

**Шаг 3 — создайте респондер.** `PUT` создаёт его, а если он уже работает с этой конфигурацией, ничего не меняет — поэтому подготовка тестов может вызывать его при каждом прогоне:

```bash
curl -i -X PUT -H "$AUTH" "$MQWB/responders/orders-stub" -H 'Content-Type: application/json' -d '{
  "requestQueue": "APP.REQUEST.Q",
  "replyQueue": "APP.REPLY.Q",
  "description": "Order service stub for the checkout tests",
  "owner": "team-checkout"
}'
```

В теле нет `wiremockUrl`: респондер вызывает WireMock сервиса (`WIREMOCK_URL`), и `GET` показывает этот адрес. Добавьте `"wiremockUrl": "http://…"`, чтобы взять другой — второй WireMock, свой ноутбук при отладке, — или если сервис запущен без `WIREMOCK_URL`.

`201` — создан. Если в ответе есть `warnings`, респондер всё равно работает, но что-то стоит проверить: очередь сейчас не удалось проверить, ту же очередь слушает другой респондер или WireMock не ответил.

**Шаг 4 — отправьте запрос** так, как это сделала бы тестируемая система (здесь через `/rpc`, который заодно дождётся ответа):

```bash
curl -i -X POST -H "$AUTH" "$MQWB/rpc?requestQueue=APP.REQUEST.Q&replyQueue=APP.REPLY.Q" \
  -H 'Content-Type: application/json' \
  -H 'X-MQ-Properties: {"operation":"CreateOrder","channel":"web"}' \
  -d '{"customer":"ACME","amount":150300}'
```

В ответе — сообщение, которое положил респондер: тело `{"orderId":42,"status":"ACCEPTED"}`, заголовки `X-MQ-Message-Type: REPLY`, `X-MQ-Usr-status: ACCEPTED` и `X-MQ-Correlation-Id`, равный MsgId запроса. С `"operation":"CancelOrder"` тот же вызов через `timeoutSeconds` закончится `504`: стаб выбрал молчание.

**Шаг 5 — посмотрите, что произошло.** Журнал хранит последние 200 доставок, новые первыми:

```bash
curl -i -H "$AUTH" "$MQWB/responders/orders-stub/journal?limit=5"
```

```jsonc
// сокращено
[ {
  "seq": 1, "outcome": "REPLIED", "attempt": 1, "operation": "CreateOrder",
  "request": { "messageId": "414D5120514D31…", "properties": { "operation": "CreateOrder", "channel": "web" },
               "bodyPreview": "{\"customer\":\"ACME\",\"amount\":150300}" },
  "stub":    { "url": "http://localhost:8888/mq/CreateOrder", "status": 200, "durationMs": 9 },
  "reply":   { "queue": "APP.REPLY.Q", "messageType": "REPLY", "properties": { "status": "ACCEPTED" },
               "bodyPreview": "{\"orderId\":42,\"status\":\"ACCEPTED\"}" }
} ]
```

Фильтры сужают выборку: `?outcome=STUB_ERROR,GAVE_UP` (только проблемы), `?messageId=<X-MQ-Request-Message-Id>` (один запрос), `?correlationId=…`. Если ни один стаб не подошёл, запись будет `STUB_ERROR`, а в `stub.bodyPreview` — отчёт WireMock о ближайшем стабе и о том, что не совпало. Подробнее — в [Отладке респондера](#отладка-респондера).

Что умеет стаб — контракт коротко:

- **Получает** сообщение ровно так, как его отдаёт `GET /queues/{queue}/messages/{messageId}`: тело (текст в UTF-8, поэтому матчеры по телу работают при любом CCSID) и заголовки `X-MQ-*` (`X-MQ-Usr-<имя>` на каждое свойство, `X-MQ-Properties`, `X-MQ-Message-Id`, …), плюс `X-MQ-Operation` и `X-MQ-Queue`. Матчить можно по URL, заголовкам и телу.
- **Отвечает** как `POST /queues/{queue}/messages`: тело ответа становится телом ответного сообщения; заголовки ответа `X-MQ-*` задают его свойства и всё остальное, что принимает отправка (формат, CCSID, приоритет, expiry…). Имена свойств сохраняют регистр, в котором их прислал стаб: `X-MQ-Usr-orderStatus` задаёт `orderStatus`. `X-MQ-Correlation-Id` или `X-MQ-Message-Type` от стаба перекрывают значения по умолчанию — для негативных сценариев.
- **`204` = не отвечать.** Любой другой статус не 2xx выбрасывает запрос без ответа (`STUB_ERROR`). Задержки, шаблоны и сценарии — средствами самого WireMock (`fixedDelayMilliseconds`, response templating, stateful-сценарии).

*Swagger UI:* раздел **responders** → `PUT /responders/{name}`, затем `GET /responders/{name}/journal`. WireMock из образа с интерфейсом (`holomekc/wiremock-gui`) позволяет править стабы в браузере на `/__admin/webapp`.

### 5. Уборка

Очистить очередь — **необратимо**. У очистки вообще нет параметров: всё после `?` отклоняется с `400`, и ничего не удаляется (`DELETE .../messages?correlationId=…` почти всегда означает забытый `/next`).

```bash
curl -i -X DELETE -H "$AUTH" "$MQWB/queues/DEV.QUEUE.1/messages"
```

Обнулить счётчики и журнал респондера (удобно в начале теста) или удалить его — сообщение, которое он обрабатывал, вернётся в очередь:

```bash
curl -i -X POST   -H "$AUTH" "$MQWB/responders/orders-stub/reset"
curl -i -X DELETE -H "$AUTH" "$MQWB/responders/orders-stub"
```

*Swagger UI:* `DELETE /queues/{queue}/messages`, `POST /responders/{name}/reset`, `DELETE /responders/{name}`.

## Если что-то пошло не так

### Ответы с ошибкой

Любая ошибка — JSON со стабильным `code`; в скриптах проверяйте его, а не текст:

```json
{ "error": "Bad request", "code": "UNKNOWN_PARAMETER",
  "details": "Unknown query parameter 'wait'. Allowed: correlationId, waitSeconds, raw. Did you mean waitSeconds?",
  "mqCompletionCode": null, "mqReasonCode": null, "cause": null }
```

У ошибок MQ в `details` — символьное имя кода причины (`MQRC_UNKNOWN_OBJECT_NAME`), в `mqReasonCode` — его номер, а `cause` объясняет, если сервис знает больше.

| `code` | HTTP | Что случилось | Что делать |
|---|---|---|---|
| `INVALID_PARAMETER` | 400 | Неверное значение: параметр, заголовок `X-MQ-*`, поле респондера, тело — не текст в заявленной кодировке или не помещается в CCSID, MsgId/CorrelId из одних нулей | Читать `details` |
| `UNKNOWN_PARAMETER` | 400 | Параметр запроса, заголовок `X-MQ-*` или поле респондера, которых операция не знает, — обычно опечатка | В `details` подсказано верное имя |
| `MQ_REJECTED` | 400 | MQ отклонил запрос: `REQUEST` без очереди ответов (2027), другое поле MQMD (2013, 2026, 2029, 2047, 2050, 2110, 2111), не тот тип очереди (2043, 2045, 2068), битый заголовок (2142), недопустимое имя (2152) | Исправить запрос |
| `UNAUTHORIZED` | 401 | Токена нет или он неверный | Отправлять `Authorization: Bearer <токен>`; в Swagger UI вставлять токен без слова `Bearer` |
| `CROSS_ORIGIN_REJECTED` | 403 | Сервис без токена: страница чужого сайта в браузере пыталась что-то изменить | curl, Postman или Swagger UI самого сервиса — либо задать `API_TOKEN` |
| `MQ_NOT_AUTHORIZED` | 403 | MQ-пользователю сервиса нельзя работать с этой очередью (2035, 2063) или вызывать `GET /queues` | К администратору MQ |
| `NOT_FOUND` | 404 | Такого адреса нет | В `details` подсказка: `/queue/Q` → `/queues/Q` |
| `QUEUE_NOT_FOUND` | 404 | Нет такой очереди (2085), у алиаса нет базовой очереди (2082), неизвестный удалённый менеджер (2087) | Проверить имя |
| `NO_MESSAGE` | 404 | Подходящего сообщения нет (за `waitSeconds`) | Подождать дольше; проверить `correlationId` |
| `CURSOR_NOT_FOUND` | 404 | Просмотр: сообщения из `after` больше нет | Начать просмотр заново |
| `RESPONDER_NOT_FOUND` | 404 | Нет респондера с таким именем | `GET /responders` |
| `METHOD_NOT_ALLOWED` | 405 | Адрес есть, метода нет | См. заголовок `Allow` |
| `RESPONDER_EXISTS` | 409, 412 | Имя занято (устаревший `POST /responders`; `PUT` с `If-None-Match: *`) | Другое имя или `PUT` без `If-None-Match` |
| `RESPONDER_STOPPING` | 409 | Прежний респондер с этим именем ещё останавливается | Повторить через несколько секунд |
| `QUEUE_UNAVAILABLE` | 409 | Очередь открыта эксклюзивно (2042) или для неё запрещены get/put (2016, 2051) | Выяснить, кто её держит |
| `QUEUE_FULL` | 409 | Очередь заполнена до максимальной глубины (2053) | Забрать или очистить |
| `MESSAGE_TOO_BIG` | 413 | Больше, чем допускает очередь, канал или менеджер (2030, 2031, 2218), или больше 32 МБ | Сообщение поменьше |
| `MQ_ERROR` | 500 | Любой другой код причины MQ | `details`, `mqReasonCode` |
| `INTERNAL` | 500 | Непредвиденная ошибка сервиса | Лог сервиса |
| `QMGR_UNAVAILABLE` | 502 | Менеджер очередей недоступен или не принял подключение (2009, 2035 при подключении, 2058, 2059, 2161, 2162, 2202, 2537, 2538, 2540) | `cause` говорит, что проверить, — см. ниже |
| `COMMAND_SERVER_UNAVAILABLE` | 502 | `GET /queues`: командный сервер менеджера не ответил | К администратору MQ |
| `RPC_TIMEOUT` | 504 | `/rpc`: ответ не пришёл за `timeoutSeconds` | Запрос лежит в очереди; см. [рецепт 3](#3-запрос-и-ответ-одним-вызовом) |

**Менеджер очередей недоступен.** Вызовы отвечают не дольше чем через 10 с (`MQ_CONNECT_TIMEOUT`, 1–300): `502`, `error: "Queue manager unavailable"`, `code: QMGR_UNAVAILABLE` и понятный `cause`: нет ответа за 10 с (неверный адрес или файрвол), на порту никто не слушает, имя хоста не разрешается, listener принадлежит другому менеджеру очередей, нет такого канала, канал остановлен или переполнен, менеджер отверг учётные данные сервиса. Это проблема настроек сервиса или MQ, а не вашего запроса. Одновременные вызовы делят одну попытку подключения, а не ждут друг за другом, и ещё 5 с после неудачи вызовы сразу получают ту же ошибку; `/health/ready` всегда пробует по-настоящему. При старте сервис проверяет подключение в фоне и пишет результат в лог.

### Отладка респондера

Смотрите `GET /responders/{name}` (`state`, счётчики, `lastError`) и журнал.

| Что видно | Вероятная причина | Что делать |
|---|---|---|
| `warnings` в ответе на `PUT` | Очередь сейчас не удалось проверить, ту же `requestQueue` слушает другой респондер или WireMock не ответил на `GET /__admin/health` за 2 с | Респондер создан в любом случае. Исправьте то, о чём предупреждение; два респондера на одной очереди делят её сообщения |
| `state: STARTING` | Только что создан, подключается | Подождать |
| `state: RECONNECTING` | Менеджер очередей недоступен или очередь не открывается | Читать `lastError`; переподключается сам (пауза растёт до 30 с) |
| `state: STUB_UNAVAILABLE`, исход `STUB_UNAVAILABLE`, растёт `retried` | WireMock не отвечает по `wiremockUrl` (в Docker `localhost` — это сам контейнер) | Запустить WireMock или исправить `wiremockUrl`; запросы ждут в очереди, ничего не теряется |
| `received` остаётся 0 | Запросы уходят в другую очередь или на другой менеджер, или их раньше забирает кто-то другой | Просмотреть `requestQueue`; поискать в `GET /responders` второго слушателя |
| исход `STUB_ERROR`, `stub.status: 404` | Ни один стаб не подошёл: URL `/mq/{operation}`, матчер заголовка или тела | `lastError` называет ближайший стаб (или сообщает, что в WireMock нет стабов); полный отчёт WireMock — в `stub.bodyPreview`; `operation: "unknown"` значит, что у запроса нет свойства `operation` |
| исход `STUB_ERROR`, другой статус или «Unusable stub response» | Стаб ответил 4xx/5xx или прислал некорректное значение `X-MQ-*` | Исправить маппинг; см. `error` |
| исход `NO_REPLY_QUEUE` | У запроса нет `ReplyToQ`, а у респондера — `replyQueue` | Задать `replyQueue` |
| исход `RETRYING`, затем `GAVE_UP` | Стаб отвечал дольше `wiremockTimeoutSeconds` или ответ не удалось положить (нет очереди ответов, она полна, нет прав) | Читать `error`; после 3 попыток запрос выбрасывается |
| исход `RETURNED_TO_QUEUE` | Респондер остановили или заменили, или он потерял соединение с MQ посреди обработки | Ничего: запрос будет обработан снова |
| исход `REPLIED`, а тестируемая система ответа не видит | Ответ ушёл не туда: `ReplyToQ` запроса важнее `replyQueue`; или CorrelId не тот, которого ждут | Сравнить `reply.queue` и `reply.correlationId`; задать `useRequestReplyToQueue: false` или `correlation` |
| исход `SILENCED` | Стаб намеренно ответил `204` | — |
| `state: STOPPING` | `DELETE` ещё завершается | Исчезнет сам; `PUT` в это время получит `409 RESPONDER_STOPPING` |
| `state: STOPPED` | Итоговый статус в ответе на `DELETE` | — |

Доставка надёжна: запрос забирается под syncpoint и коммитится вместе с ответом, поэтому сообщение не теряется — на него либо ответили, либо его сознательно выбросили (и записали в журнал), либо оно снова в очереди.

## Справочник

### API

Интерактивная документация: **`/swagger`** (в заголовке вкладки — имя менеджера очередей, чтобы не перепутать стенды). Спецификация: **`/openapi.json`** (OpenAPI 3.1, с ограничениями, значениями по умолчанию, шаблонами и перечислениями). В Postman: **Import → Link →** `http://<хост>:8080/openapi.json`.

**18 операций:**

| Раздел | Операции |
|---|---|
| **queues** | `GET /queues` · `GET /queues/{queue}` · `GET` / `POST` / `DELETE /queues/{queue}/messages` (просмотр / отправка / очистка) · `GET` / `DELETE /queues/{queue}/messages/{messageId}` (прочитать / забрать одно; `next` — первое) · `POST /rpc` |
| **responders** | `PUT` / `GET` / `DELETE /responders/{name}` · `GET /responders` · `GET /responders/{name}/journal` · `POST /responders/{name}/reset` · `POST /responders` (устарел) |
| **service** | `GET /health/live` · `GET /health/ready` · `GET /health` (устарел) |

- **Версии:** внутри мажорной версии несовместимых изменений нет; могут добавляться новые поля, коды ошибок и параметры, поэтому клиенту стоит игнорировать незнакомое.
- **Устаревшие операции** стоят в Swagger UI последними и отвечают с заголовками `Deprecation` (RFC 9745) и `Link: <…>; rel="successor-version"`: вместо `POST /responders` — `PUT /responders/{name}`, вместо `/health` — `/health/ready`.
- **Строгий ввод:** неизвестный параметр запроса, неизвестный заголовок `X-MQ-*` (в отправке и `/rpc`) или неизвестное поле респондера — `400 UNKNOWN_PARAMETER` с подсказкой «Did you mean …?», так что опечатка не проходит молча. Регистр в именах заголовков не важен.
- Неизвестный адрес — `404 NOT_FOUND` в JSON; не тот метод — `405` с `Allow`; `GET /` перенаправляет на `/swagger`.
- В операциях записи Swagger UI не подставляет ни имя очереди, ни заголовки `X-MQ-*`, так что «Try it out» не очистит и не наполнит учебную очередь случайно.

### Заголовки сообщения

Принимаются в `POST /queues/{queue}/messages` и `POST /rpc`:

| Заголовок | Значение | По умолчанию |
|---|---|---|
| `X-MQ-Message-Type` | `DATAGRAM`, `REQUEST`, `REPLY`, `REPORT` или число | `DATAGRAM` (`/rpc`: `REQUEST`) |
| `X-MQ-Format` | формат тела, до 8 символов; `NONE` — бинарь | `MQSTR` |
| `X-MQ-Character-Set` | CCSID тела | `1208` (UTF-8) |
| `X-MQ-Encoding` | MQMD Encoding | платформенный |
| `X-MQ-Message-Id` / `X-MQ-Correlation-Id` | hex, до 48 символов (24 байта); префикс `ID:` допускается | генерирует MQ / нет |
| `X-MQ-Reply-To-Queue` / `X-MQ-Reply-To-Queue-Manager` | имя, до 48 символов | пусто (`/rpc`: `replyQueue`) |
| `X-MQ-Priority` | `0`–`9` | из определения очереди |
| `X-MQ-Persistence` | `NOT_PERSISTENT` (`0`), `PERSISTENT` (`1`), `AS_Q_DEF` (`2`) | из определения очереди |
| `X-MQ-Expiry` | `30s`, `5m`, `1h`, `500ms` (кратно 100 мс) или десятые доли секунды, как в MQMD (`300` = 30 с); `-1` или `unlimited` | без ограничения |
| `X-MQ-Usr-<имя>` | одно свойство папки `usr` | — |
| `X-MQ-Prop-<папка.имя>` | одно свойство другой папки RFH2 | — |
| `X-MQ-Properties` | все свойства одним JSON-объектом: `{"operation":"CreateOrder"}` | — |
| `X-MQ-Encoded-Headers` | значения каких заголовков URL-закодированы (как их отдаёт чтение) | — |

Заголовки, которые бывают только в ответе (`X-MQ-Mqmd-Format`, `X-MQ-Put-DateTime`, `X-MQ-User-Id`, `X-MQ-Put-Appl-Name`, `X-MQ-Request-Message-Id`, …), при отправке молча игнорируются — поэтому заголовки прочитанного сообщения можно отправить обратно как есть. В `X-MQ-Usr-*` и `X-MQ-Prop-*` годится любое имя.

Возвращаются при чтении сообщения (`GET`/`DELETE …/messages/{messageId}`, `/rpc`) — с теми же именами, поэтому их копирование воспроизводит сообщение:

```
X-MQ-Message-Id, X-MQ-Correlation-Id, X-MQ-Message-Type, X-MQ-Format (формат тела),
X-MQ-Mqmd-Format, X-MQ-Character-Set, X-MQ-Encoding, X-MQ-Priority, X-MQ-Persistence,
X-MQ-Expiry, X-MQ-Put-DateTime, X-MQ-Reply-To-Queue, X-MQ-Reply-To-Queue-Manager,
X-MQ-User-Id, X-MQ-Put-Appl-Name,
X-MQ-Usr-<имя>           по одному на свойство папки usr
X-MQ-Prop-<папка.имя>    по одному на свойство прочих папок (jms.*, mcd.*, dlh.*)
X-MQ-Properties          все свойства одним JSON-объектом, имена с точным регистром
X-MQ-Encoded-Headers     какие значения заголовков URL-закодированы (не-ASCII)
X-MQ-Properties-Omitted  появляется, если свойства не поместились в заголовки
```

**Тело сообщения.**

- Отправка: текст (JSON, XML, plain) перекодируется из кодировки запроса в `X-MQ-Character-Set`. Строго: текст, некорректный в заявленной кодировке, неизвестный CCSID или символы, которых в нём нет, дают `400`, а не молча испорченное сообщение. `application/octet-stream` или `X-MQ-Format: NONE` кладут байты как есть. `X-MQ-Message-Type: REQUEST` без `X-MQ-Reply-To-Queue` отвергает сам MQ (`400`, `MQRC_MISSING_REPLY_TO_Q`).
- Чтение: текст приходит в UTF-8, `Content-Type` угадывается по содержимому (JSON, XML или plain). Бинарь — и любое тело, которое не декодируется в своём CCSID без потерь, чтобы ни один байт не подменился, — приходит как `application/octet-stream`; `raw=true` всегда отдаёт байты как в очереди. Тела сообщений отдаются с `Content-Security-Policy: sandbox` и `X-Content-Type-Options: nosniff`: сообщение, открытое в браузере, не выполнит скрипт против API.

### Свойства сообщения (RFH2)

- **Чтение.** Свойства, выставленные JMS-приложением, IIB/ACE или пришедшие физическим заголовком RFH2, показываются одинаково. Поля папки `usr` сохраняют свои имена (`operation`), поля прочих папок получают префикс папки (`jms.Dst`). Заголовки RFH2 и dead-letter (MQDLH) разворачиваются: формат тела, CCSID и кодировка берутся из них, тело отдаётся без них, а у сообщения из dead-letter очереди причина видна как `dlh.Reason`.
- **Запись.** `X-MQ-Usr-<имя>`, `X-MQ-Prop-<папка.имя>` и `X-MQ-Properties` наполняют один набор; при конфликте побеждает `X-MQ-Properties` — в том числе у поштучного заголовка, имя которого отличается только регистром. Ключи с точкой попадают в свои папки, поэтому повторно отправленное сообщение сохраняет раскладку по папкам. Ключи `dlh.*` при записи игнорируются.
- **Регистр.** Имена свойств в MQ регистрозависимы (`operation` ≠ `Operation`), имена HTTP-заголовков — нет, и некоторые клиенты их меняют (Python `urllib` шлёт `X-Mq-Usr-Operation`). Postman и curl регистр сохраняют. Когда регистр важен, используйте `X-MQ-Properties`: JSON в **значении** заголовка не меняется никогда.
- **Не-ASCII.** Не-ASCII значения в заголовках ответа URL-кодируются и перечисляются в `X-MQ-Encoded-Headers`; отправка принимает тот же заголовок и декодирует их. Свойство, имя которого не годится в имя заголовка (кириллица, пробелы), есть только в `X-MQ-Properties`. Если свойства не помещаются в заголовки, об этом говорит `X-MQ-Properties-Omitted`; в JSON просмотра они есть всегда.

### Чтение сообщений

**Просмотр** `GET /queues/{queue}/messages` возвращает `queue`, `depth`, `returned`, `moreAvailable`, `nextAfter` и `messages[]` с полями MQMD, `properties`, `bodyLength` и `bodyPreview` (первые 2000 символов текста; `null` для бинаря).

| Параметр | Что означает |
|---|---|
| `limit` | 1–1000, по умолчанию 200 |
| `after` | `nextAfter` предыдущей страницы; `404 CURSOR_NOT_FOUND`, если этого сообщения уже нет |
| `correlationId` | только сообщения с этим CorrelId; отбирает сам MQ, поэтому на глубоких очередях это быстро |

- Просмотр читает только первые 32 КБ каждого сообщения, поэтому очередь с крупными сообщениями листается быстро; `bodyTruncated` говорит, что так и было, `bodyLength` — всегда полная длина.
- Полей формата два: `mqmdFormat` — формат на проводе (`MQHRF2` с RFH2, `MQDEAD` в dead-letter очереди, заголовок `X-MQ-Mqmd-Format`); `bodyFormat` — формат самого тела, например `MQSTR` (заголовок `X-MQ-Format`).
- Порядок — тот, в котором отдаёт MQ: при стандартном `MSGDLVSQ(PRIORITY)` сначала более приоритетные, а не те, что положили раньше. Просмотр работает и через алиас; `depth` тогда `null`.

**Одно сообщение:** `GET` (остаётся в очереди) или `DELETE` (забирается; ответ — само сообщение, так что ничего не теряется) `/queues/{queue}/messages/{messageId}`. `{messageId}` — MsgId в hex (префикс `ID:` допускается) или `next` — первое сообщение.

| Параметр | Что означает |
|---|---|
| `correlationId` | только сообщение с этим CorrelId |
| `waitSeconds` | ждать подходящее сообщение до стольких секунд, 0–300, по умолчанию 0 |
| `raw` | `true` — байты как в очереди, `application/octet-stream`, без перекодировки |

MsgId или CorrelId из одних нулей (в пути, `correlationId`, `after` или в `/rpc` с `correlation=corrId`) — `400`: для MQ это «любое сообщение», выбрать по нему одно нельзя.

### Запрос-ответ: `POST /rpc`

| Параметр | Что означает |
|---|---|
| `requestQueue`, `replyQueue` | обязательны |
| `timeoutSeconds` | 1–300, по умолчанию 30 |
| `correlation` | `msgId` (по умолчанию, соглашение MQ: CorrelId ответа = MsgId запроса) или `corrId` (CorrelId ответа = CorrelId запроса; нужен `X-MQ-Correlation-Id`, запрос уходит с `MQRO_PASS_CORREL_ID`) |
| `raw` | как у одного сообщения |

Тело и заголовки `X-MQ-*` — в точности как при отправке; `ReplyToQ` по умолчанию равен `replyQueue`, тип — `REQUEST`. Очередь ответов открывается до отправки запроса, поэтому опечатка в её имени даёт ошибку, и ничего не уходит. При `504` MsgId запроса — в `X-MQ-Request-Message-Id`, ожидавшийся CorrelId — в `X-MQ-Correlation-Id`.

### Очистка: `DELETE /queues/{queue}/messages`

Тела по сети не передаются, поэтому десятки тысяч сообщений уходят за секунды. Ответ — `{"queue","purged","remaining"}`; `remaining` — то, что успели положить во время очистки. Через алиас глубина неизвестна: очистка идёт до опустошения очереди, но не больше 100 000 сообщений, и `remaining` — `null`. Любой параметр запроса — `400`, и ничего не удаляется.

### Очереди: `GET /queues`, `GET /queues/{queue}`

`GET /queues/{queue}` отдаёт `type` (`LOCAL`, `ALIAS`, `REMOTE`, `MODEL`), `description`, `depth`, `maxDepth`, `maxMessageLength`, `openInputCount`, `openOutputCount`, `getInhibited`, `putInhibited`, а у алиаса и удалённой очереди — `target` (и `targetQueueManager`). Неприменимые поля — `null`; нужны только права inquire на очередь.

`GET /queues?name=DEV.*` — список очередей по имени, каждая в том же виде; `SYSTEM.*` — только с `includeSystem=true`. Работает через PCF-команду `MQCMD_INQUIRE_Q`, которой нужно больше, чем доступ к очередям, — без этих прав ответ `403` (остальные эндпоинты работают как обычно). Набор прав, проверенный на `icr.io/ibm-messaging/mq` (подставьте своего пользователя вместо `app` и свои очереди вместо `DEV.**`):

```
SET AUTHREC OBJTYPE(QMGR) PRINCIPAL('app') AUTHADD(DSP)
SET AUTHREC PROFILE('SYSTEM.ADMIN.COMMAND.QUEUE') OBJTYPE(QUEUE) PRINCIPAL('app') AUTHADD(PUT,INQ,DSP)
SET AUTHREC PROFILE('SYSTEM.DEFAULT.MODEL.QUEUE') OBJTYPE(QUEUE) PRINCIPAL('app') AUTHADD(GET,INQ,DSP)
SET AUTHREC PROFILE('DEV.**') OBJTYPE(QUEUE) PRINCIPAL('app') AUTHADD(DSP)
```

Очереди, которые пользователь не вправе видеть, менеджер очередей молча не показывает. MQ применяет самый конкретный профиль: запись `DEV.**` без `DSP` скроет `DEV.QUEUE.1`, даже если `**` это право даёт.

### Респондеры

**Конфигурация** (тело `PUT /responders/{name}`; вывод `GET /responders/{name}` можно отправить обратно как есть):

| Поле | Обязательное | По умолчанию | Назначение |
|---|---|---|---|
| `requestQueue` | да | — | Очередь, которую слушает респондер |
| `wiremockUrl` | нет, если задан `WIREMOCK_URL` | `WIREMOCK_URL` | Базовый URL WireMock, схема и хост обязательны. Перекрывает `WIREMOCK_URL` сервиса; `GET` показывает адрес, который реально вызывается, и отправка его обратно ничего не меняет |
| `replyQueue` | нет | — | Очередь ответов, если в запросе нет `ReplyToQ` |
| `useRequestReplyToQueue` | нет | `true` | Предпочитать `ReplyToQ` запроса (вместе с `ReplyToQMgr`) очереди `replyQueue` |
| `pathTemplate` | нет | `/mq/{operation}` | Путь стаба; подставляются `{operation}` и `{queue}` (= `requestQueue`). Другие `{…}` или недопустимый путь — `400` сразу |
| `operationProperty` | нет | `operation` | Какое свойство выбирает стаб; запрос без него уходит на `/mq/unknown` |
| `correlation` | нет | `auto` | `auto` соблюдает флаги MQMD Report из запроса (как MQReply в IIB/ACE); `msgId` — CorrelId ответа = MsgId запроса; `corrId` — = CorrelId запроса. Регистр не важен |
| `wiremockTimeoutSeconds` | нет | `10` | Таймаут вызова стаба, 1–120 |
| `description` | нет | — | Для людей: что он подменяет, до 500 символов |
| `owner` | нет | — | Кто настроил, к кому идти с вопросами; до 100 символов |
| `name` | только в `POST` | — | Латиница, цифры, `.`, `_`, `-`, до 64 символов; `PUT` берёт имя из URL |

**Создание и изменение.**

- `PUT` создаёт (`201`) или заменяет (`200`); та же конфигурация ничего не меняет, слушатель сохраняет счётчики и журнал. При замене прежний слушатель сначала останавливается, а сообщение, которое он обрабатывал, возвращается в очередь.
- `PUT` с `If-None-Match: *` только создаёт: если имя занято — `412 RESPONDER_EXISTS`, и ничего не меняется. Устаревший `POST /responders` (с `name` в теле) делает то же с `409`.
- `requestQueue` проверяется сразу: опечатка, нехватка прав или очередь, из которой нельзя читать, отклоняются (`404` / `403` / `400`). Если менеджер очередей недоступен, респондер всё равно создаётся и подключится позже.
- В ответе на `PUT`/`POST` могут быть `warnings` (см. [Отладку респондера](#отладка-респондера)); в `GET` их не бывает.

**Управление.**

| Вызов | Что делает |
|---|---|
| `GET /responders` | Все респондеры с конфигурацией, состоянием и счётчиками, по имени |
| `GET /responders/{name}` | Один респондер |
| `GET /responders/{name}/journal` | Последние доставки, новые первыми; `limit` 1–200 (по умолчанию 50), фильтры `messageId`, `correlationId`, `outcome` (через запятую) |
| `POST /responders/{name}/reset` | Обнулить счётчики, очистить `lastError` и журнал; слушатель продолжает работать |
| `DELETE /responders/{name}` | Остановить и удалить, ожидание до 10 с. `200` — остановлен, имя свободно; `202` — ещё завершается: виден в списке как `STOPPING`, держит имя и исчезает сам |

**Счётчики:** `received` (повторно доставленное сообщение считается один раз), `replied`, `silenced` (стаб ответил `204`), `retried`, `errors` (выброшено без ответа), а также `lastError`, `lastActivityAt`, `startedAt`.

**Запись журнала:** `seq` (растёт всю жизнь респондера; пропуск значит, что старые записи вытеснены или сброшены), `at`, `outcome`, `attempt`, `operation`, `request` (идентификаторы, тип, reply-to, свойства, начало тела), `stub` (URL, статус, длительность, начало ответа), `reply` (очередь, идентификаторы, `messageType`, `properties`, `bodyLength`, `bodyPreview`) и `error`.

**Исходы:** `REPLIED` — ответ отправлен; `SILENCED` — стаб ответил `204`, ответа нет; `STUB_ERROR` — стаб ответил не 2xx или чем-то непригодным, запрос выброшен; `NO_REPLY_QUEUE` — отвечать некуда, выброшен; `RETRYING` — временный сбой, запрос вернулся в очередь для новой попытки; `STUB_UNAVAILABLE` — WireMock недоступен, запрос ждёт в очереди; `GAVE_UP` — выброшен после 3-й попытки; `RETURNED_TO_QUEUE` — респондер остановился или потерял соединение с MQ посреди обработки. Что делать в каждом случае — в [Отладке респондера](#отладка-респондера).

**Сохранение.** С `RESPONDERS_FILE` (`--responders`) каждое изменение через API записывается в этот JSON-файл, а респондеры из него поднимаются вместе с сервисом — на общем стенде они переживают рестарт. Респондер без `wiremockUrl` сохраняется без него: после смены `WIREMOCK_URL` и рестарта сервиса он вызывает новый WireMock. Если в файле есть такие респондеры, а сервис запущен без `WIREMOCK_URL`, он не стартует и называет их; файл не меняется. Битая запись пропускается с записью в лог, а исходный файл сохраняется как `<файл>.<время>.bak`. Без файла респондеры живут только в памяти. В любом случае они переживают рестарт менеджера очередей (автоматическое переподключение).

### Конфигурация

Источники в порядке приоритета: командная строка → переменные окружения → файл `.env` в рабочей директории (см. [.env.example](.env.example)). `--help` выводит этот список.

| Аргумент | Переменная | По умолчанию | Назначение |
|---|---|---|---|
| `--host` | `MQ_HOST` | обязателен | Хост менеджера очередей |
| `--port` | `MQ_PORT` | обязателен | Порт listener-а, например 1414 |
| `--channel` | `MQ_CHANNEL` | обязателен | Канал подключения (server-connection), например `DEV.APP.SVRCONN` |
| `--qmgr` | `MQ_QMGR` | обязателен | Имя менеджера очередей |
| `--user` | `MQ_USER` | — | Пользователь MQ; включает аутентификацию MQCSP |
| `--password` | `MQ_PASSWORD` | — | Его пароль |
| `--connect-timeout` | `MQ_CONNECT_TIMEOUT` | `10` | Сколько секунд ждать менеджер очередей, 1–300 |
| `--api-port` | `API_PORT` | `8080` | HTTP-порт |
| `--api-token` | `API_TOKEN` | — | Требовать `Authorization: Bearer <токен>` |
| `--responders` | `RESPONDERS_FILE` | — | JSON-файл, в котором респондеры переживают рестарт |
| `--wiremock-url` | `WIREMOCK_URL` | — | WireMock стенда, например `http://wiremock:8080`: его вызывают респондеры без своего `wiremockUrl`. Проверяется один раз при старте, результат — в логе; неверный URL останавливает запуск |

`MQ_PASSWORD` и `API_TOKEN` задавайте в окружении или `.env`: аргументы командной строки видны всем пользователям хоста в `ps`. Значения в `.env` можно брать в кавычки. Неизвестный аргумент останавливает запуск, так что опечатка вроде `--api-prot=9090` не оставит молча значение по умолчанию.

### Аутентификация

Если задан `API_TOKEN`, каждый вызов, кроме `/health/*`, `/swagger` и `/openapi.json`, должен нести `Authorization: Bearer <API_TOKEN>`, иначе — `401`. В Swagger UI нажмите **Authorize** и вставьте только токен (слово `Bearer` он добавит сам; на удвоенное `Bearer Bearer …` сервис ответит подсказкой).

```bash
export API_TOKEN=$(openssl rand -hex 32)   # раздайте команде
```

Без токена API открыт всем, кто дотянется до порта, — нормально на ноутбуке, но не на общем стенде. Даже в этом режиме сервис отклоняет меняющие состояние запросы (`POST`, `PUT`, `DELETE`), которые браузер отправляет с другого сайта (`403`): случайно открытая страница не сможет положить сообщение или запустить респондер, пересылающий ваши очереди на чужой адрес. curl, Postman и тестового кода это не касается.

### Проверки здоровья

- `GET /health/live` — сервис работает; в MQ не ходит (liveness-проба). Отвечает `{"status","qmgr","host","version"}` — сразу видно, на каком вы стенде.
- `GET /health/ready` — настоящее обращение к менеджеру очередей (readiness-проба): `200` с теми же полями или ошибка (обычно `502 QMGR_UNAVAILABLE`) с причиной. `GET /health` — его устаревшее имя.

### Ограничения

- **Один общий токен API и нет TLS на стороне HTTP.** Персональных токенов нет; если токен идёт через недоверенную сеть, поставьте перед сервисом прокси с TLS. TLS до MQ тоже не настраивается: обычный TCP с необязательными пользователем и паролем через MQCSP.
- **Один менеджер очередей на процесс.** На каждый стенд — свой экземпляр.
- Доставка у респондеров «хотя бы один раз»: если соединение оборвётся ровно в момент коммита ответа, запрос может получить два ответа.
- Изъятие одного сообщения (`DELETE …/{messageId}`) и `/rpc` работают вне syncpoint: забранное сообщение остаётся только в HTTP-ответе.
- Просмотр читает первые 32 КБ каждого сообщения и фильтрует только по CorrelId. Запрос — не больше 32 МБ.
- Очереди с `/` в имени через путь недоступны.

## Глоссарий

| Термин | Что это | В mq-workbench |
|---|---|---|
| **Менеджер очередей** | Сервер MQ, которому принадлежат очереди, например `QM1`. К нему подключаются по хосту, порту, каналу и имени | Один на экземпляр сервиса: `MQ_QMGR` |
| **Канал** | Именованная «дверь», через которую подключается клиент (server-connection channel, например `DEV.APP.SVRCONN`); на нём настраиваются правила доступа | `MQ_CHANNEL` |
| **MQMD** | Дескриптор, который есть у каждого сообщения MQ: MsgId, CorrelId, тип, формат, CCSID, приоритет, persistence, expiry, ReplyToQ… | Заголовки `X-MQ-*` |
| **MsgId / CorrelId** | Идентификаторы по 24 байта, записываются как 48 hex-символов. MsgId определяет сообщение (его генерирует MQ); CorrelId связывает ответ с запросом — обычно CorrelId ответа = MsgId запроса | `X-MQ-Message-Id`, `X-MQ-Correlation-Id`, `correlationId=` |
| **ReplyToQ** | Очередь (и менеджер), куда отправитель хочет получить ответ | `X-MQ-Reply-To-Queue`; респондеры отвечают туда |
| **RFH2, свойства сообщения** | Пары «имя — значение», которые идут вместе с сообщением, разложенные по папкам: `usr` для прикладных свойств вроде `operation`, `jms`, `mcd`. Свойства JMS-сообщения — это они же | `X-MQ-Usr-<имя>`, `X-MQ-Prop-<папка.имя>`, `X-MQ-Properties` |
| **CCSID** | Номер кодировки текстового тела: 1208 — UTF-8, 819 — ISO-8859-1, 1251 — Windows-1251 | `X-MQ-Character-Set` |
| **Формат** | Что за тело: `MQSTR` — текст, `NONE` — бинарь | `X-MQ-Format` |
| **Persistence, expiry** | Переживёт ли сообщение рестарт менеджера очередей; сколько оно живёт, прежде чем MQ его удалит | `X-MQ-Persistence`, `X-MQ-Expiry` |
| **Dead-letter очередь** | Куда MQ кладёт сообщения, которые не смог доставить, с заголовком о причине | Видно как свойства `dlh.*` |
| **Syncpoint** | Единица работы: get и put, которые коммитятся или откатываются вместе | Благодаря ему респондеры не теряют сообщения |

## Разработка

**Тесты.** Unit-тестам менеджер очередей не нужен, они запускаются при сборке: `./gradlew test`. Два e2e-набора гоняются против настоящих IBM MQ и WireMock: `e2e/e2e.py` (основной API) и `e2e/responder-e2e.py` (респондеры), только стандартная библиотека Python 3. Одна команда поднимает IBM MQ и WireMock в контейнерах, собирает сервис и гоняет оба набора: `./e2e/run.sh` (`DOCKER=podman` для podman, `KEEP=1` — оставить контейнеры). Скрипты читают `MQWB_URL` (по умолчанию `http://localhost:18080`), `MQWB_TOKEN` и `WIREMOCK_URL` (по умолчанию `http://localhost:8888`; сервис должен работать с тем же `--wiremock-url` — так его запускают `run.sh` и CI), убирают за собой и ожидают очереди `DEV.QUEUE.1..3`. В GitHub Actions они запускаются на каждом pull request'е и push'е в `main`; **Actions → e2e → Run workflow** повторяет их вручную.

**Участие.** Issues и pull request'ы приветствуются, на английском или русском. Пожалуйста, держите оба README синхронными. CI собирает проект, гоняет unit-тесты, собирает и запускает Docker-образ и прогоняет оба e2e-набора.

**Релизы.** Версия живёт в `gradle.properties` и через jar попадает в проверки здоровья и спецификацию OpenAPI. Запушьте тег `vX.Y.Z`: workflow релиза соберёт и протестирует эту версию, приложит `mq-workbench.jar` к релизу на GitHub и опубликует образ в `ghcr.io`.

**Структура проекта.** Пять пакетов в `me.waldemar.mqworkbench`, каждый зависит только от тех, что выше: `config` ← `mq` ← `codec` ← `responder` ← `http`.

```
app/src/main/java/me/waldemar/mqworkbench/
├── MqWorkbench.java            точка входа: конфигурация -> компоненты -> HTTP
├── config/                     настройки: CLI > окружение > .env, --help, версия
├── mq/                         IBM MQ, без HTTP
│   ├── MqConnectionFactory.java  соединения, таймаут подключения, понятные ошибки подключения
│   ├── ConnectionPool.java     повторное использование, проверка после простоя, общая ошибка, быстрый отказ
│   ├── MqService.java          browse, get (по MsgId или next, с ожиданием), put, purge, запрос-ответ
│   ├── QueueDirectory.java     список очередей (PCF) и атрибуты (MQINQ)
│   └── Messages.java …         кодек MQMessage: MQMD, цепочки RFH2/MQDLH, кодировки
├── codec/                      сообщение MQ <-> HTTP, общий для API и респондеров
│   ├── HttpCodec.java          заголовки X-MQ-* и тело в обе стороны
│   ├── DidYouMean.java         подсказки «Did you mean …?»
│   └── BadInput.java           ошибка клиента (400)
├── responder/                  листенеры с WireMock
│   ├── Responder.java          цикл MQ под syncpoint: вызов стаба, ответ, исход
│   ├── ResponderManager.java   создание, замена, остановка, проверки очереди и WireMock, предупреждения
│   ├── ResponderStore.java     файл респондеров
│   └── ResponderConfig.java …  конфигурация, статус, запись журнала
└── http/                       Javalin
    ├── HttpApp.java            сервер, OpenAPI/Swagger, маршруты, проверки здоровья
    ├── QueueRoutes.java        эндпоинты очередей
    ├── ResponderRoutes.java    эндпоинты респондеров
    ├── ErrorMapping.java       исключения и коды MQ -> HTTP-статус и код ошибки
    ├── ErrorCode.java          стабильные коды ошибок
    ├── ApiSecurity.java        токен API, защита от межсайтовых запросов
    ├── OpenApiDocs.java        тексты разделов, таблицы заголовков X-MQ-*, ограничения
    └── Params.java             строгие параметры запроса
app/src/test/java/…             unit-тесты, те же пакеты, MQ не нужен
e2e/                            run.sh, e2e.py, responder-e2e.py
Dockerfile, compose.yml         образ (собирается из исходников) и его запуск на стенде
```

## Лицензия

MIT — см. [LICENSE](LICENSE).
