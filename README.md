# mq-workbench

[![build](https://github.com/vilaabo/mq-workbench/actions/workflows/build.yml/badge.svg)](https://github.com/vilaabo/mq-workbench/actions/workflows/build.yml)
[![license](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**English** | [Русский](README.ru.md)

mq-workbench is a small service that puts an HTTP API in front of **IBM MQ**. QA engineers and developers use it from curl, Postman, Swagger UI or autotests, on any OS — instead of desktop tools such as RFHUtil — to:

- **work with queues**: look at messages, put a test message, wait for a reply, empty a queue;
- **stand in for an MQ integration**: a *responder* answers the requests of the system under test with WireMock stubs, so a test does not need the real neighbouring system.

One rule covers the whole API: **message body = HTTP body** (JSON, XML, binary — as is), **MQMD fields and message properties = `X-MQ-*` HTTP headers**.

## Two ways to use it

**1. You work with queues** — by hand or from an autotest:

```mermaid
flowchart LR
    you["You or an autotest<br>curl · Postman<br>Swagger UI"] -->|"REST API"| api["mq-workbench"]
    api -->|"browse · put · read · purge"| mq[("IBM MQ")]
```

**2. A responder stands in for an integration.** The system under test puts a request (1), the responder takes it (2) and asks a WireMock stub what to answer (3, 4), then puts that answer on the reply queue (5), and the system under test reads it (6) — as if the real integration had answered.

```mermaid
flowchart LR
    sut["System under test"] -->|"1. request"| mq[("IBM MQ")]
    mq -->|"2. request"| r["responder<br>in mq-workbench"]
    r -->|"3. POST /mq/CreateOrder"| wm["WireMock stub"]
    wm -->|"4. response"| r
    r -->|"5. reply"| mq
    mq -->|"6. reply"| sut
```

| I want to… | Call | How |
|---|---|---|
| see what is in a queue | `GET /queues/{queue}/messages` | [recipe 1](#1-look-into-a-queue) |
| put a message | `POST /queues/{queue}/messages` | [recipe 2](#2-put-a-message) |
| wait for a reply and take it | `DELETE /queues/{queue}/messages/next?correlationId=…&waitSeconds=30` | [recipe 1](#1-look-into-a-queue) |
| send a request and get its reply in one call | `POST /rpc?requestQueue=…&replyQueue=…` | [recipe 3](#3-request-and-reply-in-one-call) |
| replace an MQ integration with a stub | `PUT /responders/{name}` + WireMock mappings | [recipe 4](#4-a-responder-in-5-minutes) |
| empty a queue, remove a responder | `DELETE /queues/{queue}/messages`, `DELETE /responders/{name}` | [recipe 5](#5-clean-up) |

> [!WARNING]
> **Set `API_TOKEN` on any shared host.** Without it, anyone who can reach the HTTP port can read, put and **irreversibly purge** every queue the service's MQ user can access. Even with a token, every token holder has that power. This is a testing tool: never expose it to the internet, and point it at test queue managers only.

**Contents:** [Quick start](#quick-start) · [Everyday tasks](#everyday-tasks) · [When something goes wrong](#when-something-goes-wrong) · [Reference](#reference) · [Glossary](#glossary) · [Development](#development)

## Quick start

You need a queue manager and either **JDK 21** (to run the jar) or **Docker** (to run the image).

**On your laptop.** A throwaway queue manager — IBM MQ Advanced for Developers. `LICENSE=accept` means you accept IBM's licence for that image:

```bash
docker run -d --name mq -p 1414:1414 \
  -e LICENSE=accept -e MQ_QMGR_NAME=QM1 -e MQ_APP_PASSWORD=passw0rd \
  icr.io/ibm-messaging/mq:latest          # Apple Silicon: add --platform linux/amd64
```

It starts in about a minute and has the channel `DEV.APP.SVRCONN`, the user `app` and the queues `DEV.QUEUE.1`, `DEV.QUEUE.2`, `DEV.QUEUE.3`.

Then the service. Download `mq-workbench.jar` from [Releases](https://github.com/vilaabo/mq-workbench/releases), or build it with `./gradlew shadowJar` (→ `app/build/libs/mq-workbench.jar`):

```bash
java -jar mq-workbench.jar --host=localhost --port=1414 \
  --channel=DEV.APP.SVRCONN --qmgr=QM1 --user=app --password=passw0rd
```

Check it: `curl http://localhost:8080/health/ready` answers `200` once the queue manager is reachable. Open **http://localhost:8080/swagger** (or just http://localhost:8080/) to try every call in the browser. `java -jar mq-workbench.jar --help` lists all options.

`Cannot start: port 8080 is already in use` means another copy (or another program) holds the port: stop it, or start with `--api-port=8081` (`API_PORT`).

**On a shared stand.** [compose.yml](compose.yml) runs the service next to an existing queue manager and WireMock:

```bash
cp .env.example .env    # MQ_HOST, MQ_PORT, MQ_CHANNEL, MQ_QMGR, MQ_USER/MQ_PASSWORD, WIREMOCK_URL, API_TOKEN
docker compose up -d --build
```

- The image is built from source, so the stand needs no JDK. Release images: `ghcr.io/vilaabo/mq-workbench:<version>` (also `:<major>.<minor>` and `:latest`).
- `WIREMOCK_URL` is the stand's WireMock: responders created without `wiremockUrl` call it, so request bodies need no address.
- Inside the container `localhost` is the container itself: `MQ_HOST`, `WIREMOCK_URL` and a responder's own `wiremockUrl` must be reachable from it (on Docker Desktop the host machine is `host.docker.internal`).
- Responders are saved to `/data/responders.json` on the `responders` volume and survive re-creating the container; with plain `docker run`, mount a volume on `/data`.
- `MQWB_PORT` in `.env` changes the published port (default `8080`); extra JVM options go to `JAVA_TOOL_OPTIONS`.
- The container health check calls `/health/live`. On `docker stop`, responders put the message they were processing back on the queue; `stop_grace_period: 30s` leaves time for that.

All settings: [Configuration](#configuration).

## Everyday tasks

Every example is a copy-paste `curl -i` (`-i` shows the response headers, where the message metadata is). Set two variables first:

```bash
MQWB=http://localhost:8080                 # where mq-workbench runs
AUTH="Authorization: Bearer $API_TOKEN"    # the stand's token; harmless when the service has no token
```

`DEV.QUEUE.1..3` exist on the developer image from Quick start. `APP.REQUEST.Q` and `APP.REPLY.Q` stand for your integration's queues; on the developer image use `DEV.QUEUE.2` and `DEV.QUEUE.3` instead.

### 1. Look into a queue

Browse — the messages stay on the queue:

```bash
curl -i -H "$AUTH" "$MQWB/queues/DEV.QUEUE.1/messages?limit=50"
```

The answer is JSON: per message the MQMD fields, `properties` and the first 2000 characters of the body (`bodyPreview`). If `moreAvailable` is `true`, get the next page with `after=<nextAfter>`:

```bash
curl -i -H "$AUTH" "$MQWB/queues/DEV.QUEUE.1/messages?limit=50&after=414D5120514D3120202020202020202067F3A55E01230040"
```

To find messages by a property or by text, filter the JSON, e.g. with jq: `curl -s -H "$AUTH" "$MQWB/queues/DEV.QUEUE.1/messages" | jq '.messages[] | select(.properties.operation == "CreateOrder")'`. The service itself filters only by CorrelId (`correlationId=`).

Read one message (it stays on the queue). The body comes as the response body, the metadata as `X-MQ-*` response headers. Use the MsgId from the browse, or `next` for the first message:

```bash
curl -i -H "$AUTH" "$MQWB/queues/DEV.QUEUE.1/messages/414D5120514D3120202020202020202067F3A55E01230040"
```

Take the reply to your request off the queue, waiting up to 30 s for it to arrive — the usual step in an autotest after putting a request:

```bash
curl -i -X DELETE -H "$AUTH" "$MQWB/queues/APP.REPLY.Q/messages/next?correlationId=414D5120514D3120202020202020202067F3A55E01230040&waitSeconds=30"
```

`404` with `code: NO_MESSAGE` means nothing matching arrived in time. Ids can be copied with the JMS `ID:` prefix (`ID:414D51…`).

*Swagger UI:* `GET /queues/{queue}/messages` (browse), `GET` or `DELETE /queues/{queue}/messages/{messageId}` (read or take one) → **Try it out** → **Execute**.

### 2. Put a message

```bash
curl -i -X POST -H "$AUTH" "$MQWB/queues/DEV.QUEUE.1/messages" \
  -H 'Content-Type: application/json' \
  -H 'X-MQ-Properties: {"operation":"CreateOrder","channel":"web"}' \
  -H 'X-MQ-Message-Type: REQUEST' \
  -H 'X-MQ-Reply-To-Queue: DEV.QUEUE.2' \
  -H 'X-MQ-Expiry: 5m' \
  -d '{"orderId": 42}'
```

The answer is `201` with `{"queue","messageId","correlationId"}`.

- **Properties:** all at once in `X-MQ-Properties` (JSON, names keep their case), or one per header: `X-MQ-Usr-operation: CreateOrder`.
- **MQMD:** `X-MQ-Message-Type`, `X-MQ-Reply-To-Queue`, `X-MQ-Correlation-Id`, `X-MQ-Priority`, `X-MQ-Persistence` (`PERSISTENT`), `X-MQ-Expiry` (`30s`, `5m`), `X-MQ-Character-Set`… — the full list is in [Message headers](#message-headers).
- **Binary body:** `Content-Type: application/octet-stream` (or `X-MQ-Format: NONE`) puts the bytes untouched.
- **Copy a message:** the headers of a read message can be sent back as they are; read-only ones such as `X-MQ-Put-DateTime` are ignored.
- A typo in a header name is a `400` with a hint: `Unknown header X-MQ-ReplyToQ. Did you mean X-MQ-Reply-To-Queue?`

*Swagger UI:* `POST /queues/{queue}/messages` → **Try it out** → fill in the queue, the body and the `X-MQ-*` fields you need.

### 3. Request and reply in one call

For an integration that reads requests from one queue and answers into another. The service puts the request (with `ReplyToQ` = `replyQueue`, type `REQUEST`) and waits for the reply whose CorrelId equals the request's MsgId:

```bash
curl -i -X POST -H "$AUTH" "$MQWB/rpc?requestQueue=APP.REQUEST.Q&replyQueue=APP.REPLY.Q&timeoutSeconds=30" \
  -H 'Content-Type: application/json' \
  -H 'X-MQ-Properties: {"operation":"CreateOrder"}' \
  -d '{"customer":"ACME","amount":150300}'
```

- `200`: the reply, exactly like reading a message, plus `X-MQ-Request-Message-Id`.
- `504` with `code: RPC_TIMEOUT`: no reply in time. The request is already on the queue; collect a late reply with recipe 1, using the `X-MQ-Correlation-Id` of the answer as `correlationId`.
- The integration copies the request's CorrelId to the reply instead? Add `correlation=corrId` and an `X-MQ-Correlation-Id` header.

*Swagger UI:* `POST /rpc` → **Try it out**.

### 4. A responder in 5 minutes

A responder listens on a queue and answers every request with what a WireMock stub returns. The stub is chosen by URL: `POST {wiremockUrl}/mq/{operation}`, where `{operation}` is the value of the request's `operation` property.

**Step 1 — start WireMock** (skip if your stand has one):

```bash
docker run -d --name wiremock -p 8888:8080 wiremock/wiremock:3.13.2
```

Start mq-workbench with `--wiremock-url=http://localhost:8888` (or `WIREMOCK_URL`), so that responders call this WireMock without naming it; on a stand it is usually set already.

**Step 2 — add two stubs.** The first answers `CreateOrder` requests whose `channel` property is `web` and whose body has a `customer`; it returns a JSON body and sets the reply property `status`. The second answers `CancelOrder` with `204`: the responder takes the request and **stays silent**, which is how you test the timeout handling of the system under test.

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

**Step 3 — create the responder.** `PUT` creates it or, if it already runs with this configuration, changes nothing — so test setup can call it on every run:

```bash
curl -i -X PUT -H "$AUTH" "$MQWB/responders/orders-stub" -H 'Content-Type: application/json' -d '{
  "requestQueue": "APP.REQUEST.Q",
  "replyQueue": "APP.REPLY.Q",
  "description": "Order service stub for the checkout tests",
  "owner": "team-checkout"
}'
```

The body has no `wiremockUrl`: the responder calls the service's WireMock (`WIREMOCK_URL`), and `GET` shows that address. Add `"wiremockUrl": "http://…"` to use another one — a second WireMock, your laptop while debugging — or when the service runs without `WIREMOCK_URL`.

`201` means created. If the answer has `warnings`, the responder runs anyway, but something needs a look: the queue could not be checked right now, another responder listens on the same queue, or WireMock did not answer.

**Step 4 — send a request** the way the system under test would (here with `/rpc`, which also waits for the reply):

```bash
curl -i -X POST -H "$AUTH" "$MQWB/rpc?requestQueue=APP.REQUEST.Q&replyQueue=APP.REPLY.Q" \
  -H 'Content-Type: application/json' \
  -H 'X-MQ-Properties: {"operation":"CreateOrder","channel":"web"}' \
  -d '{"customer":"ACME","amount":150300}'
```

The answer is the reply the responder put: body `{"orderId":42,"status":"ACCEPTED"}`, headers `X-MQ-Message-Type: REPLY`, `X-MQ-Usr-status: ACCEPTED` and `X-MQ-Correlation-Id` equal to the request's MsgId. With `"operation":"CancelOrder"` the same call ends in `504` after `timeoutSeconds`: the stub chose silence.

**Step 5 — see what happened.** The journal keeps the last 200 deliveries, newest first:

```bash
curl -i -H "$AUTH" "$MQWB/responders/orders-stub/journal?limit=5"
```

```jsonc
// shortened
[ {
  "seq": 1, "outcome": "REPLIED", "attempt": 1, "operation": "CreateOrder",
  "request": { "messageId": "414D5120514D31…", "properties": { "operation": "CreateOrder", "channel": "web" },
               "bodyPreview": "{\"customer\":\"ACME\",\"amount\":150300}" },
  "stub":    { "url": "http://localhost:8888/mq/CreateOrder", "status": 200, "durationMs": 9 },
  "reply":   { "queue": "APP.REPLY.Q", "messageType": "REPLY", "properties": { "status": "ACCEPTED" },
               "bodyPreview": "{\"orderId\":42,\"status\":\"ACCEPTED\"}" }
} ]
```

Filters narrow it down: `?outcome=STUB_ERROR,GAVE_UP` (problems only), `?messageId=<X-MQ-Request-Message-Id>` (one request), `?correlationId=…`. If no stub matched, the entry is a `STUB_ERROR` and `stub.bodyPreview` holds WireMock's near-miss report: the closest stub and what differed. More in [Debugging a responder](#debugging-a-responder).

What the stub can do — the contract in short:

- **It receives** the message exactly as `GET /queues/{queue}/messages/{messageId}` returns it: the body (text in UTF-8, so body matchers work whatever the CCSID) and the `X-MQ-*` headers (`X-MQ-Usr-<name>` per property, `X-MQ-Properties`, `X-MQ-Message-Id`, …), plus `X-MQ-Operation` and `X-MQ-Queue`. Match on URL, headers or body.
- **It answers** like a `POST /queues/{queue}/messages`: the response body becomes the reply body; `X-MQ-*` response headers set reply properties and anything else a put accepts (format, CCSID, priority, expiry…). Property names keep the case the stub sends: `X-MQ-Usr-orderStatus` sets `orderStatus`. `X-MQ-Correlation-Id` or `X-MQ-Message-Type` from the stub override the defaults, for negative scenarios.
- **`204` = no reply.** Any other non-2xx status drops the request without a reply (`STUB_ERROR`). Delays, templates and scenarios come from WireMock itself (`fixedDelayMilliseconds`, response templating, stateful scenarios).

*Swagger UI:* section **responders** → `PUT /responders/{name}`, then `GET /responders/{name}/journal`. A WireMock running with its UI image (`holomekc/wiremock-gui`) lets you edit stubs in the browser at `/__admin/webapp`.

### 5. Clean up

Empty a queue — **irreversible**. Purge takes no parameters at all: anything after `?` is refused with `400` and nothing is deleted (`DELETE .../messages?correlationId=…` is almost always a forgotten `/next`).

```bash
curl -i -X DELETE -H "$AUTH" "$MQWB/queues/DEV.QUEUE.1/messages"
```

Zero a responder's counters and journal (handy at the start of a test), or remove it — it puts the message it was processing back on the queue:

```bash
curl -i -X POST   -H "$AUTH" "$MQWB/responders/orders-stub/reset"
curl -i -X DELETE -H "$AUTH" "$MQWB/responders/orders-stub"
```

*Swagger UI:* `DELETE /queues/{queue}/messages`, `POST /responders/{name}/reset`, `DELETE /responders/{name}`.

## When something goes wrong

### Error answers

Every error is JSON with a stable `code` — check it in scripts instead of the text:

```json
{ "error": "Bad request", "code": "UNKNOWN_PARAMETER",
  "details": "Unknown query parameter 'wait'. Allowed: correlationId, waitSeconds, raw. Did you mean waitSeconds?",
  "mqCompletionCode": null, "mqReasonCode": null, "cause": null }
```

For MQ errors `details` is the MQ reason name (`MQRC_UNKNOWN_OBJECT_NAME`), `mqReasonCode` its number, and `cause` explains it when the service knows more.

| `code` | HTTP | What happened | What to do |
|---|---|---|---|
| `INVALID_PARAMETER` | 400 | A wrong value: parameter, `X-MQ-*` header, responder field, body that is not valid text in its charset or does not fit the CCSID, an all-zero MsgId/CorrelId | Read `details` |
| `UNKNOWN_PARAMETER` | 400 | A query parameter, `X-MQ-*` header or responder field the operation does not know — usually a typo | `details` suggests the right name |
| `MQ_REJECTED` | 400 | MQ refused the request: `REQUEST` without a reply queue (2027), another MQMD field (2013, 2026, 2029, 2047, 2050, 2110, 2111), wrong queue type (2043, 2045, 2068), bad header (2142), invalid name (2152) | Fix the request |
| `UNAUTHORIZED` | 401 | No token or a wrong one | Send `Authorization: Bearer <token>`; in Swagger UI paste the token without the word `Bearer` |
| `CROSS_ORIGIN_REJECTED` | 403 | Service without a token: a browser page of another site tried to change something | Use curl/Postman/Swagger UI of this service, or set `API_TOKEN` |
| `MQ_NOT_AUTHORIZED` | 403 | The service's MQ user may not use this queue (2035, 2063), or may not run `GET /queues` | Ask the MQ administrator |
| `NOT_FOUND` | 404 | No such address | `details` suggests one: `/queue/Q` → `/queues/Q` |
| `QUEUE_NOT_FOUND` | 404 | No such queue (2085), alias without its base queue (2082), unknown remote queue manager (2087) | Check the name |
| `NO_MESSAGE` | 404 | No matching message (within `waitSeconds`) | Wait longer; check `correlationId` |
| `CURSOR_NOT_FOUND` | 404 | Browse: the `after` message is gone | Browse again from the start |
| `RESPONDER_NOT_FOUND` | 404 | No responder with this name | `GET /responders` |
| `METHOD_NOT_ALLOWED` | 405 | The address exists, the method does not | See the `Allow` header |
| `RESPONDER_EXISTS` | 409, 412 | The name is taken (deprecated `POST /responders`; `PUT` with `If-None-Match: *`) | Another name, or `PUT` without `If-None-Match` |
| `RESPONDER_STOPPING` | 409 | The previous responder with this name is still stopping | Repeat in a few seconds |
| `QUEUE_UNAVAILABLE` | 409 | The queue is open exclusively (2042) or get/put inhibited (2016, 2051) | Ask who holds it |
| `QUEUE_FULL` | 409 | The queue is at its maximum depth (2053) | Consume or purge |
| `MESSAGE_TOO_BIG` | 413 | Bigger than the queue, channel or queue manager allows (2030, 2031, 2218), or than 32 MB | Smaller message |
| `MQ_ERROR` | 500 | Any other MQ reason code | `details`, `mqReasonCode` |
| `INTERNAL` | 500 | Unexpected error in the service | The service log |
| `QMGR_UNAVAILABLE` | 502 | The queue manager cannot be reached or refused the connection (2009, 2035 at connect, 2058, 2059, 2161, 2162, 2202, 2537, 2538, 2540) | `cause` says what to check — see below |
| `COMMAND_SERVER_UNAVAILABLE` | 502 | `GET /queues`: the command server of the queue manager did not answer | Ask the MQ administrator |
| `RPC_TIMEOUT` | 504 | `/rpc`: no reply within `timeoutSeconds` | The request is on the queue; see [recipe 3](#3-request-and-reply-in-one-call) |

**The queue manager is unreachable.** Calls answer within 10 s (`MQ_CONNECT_TIMEOUT`, 1–300) with `502`, `error: "Queue manager unavailable"`, `code: QMGR_UNAVAILABLE` and a plain `cause`: no answer within 10 s (wrong address or a firewall), nothing listening on the port, the host name does not resolve, the listener belongs to another queue manager, no such channel, the channel is stopped or full, the queue manager rejected the service's credentials. This is a problem of the service's settings or of MQ, not of your request. Calls made at the same moment share one connection attempt instead of waiting in line, and for 5 s after a failure calls fail at once; `/health/ready` always really tries. At start the service checks the connection in the background and logs the result.

### Debugging a responder

Look at `GET /responders/{name}` (`state`, counters, `lastError`) and at the journal.

| You see | Likely cause | What to do |
|---|---|---|
| `warnings` in the `PUT` answer | The queue could not be checked now, another responder listens on the same `requestQueue`, or WireMock did not answer `GET /__admin/health` within 2 s | The responder is created anyway. Fix what the warning names; two responders on one queue share its messages |
| `state: STARTING` | Just created, connecting | Wait a moment |
| `state: RECONNECTING` | The queue manager is unreachable or the queue cannot be opened | Read `lastError`; it reconnects by itself (pause grows up to 30 s) |
| `state: STUB_UNAVAILABLE`, outcome `STUB_UNAVAILABLE`, `retried` grows | WireMock does not answer at `wiremockUrl` (in Docker, `localhost` is the container) | Start WireMock or fix `wiremockUrl`; requests wait in the queue, nothing is lost |
| `received` stays 0 | Requests go to another queue or queue manager, or someone else takes them first | Browse `requestQueue`; check `GET /responders` for a second listener |
| outcome `STUB_ERROR`, `stub.status: 404` | No stub matched: URL `/mq/{operation}`, header or body matcher | `lastError` names the closest stub (or says WireMock has no stubs); the full near-miss report is in `stub.bodyPreview`; `operation: "unknown"` means the request has no `operation` property |
| outcome `STUB_ERROR`, other status or "Unusable stub response" | The stub answered 4xx/5xx, or an invalid `X-MQ-*` value | Fix the mapping; see `error` |
| outcome `NO_REPLY_QUEUE` | The request has no `ReplyToQ` and the responder no `replyQueue` | Set `replyQueue` |
| outcome `RETRYING`, then `GAVE_UP` | The stub was slower than `wiremockTimeoutSeconds`, or the reply could not be put (missing or full reply queue, no permission) | Read `error`; after 3 attempts the request is dropped |
| outcome `RETURNED_TO_QUEUE` | The responder was stopped or replaced, or lost the MQ connection mid-message | Nothing: the request is processed again |
| outcome `REPLIED`, but the system under test sees no reply | The reply went elsewhere: the request's `ReplyToQ` wins over `replyQueue`; or the CorrelId is not the one expected | Compare `reply.queue` and `reply.correlationId`; set `useRequestReplyToQueue: false` or `correlation` |
| outcome `SILENCED` | The stub answered `204` on purpose | — |
| `state: STOPPING` | `DELETE` is still finishing | It disappears on its own; a `PUT` meanwhile gets `409 RESPONDER_STOPPING` |
| `state: STOPPED` | Final status returned by `DELETE` | — |

Delivery is safe: a request is taken under syncpoint and committed together with its reply, so a message is never lost — it is either answered, deliberately dropped (and recorded in the journal), or back on the queue.

## Reference

### API

Interactive docs: **`/swagger`** (the tab title names the queue manager, so several stands are not mixed up). Spec: **`/openapi.json`** (OpenAPI 3.1, with limits, defaults, patterns and enums). In Postman: **Import → Link →** `http://<host>:8080/openapi.json`.

**18 operations:**

| Section | Operations |
|---|---|
| **queues** | `GET /queues` · `GET /queues/{queue}` · `GET` / `POST` / `DELETE /queues/{queue}/messages` (browse / put / purge) · `GET` / `DELETE /queues/{queue}/messages/{messageId}` (read / take one; `next` = the first one) · `POST /rpc` |
| **responders** | `PUT` / `GET` / `DELETE /responders/{name}` · `GET /responders` · `GET /responders/{name}/journal` · `POST /responders/{name}/reset` · `POST /responders` (deprecated) |
| **service** | `GET /health/live` · `GET /health/ready` · `GET /health` (deprecated) |

- **Versioning:** within a major version there are no breaking changes; new fields, error codes and parameters may be added, so clients should ignore what they do not know.
- **Deprecated operations** are listed last in Swagger UI and answer with `Deprecation` (RFC 9745) and `Link: <…>; rel="successor-version"` headers: use `PUT /responders/{name}` instead of `POST /responders`, `/health/ready` instead of `/health`.
- **Strict input:** an unknown query parameter, an unknown `X-MQ-*` request header (put and `/rpc`) or an unknown responder field is a `400 UNKNOWN_PARAMETER` with a "Did you mean …?" hint, so a typo cannot be silently ignored. Header names are not case-sensitive.
- Unknown address: `404 NOT_FOUND` in JSON; wrong method: `405` with `Allow`; `GET /` redirects to `/swagger`.
- On write operations Swagger UI prefills neither the queue name nor `X-MQ-*` headers, so "Try it out" cannot purge or put into a sample queue by accident.

### Message headers

Accepted by `POST /queues/{queue}/messages` and `POST /rpc`:

| Header | Value | Default |
|---|---|---|
| `X-MQ-Message-Type` | `DATAGRAM`, `REQUEST`, `REPLY`, `REPORT` or a number | `DATAGRAM` (`/rpc`: `REQUEST`) |
| `X-MQ-Format` | body format, up to 8 characters; `NONE` = binary | `MQSTR` |
| `X-MQ-Character-Set` | body CCSID | `1208` (UTF-8) |
| `X-MQ-Encoding` | MQMD Encoding | native |
| `X-MQ-Message-Id` / `X-MQ-Correlation-Id` | hex, up to 48 characters (24 bytes); `ID:` prefix accepted | generated by MQ / none |
| `X-MQ-Reply-To-Queue` / `X-MQ-Reply-To-Queue-Manager` | name, up to 48 characters | empty (`/rpc`: `replyQueue`) |
| `X-MQ-Priority` | `0`–`9` | queue default |
| `X-MQ-Persistence` | `NOT_PERSISTENT` (`0`), `PERSISTENT` (`1`), `AS_Q_DEF` (`2`) | queue default |
| `X-MQ-Expiry` | `30s`, `5m`, `1h`, `500ms` (multiples of 100 ms), or tenths of a second as in MQMD (`300` = 30 s); `-1` or `unlimited` | unlimited |
| `X-MQ-Usr-<name>` | one property of the `usr` folder | — |
| `X-MQ-Prop-<folder.name>` | one property of another RFH2 folder | — |
| `X-MQ-Properties` | all properties as one JSON object: `{"operation":"CreateOrder"}` | — |
| `X-MQ-Encoded-Headers` | which header values are URL-encoded (as reading returns them) | — |

Headers that only appear in responses (`X-MQ-Mqmd-Format`, `X-MQ-Put-DateTime`, `X-MQ-User-Id`, `X-MQ-Put-Appl-Name`, `X-MQ-Request-Message-Id`, …) are silently ignored on put, so the headers of a read message can be sent back as they are. `X-MQ-Usr-*` and `X-MQ-Prop-*` take any name.

Returned when reading a message (`GET`/`DELETE …/messages/{messageId}`, `/rpc`) — the same names, so copying them reproduces the message:

```
X-MQ-Message-Id, X-MQ-Correlation-Id, X-MQ-Message-Type, X-MQ-Format (body format),
X-MQ-Mqmd-Format, X-MQ-Character-Set, X-MQ-Encoding, X-MQ-Priority, X-MQ-Persistence,
X-MQ-Expiry, X-MQ-Put-DateTime, X-MQ-Reply-To-Queue, X-MQ-Reply-To-Queue-Manager,
X-MQ-User-Id, X-MQ-Put-Appl-Name,
X-MQ-Usr-<name>          one per usr-folder property
X-MQ-Prop-<folder.name>  one per property of another folder (jms.*, mcd.*, dlh.*)
X-MQ-Properties          all properties as one JSON object, names case-exact
X-MQ-Encoded-Headers     which header values are URL-encoded (non-ASCII)
X-MQ-Properties-Omitted  present when properties did not fit the header budget
```

**Message body.**

- Put: text (JSON, XML, plain) is converted from the request charset into `X-MQ-Character-Set`. Strictly: text that is not valid in its declared charset, an unknown CCSID or characters the CCSID cannot hold give `400`, never a silently mangled message. `application/octet-stream` or `X-MQ-Format: NONE` puts the bytes untouched. Without `X-MQ-Reply-To-Queue`, MQ itself refuses `X-MQ-Message-Type: REQUEST` (`400`, `MQRC_MISSING_REPLY_TO_Q`).
- Read: text comes in UTF-8 with a guessed `Content-Type` (JSON, XML or plain). Binary bodies — and any body that does not decode exactly in its CCSID, so no byte is replaced — come as `application/octet-stream`; `raw=true` always gives the stored bytes. Message bodies are served with `Content-Security-Policy: sandbox` and `X-Content-Type-Options: nosniff`, so a message opened in a browser cannot run scripts against the API.

### Message properties (RFH2)

- **Reading.** Properties set by JMS, by IIB/ACE or carried as a physical RFH2 header are all shown the same way. `usr` folder fields keep their own names (`operation`), fields of other folders get the folder prefix (`jms.Dst`). RFH2 and dead-letter (MQDLH) headers are unwrapped: body format, CCSID and encoding come from them, the body is served without them, and a dead-letter message shows the reason as `dlh.Reason`.
- **Writing.** `X-MQ-Usr-<name>`, `X-MQ-Prop-<folder.name>` and `X-MQ-Properties` all add to the same set; on a conflict `X-MQ-Properties` wins — also over a per-property header whose name differs only in case. Dotted keys go into their own folders, so a replayed message keeps its folder layout. `dlh.*` keys are ignored on write.
- **Case.** MQ property names are case-sensitive (`operation` ≠ `Operation`), HTTP header names are not, and some clients change them (Python's `urllib` sends `X-Mq-Usr-Operation`). Postman and curl keep the case. When case matters, use `X-MQ-Properties`: JSON in a header **value** is never changed.
- **Non-ASCII.** Non-ASCII values in response headers are URL-encoded and listed in `X-MQ-Encoded-Headers`; put accepts the same header and decodes them. A property whose name cannot be a header name (Cyrillic, spaces) is only in `X-MQ-Properties`. If the properties do not fit into the headers, `X-MQ-Properties-Omitted` says so; the browse JSON always has them all.

### Reading messages

**Browse** `GET /queues/{queue}/messages` returns `queue`, `depth`, `returned`, `moreAvailable`, `nextAfter` and `messages[]` with the MQMD fields, `properties`, `bodyLength` and `bodyPreview` (first 2000 characters of text; `null` for binary).

| Parameter | Meaning |
|---|---|
| `limit` | 1–1000, default 200 |
| `after` | `nextAfter` of the previous page; `404 CURSOR_NOT_FOUND` if that message is gone |
| `correlationId` | only messages with this CorrelId; MQ does the matching, so it stays fast on deep queues |

- Browse reads only the first 32 KB of each message, so listing large messages stays fast; `bodyTruncated` says when that happened, `bodyLength` is always the full length.
- Two format fields: `mqmdFormat` is the format on the wire (`MQHRF2` with an RFH2, `MQDEAD` on a dead-letter queue, header `X-MQ-Mqmd-Format`); `bodyFormat` is the format of the body itself, e.g. `MQSTR` (header `X-MQ-Format`).
- Order is whatever MQ delivers: with the default `MSGDLVSQ(PRIORITY)` higher priority first, not the order of putting. Browsing works through an alias; `depth` is then `null`.

**One message** `GET` (stays on the queue) or `DELETE` (taken off; the response is the message, so nothing is lost) `/queues/{queue}/messages/{messageId}`. `{messageId}` is a MsgId in hex (`ID:` prefix accepted) or `next` for the first message.

| Parameter | Meaning |
|---|---|
| `correlationId` | only a message with this CorrelId |
| `waitSeconds` | wait up to this long for a matching message, 0–300, default 0 |
| `raw` | `true` — the stored bytes as `application/octet-stream`, no conversion |

An all-zero MsgId or CorrelId (in the path, `correlationId`, `after`, or `/rpc` with `correlation=corrId`) is a `400`: MQ treats it as "any message", so it cannot select one.

### Request-reply: `POST /rpc`

| Parameter | Meaning |
|---|---|
| `requestQueue`, `replyQueue` | required |
| `timeoutSeconds` | 1–300, default 30 |
| `correlation` | `msgId` (default, the MQ convention: reply CorrelId = request MsgId) or `corrId` (reply CorrelId = request CorrelId; needs `X-MQ-Correlation-Id` and sends the request with `MQRO_PASS_CORREL_ID`) |
| `raw` | as for one message |

Body and `X-MQ-*` headers are exactly as for put; `ReplyToQ` defaults to `replyQueue` and the type to `REQUEST`. The reply queue is opened before the request is put, so a typo in it fails the call without sending anything. On `504` the request MsgId is in `X-MQ-Request-Message-Id` and the awaited CorrelId in `X-MQ-Correlation-Id`.

### Purge: `DELETE /queues/{queue}/messages`

Bodies are not transferred, so tens of thousands of messages go in seconds. The answer is `{"queue","purged","remaining"}`; `remaining` counts what was put during the purge. Through an alias the depth is unknown: the purge stops when the queue is empty or after 100 000 messages, and `remaining` is `null`. Any query parameter is a `400` and nothing is deleted.

### Queues: `GET /queues`, `GET /queues/{queue}`

`GET /queues/{queue}` gives `type` (`LOCAL`, `ALIAS`, `REMOTE`, `MODEL`), `description`, `depth`, `maxDepth`, `maxMessageLength`, `openInputCount`, `openOutputCount`, `getInhibited`, `putInhibited`, and for an alias or remote queue its `target` (and `targetQueueManager`). Fields that do not apply are `null`; it needs only inquire permission on the queue.

`GET /queues?name=DEV.*` lists queues sorted by name, in the same shape; `SYSTEM.*` only with `includeSystem=true`. It uses the PCF command `MQCMD_INQUIRE_Q`, which needs more than queue access — without it the answer is `403` (every other endpoint still works). Permissions checked on `icr.io/ibm-messaging/mq` (replace `app` and `DEV.**` with your user and queues):

```
SET AUTHREC OBJTYPE(QMGR) PRINCIPAL('app') AUTHADD(DSP)
SET AUTHREC PROFILE('SYSTEM.ADMIN.COMMAND.QUEUE') OBJTYPE(QUEUE) PRINCIPAL('app') AUTHADD(PUT,INQ,DSP)
SET AUTHREC PROFILE('SYSTEM.DEFAULT.MODEL.QUEUE') OBJTYPE(QUEUE) PRINCIPAL('app') AUTHADD(GET,INQ,DSP)
SET AUTHREC PROFILE('DEV.**') OBJTYPE(QUEUE) PRINCIPAL('app') AUTHADD(DSP)
```

Queues the user may not display are left out by the queue manager. MQ applies the most specific profile: a `DEV.**` record without `DSP` hides `DEV.QUEUE.1` even if `**` grants it.

### Responders

**Configuration** (`PUT /responders/{name}` body; the output of `GET /responders/{name}` can be sent back as is):

| Field | Required | Default | Meaning |
|---|---|---|---|
| `requestQueue` | yes | — | Queue to listen on |
| `wiremockUrl` | no, if `WIREMOCK_URL` is set | `WIREMOCK_URL` | WireMock base URL, scheme and host required. Overrides the service's `WIREMOCK_URL`; `GET` shows the address actually called, and sending it back changes nothing |
| `replyQueue` | no | — | Reply queue when the request has no `ReplyToQ` |
| `useRequestReplyToQueue` | no | `true` | Prefer the request's `ReplyToQ` (with `ReplyToQMgr`) over `replyQueue` |
| `pathTemplate` | no | `/mq/{operation}` | Stub path; `{operation}` and `{queue}` (= `requestQueue`) are substituted. Any other `{…}` or an invalid path is a `400` at once |
| `operationProperty` | no | `operation` | Which property selects the stub; a request without it goes to `/mq/unknown` |
| `correlation` | no | `auto` | `auto` honours the request's MQMD Report flags (like MQReply in IIB/ACE); `msgId`: reply CorrelId = request MsgId; `corrId`: = request CorrelId. Any letter case |
| `wiremockTimeoutSeconds` | no | `10` | Timeout of the stub call, 1–120 |
| `description` | no | — | For people: what it stands in for, up to 500 characters |
| `owner` | no | — | Who set it up, whom to ask; up to 100 characters |
| `name` | only in `POST` | — | Latin letters, digits, `.`, `_`, `-`, up to 64 characters; `PUT` takes it from the URL |

**Creating and changing.**

- `PUT` creates (`201`) or replaces (`200`); the same configuration changes nothing, the listener keeps its counters and journal. On replacement the old listener stops first; its message in progress returns to the queue.
- `PUT` with `If-None-Match: *` creates only: if the name is taken, `412 RESPONDER_EXISTS` and nothing changes. The deprecated `POST /responders` (with `name` in the body) does the same with `409`.
- `requestQueue` is checked at once: a typo, a missing permission or a queue that cannot be read is refused (`404` / `403` / `400`). If the queue manager is down, the responder is created anyway and connects later.
- The `PUT`/`POST` answer may carry `warnings` (see [Debugging a responder](#debugging-a-responder)); `GET` never does.

**Managing.**

| Call | What it does |
|---|---|
| `GET /responders` | All responders with configuration, state and counters, by name |
| `GET /responders/{name}` | One responder |
| `GET /responders/{name}/journal` | Last deliveries, newest first; `limit` 1–200 (default 50), filters `messageId`, `correlationId`, `outcome` (comma-separated) |
| `POST /responders/{name}/reset` | Zero the counters, clear `lastError` and the journal; the listener keeps running |
| `DELETE /responders/{name}` | Stop and remove, waiting up to 10 s. `200`: stopped, the name is free; `202`: still finishing — listed as `STOPPING`, keeps the name and disappears on its own |

**Counters:** `received` (a retried message counts once), `replied`, `silenced` (stub answered `204`), `retried`, `errors` (dropped without a reply), plus `lastError`, `lastActivityAt`, `startedAt`.

**Journal entry:** `seq` (grows over the responder's life; a gap means older entries left the journal or were reset), `at`, `outcome`, `attempt`, `operation`, `request` (ids, type, reply-to, properties, body preview), `stub` (URL, status, duration, response preview), `reply` (queue, ids, `messageType`, `properties`, `bodyLength`, `bodyPreview`) and `error`.

**Outcomes:** `REPLIED` — reply put; `SILENCED` — the stub answered `204`, no reply; `STUB_ERROR` — the stub answered non-2xx or something unusable, request dropped; `NO_REPLY_QUEUE` — nowhere to reply, dropped; `RETRYING` — temporary failure, back on the queue for another attempt; `STUB_UNAVAILABLE` — WireMock unreachable, the request waits in the queue; `GAVE_UP` — dropped after the 3rd attempt; `RETURNED_TO_QUEUE` — the responder stopped or lost its MQ connection mid-message. What to do about each: [Debugging a responder](#debugging-a-responder).

**Persistence.** With `RESPONDERS_FILE` (`--responders`) every change made through the API is written to that JSON file, and its responders start with the service — on a shared stand they survive restarts. A responder without `wiremockUrl` is saved without it: after `WIREMOCK_URL` changes and the service restarts, it calls the new WireMock. If the service starts without `WIREMOCK_URL` while the file holds such responders, it refuses to start and names them; the file is not changed. A broken entry is skipped and logged, and the original file is kept as `<file>.<timestamp>.bak`. Without the file, responders live in memory only. Either way they survive queue manager restarts (automatic reconnect).

### Configuration

Sources in priority order: command line → environment variables → a `.env` file in the working directory (see [.env.example](.env.example)). `--help` prints this list.

| CLI | Env var | Default | Meaning |
|---|---|---|---|
| `--host` | `MQ_HOST` | required | Queue manager host |
| `--port` | `MQ_PORT` | required | Listener port, e.g. 1414 |
| `--channel` | `MQ_CHANNEL` | required | Server-connection channel, e.g. `DEV.APP.SVRCONN` |
| `--qmgr` | `MQ_QMGR` | required | Queue manager name |
| `--user` | `MQ_USER` | — | MQ user; enables MQCSP authentication |
| `--password` | `MQ_PASSWORD` | — | Its password |
| `--connect-timeout` | `MQ_CONNECT_TIMEOUT` | `10` | Seconds to wait for the queue manager, 1–300 |
| `--api-port` | `API_PORT` | `8080` | HTTP port |
| `--api-token` | `API_TOKEN` | — | Require `Authorization: Bearer <token>` |
| `--responders` | `RESPONDERS_FILE` | — | JSON file that keeps responders across restarts |
| `--wiremock-url` | `WIREMOCK_URL` | — | WireMock of the stand, e.g. `http://wiremock:8080`: responders without their own `wiremockUrl` call it. Checked once at start, the result goes to the log; an invalid URL stops the start |

Put `MQ_PASSWORD` and `API_TOKEN` in the environment or `.env`: command-line arguments are visible to every user of the host in `ps`. Values in `.env` may be quoted. An unknown option stops the start, so a typo such as `--api-prot=9090` cannot leave the default in place silently.

### Authentication

With `API_TOKEN` set, every call except `/health/*`, `/swagger` and `/openapi.json` needs `Authorization: Bearer <API_TOKEN>`, otherwise `401`. In Swagger UI press **Authorize** and paste only the token (it adds `Bearer` itself; a doubled `Bearer Bearer …` gets a hint).

```bash
export API_TOKEN=$(openssl rand -hex 32)   # share it with the team
```

Without a token the API is open to anyone who can reach the port — fine on a laptop, not on a shared stand. Even then the service refuses state-changing requests (`POST`, `PUT`, `DELETE`) sent by a browser from another site (`403`), so a web page you happen to open cannot put messages or start a responder that forwards your queues elsewhere. curl, Postman and test code are not affected.

### Health checks

- `GET /health/live` — the service runs; does not touch MQ (liveness probe). Answers `{"status","qmgr","host","version"}`, so you can see which stand you are on.
- `GET /health/ready` — makes a real call to the queue manager (readiness probe): `200` with the same fields, or an error (usually `502 QMGR_UNAVAILABLE`) with the reason. `GET /health` is its deprecated old name.

### Limitations

- **One shared API token, no TLS on the HTTP side.** No per-user tokens; put a TLS proxy in front if the token crosses an untrusted network. MQ-side TLS is not configured either: plain TCP with optional MQCSP user and password.
- **One queue manager per process.** Run one instance per stand.
- Responder delivery is at-least-once: if the connection breaks exactly while the reply is being committed, a request may be answered twice.
- Taking one message (`DELETE …/{messageId}`) and `/rpc` work outside syncpoint: a consumed message lives on only in the HTTP response.
- Browse reads the first 32 KB of each message and filters only by CorrelId. Requests are limited to 32 MB.
- Queue names containing `/` cannot be used in the path.

## Glossary

| Term | What it is | In mq-workbench |
|---|---|---|
| **Queue manager** | The MQ server that owns the queues, e.g. `QM1`. You connect to it by host, port, channel and name | One per service instance: `MQ_QMGR` |
| **Channel** | The named entry point a client connects through (server-connection channel, e.g. `DEV.APP.SVRCONN`); access rules are set on it | `MQ_CHANNEL` |
| **MQMD** | The message descriptor every MQ message carries: MsgId, CorrelId, type, format, CCSID, priority, persistence, expiry, ReplyToQ… | `X-MQ-*` headers |
| **MsgId / CorrelId** | 24-byte ids, written as 48 hex characters. MsgId identifies a message (MQ generates it); CorrelId ties a reply to its request — usually reply CorrelId = request MsgId | `X-MQ-Message-Id`, `X-MQ-Correlation-Id`, `correlationId=` |
| **ReplyToQ** | The queue (and queue manager) where the sender wants the reply | `X-MQ-Reply-To-Queue`; responders reply there |
| **RFH2, message properties** | Name–value pairs carried with the message, grouped in folders: `usr` for application properties such as `operation`, `jms`, `mcd`. JMS message properties are the same thing | `X-MQ-Usr-<name>`, `X-MQ-Prop-<folder.name>`, `X-MQ-Properties` |
| **CCSID** | The number of the character set of a text body: 1208 = UTF-8, 819 = ISO-8859-1, 1251 = Windows Cyrillic | `X-MQ-Character-Set` |
| **Format** | What the body is: `MQSTR` text, `NONE` binary | `X-MQ-Format` |
| **Persistence, expiry** | Whether a message survives a queue manager restart; how long it lives before MQ discards it | `X-MQ-Persistence`, `X-MQ-Expiry` |
| **Dead-letter queue** | Where MQ puts messages it could not deliver, with a header that says why | Shown as `dlh.*` properties |
| **Syncpoint** | A unit of work: a get and a put that are committed or rolled back together | Why responders never lose a message |

## Development

**Tests.** Unit tests need no queue manager and run with the build: `./gradlew test`. Two end-to-end suites run against a real IBM MQ and WireMock: `e2e/e2e.py` (core API) and `e2e/responder-e2e.py` (responders), Python 3 standard library only. One command starts IBM MQ and WireMock in containers, builds the service and runs both: `./e2e/run.sh` (`DOCKER=podman` for podman, `KEEP=1` to keep the containers). The scripts honour `MQWB_URL` (default `http://localhost:18080`), `MQWB_TOKEN` and `WIREMOCK_URL` (default `http://localhost:8888`; the service must run with the same `--wiremock-url`, as `run.sh` and CI start it), clean up after themselves and expect `DEV.QUEUE.1..3`. In GitHub Actions they run on every pull request and push to `main`; **Actions → e2e → Run workflow** repeats them on demand.

**Contributing.** Issues and pull requests are welcome, in English or Russian. Please keep the two READMEs in sync. CI builds the project, runs the unit tests, builds and starts the Docker image, and runs both e2e suites.

**Releases.** The version lives in `gradle.properties` and reaches the health checks and the OpenAPI spec through the jar. Push a tag `vX.Y.Z`: the release workflow builds and tests that version, attaches `mq-workbench.jar` to the GitHub release and publishes the image to `ghcr.io`.

**Project layout.** Five packages under `me.waldemar.mqworkbench`, each depending only on the ones above it: `config` ← `mq` ← `codec` ← `responder` ← `http`.

```
app/src/main/java/me/waldemar/mqworkbench/
├── MqWorkbench.java            entry point: configuration -> components -> HTTP
├── config/                     settings: CLI > environment > .env, --help, version
├── mq/                         IBM MQ, no HTTP
│   ├── MqConnectionFactory.java  connections, connect timeout, plain-words connect errors
│   ├── ConnectionPool.java     reuse, check after idling, shared failure, fail fast
│   ├── MqService.java          browse, get (by MsgId or next, with waiting), put, purge, request-reply
│   ├── QueueDirectory.java     queue list (PCF) and attributes (MQINQ)
│   └── Messages.java …         MQMessage codec: MQMD, RFH2/MQDLH chains, CCSIDs
├── codec/                      MQ message <-> HTTP, shared by the API and responders
│   ├── HttpCodec.java          X-MQ-* headers and the body, both directions
│   ├── DidYouMean.java         "Did you mean …?" hints
│   └── BadInput.java           a client error (400)
├── responder/                  WireMock-backed listeners
│   ├── Responder.java          MQ loop under syncpoint: stub call, reply, outcome
│   ├── ResponderManager.java   create, replace, stop, queue and WireMock checks, warnings
│   ├── ResponderStore.java     responders file
│   └── ResponderConfig.java …  configuration, status, journal entry
└── http/                       Javalin
    ├── HttpApp.java            server, OpenAPI/Swagger, routes, health checks
    ├── QueueRoutes.java        queue endpoints
    ├── ResponderRoutes.java    responder endpoints
    ├── ErrorMapping.java       exceptions and MQ reason codes -> HTTP status and code
    ├── ErrorCode.java          the stable error codes
    ├── ApiSecurity.java        API token, cross-site request protection
    ├── OpenApiDocs.java        section texts, X-MQ-* header tables, constraints
    └── Params.java             strict query parameters
app/src/test/java/…             unit tests, same packages, no MQ needed
e2e/                            run.sh, e2e.py, responder-e2e.py
Dockerfile, compose.yml         the image (built from source) and running it on a stand
```

## License

MIT — see [LICENSE](LICENSE).
