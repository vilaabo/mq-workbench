# mq-workbench

[![build](https://github.com/vilaabo/mq-workbench/actions/workflows/build.yml/badge.svg)](https://github.com/vilaabo/mq-workbench/actions/workflows/build.yml)
[![license](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**English** | [Русский](README.ru.md)

HTTP workbench for **IBM MQ** queues: browse, put, get, purge, synchronous request-reply and WireMock-backed integration stubs — from Postman, curl or any HTTP client, on any OS. A cross-platform alternative to the classic Windows-only RFHUtil.

The API rule is one line: **message body = HTTP body** (JSON, XML, binary — as is), **MQMD and RFH2 metadata = `X-MQ-*` HTTP headers**.

```mermaid
flowchart LR
    QA["Postman / curl / test suites"] -->|"REST · X-MQ-* headers"| API

    subgraph WB["mq-workbench"]
        API["REST API<br>browse · put · get · purge · rpc"]
        RESP["responder"]
    end

    subgraph MQ["IBM MQ"]
        ANYQ[("any queue")]
        REQ[("APP.REQUEST.Q")]
        REP[("APP.REPLY.Q")]
    end

    API <--> ANYQ
    SUT["system under test"] -->|"request"| REQ
    REQ --> RESP
    RESP -->|"POST /mq/{operation}"| WM["WireMock stubs"]
    WM -->|"body + X-MQ-* headers"| RESP
    RESP -->|"correlated reply"| REP
    REP --> SUT
```

> [!WARNING]
> **Set `API_TOKEN` on any shared host.** Without it, anyone who can reach the HTTP port can read, write and **irreversibly purge** every queue the configured MQ user can access. Even with a token, every token holder has that power: this is a testing tool — never expose it to the internet, and point it at test queue managers only.

## Features

- **Browse** queues without consuming messages — MQMD fields, RFH2/JMS properties and body previews, with paging for deep queues
- **Put** messages with full MQMD control and RFH2 properties (`X-MQ-Usr-*`, `X-MQ-Prop-*` or `X-MQ-Properties`)
- **List queues** with their depth; **wait for the next message** (optionally by CorrelId) — the way for a test to wait until the system under test answers
- **Get or consume** a single message by MsgId; **purge** a queue without transferring bodies over the network
- **`POST /rpc`** — a full request-reply round-trip in one HTTP call: put, then wait for the correlated reply
- **Responders** — background listeners that turn WireMock into a complete MQ integration stub: no lost messages, a per-message journal, idempotent `PUT`, saved across restarts
- Unwraps header chains: RFH2 (including RFH2→RFH2) and MQDLH, so dead-letter queues show the reason as `dlh.Reason`
- Reused MQ connections: an API call does not wait for a connect handshake, and broken connections are detected and replaced — network drops and queue manager restarts never require a service restart
- MQ errors mapped to honest HTTP statuses with symbolic reason names (`MQRC_UNKNOWN_OBJECT_NAME` → 404)
- **Swagger UI** at `/swagger`, OpenAPI 3.1 spec at `/openapi.json`
- Optional **API token** for shared stands, with an **Authorize** button in Swagger UI
- **Docker image** and a compose file for a stand; `/health/live` and `/health/ready` for probes

## Quick start

Requirements: a reachable IBM MQ queue manager, and **JDK 21** to run the jar or Docker to run the image. The test suites use Docker too.

Download `mq-workbench.jar` from [Releases](https://github.com/vilaabo/mq-workbench/releases), or build it yourself:

```bash
./gradlew shadowJar    # -> app/build/libs/mq-workbench.jar
```

```bash
java -jar mq-workbench.jar \
  --host=localhost --port=1414 \
  --channel=DEV.APP.SVRCONN --qmgr=QM1 \
  --user=app --password=passw0rd
```

Put a message and read it back:

```bash
curl -X POST http://localhost:8080/queues/DEV.QUEUE.1/messages \
  -H 'Content-Type: application/json' \
  -H 'X-MQ-Properties: {"operation":"CreateOrder"}' \
  -d '{"orderId": 42}'

curl http://localhost:8080/queues/DEV.QUEUE.1/messages
```

Then open **http://localhost:8080/swagger** to explore the rest.

### Docker

[compose.yml](compose.yml) runs the service on a stand, next to the existing queue manager and WireMock:

```bash
cp .env.example .env    # MQ_HOST, MQ_PORT, MQ_CHANNEL, MQ_QMGR, MQ_USER/MQ_PASSWORD, API_TOKEN
docker compose up -d --build
```

- The image is built from source, so the stand needs no JDK. Release images are published as `ghcr.io/vilaabo/mq-workbench:<version>` (also `:<major>.<minor>` and `:latest`).
- Responders are saved to `/data/responders.json` on the `responders` volume and survive re-creating the container; with plain `docker run`, mount a volume on `/data`.
- Inside the container `localhost` is the container itself: `MQ_HOST` and each responder's `wiremockUrl` must be addresses reachable from it.
- `MQWB_PORT` in `.env` changes the published port (default `8080`); extra JVM options go to `JAVA_TOOL_OPTIONS`.
- The container health check calls `/health/live`. On `docker stop` the responders put the message in progress back on the queue; `stop_grace_period: 30s` leaves time for that.

### Configuration

Sources in priority order: CLI arguments → environment variables → a `.env` file in the working directory (see [.env.example](.env.example)).

| CLI | Env var | Required | Default | Description |
|---|---|---|---|---|
| `--host` | `MQ_HOST` | yes | — | Queue manager host |
| `--port` | `MQ_PORT` | yes | — | Listener port |
| `--channel` | `MQ_CHANNEL` | yes | — | Server connection channel |
| `--qmgr` | `MQ_QMGR` | yes | — | Queue manager name |
| `--user` | `MQ_USER` | no | — | MQ user; setting it enables MQCSP authentication |
| `--password` | `MQ_PASSWORD` | no | — | MQ password |
| `--api-port` | `API_PORT` | no | `8080` | Port the HTTP API listens on |
| `--api-token` | `API_TOKEN` | no | — | Access token for the HTTP API; see [Authentication](#authentication) |
| `--responders` | `RESPONDERS_FILE` | no | — | JSON file where responders are saved and restored from on start; see [Persistence](#responders-stubbing-mq-integrations-with-wiremock) |

Prefer environment variables or `.env` for `MQ_PASSWORD` and `API_TOKEN`: command-line arguments are visible to every user of the host in `ps`. Values in `.env` may be quoted (`API_TOKEN="..."`). Unknown command-line options are rejected at start, so a typo such as `--api-prot=9090` cannot silently leave the default in place.

### Authentication

With `API_TOKEN` set, every call except the health checks (`/health/live`, `/health/ready`, `/health`), `/swagger` and `/openapi.json` needs the header `Authorization: Bearer <API_TOKEN>`; otherwise the answer is `401`. In Swagger UI press **Authorize**, paste the token, and "Try it out" sends it with every call.

```bash
export API_TOKEN=$(openssl rand -hex 32)   # share it with the team
curl -H "Authorization: Bearer $API_TOKEN" http://stand:8080/responders
```

Without a token the API is open to anyone who can reach the port — fine on a laptop, not on a shared stand. In that mode the service still rejects state-changing requests (`POST`, `DELETE`) that a browser sends from another site (`403`), so a web page you happen to visit cannot put messages or start a responder that forwards your queues elsewhere. curl, Postman and test code send no `Origin` header and are not affected.

## API

Interactive docs: **`/swagger`** — generated from annotations at build time, so it cannot drift from the code. Machine-readable spec: `/openapi.json`. 16 operations, grouped by the two jobs the service does:

| Section | Operations |
|---|---|
| **queues** — manual work | `GET /queues` · `GET /queues/{queue}` · `GET`/`POST`/`DELETE /queues/{queue}/messages` (browse / put / purge) · `GET`/`DELETE /queues/{queue}/messages/{messageId}` (read / consume one, `next` = the first one) · `POST /rpc` |
| **responders** — WireMock-backed listeners | `PUT`/`GET`/`DELETE /responders/{name}` · `GET /responders` · `GET /responders/{name}/journal` · `POST /responders/{name}/reset` · `POST /responders` (deprecated, use `PUT`) |
| **service** | `GET /health/live` · `GET /health/ready` · `GET /health` (deprecated, same as `/health/ready`) |

### GET /health/live, /health/ready

`/health/live` answers `200` with `{"status","version"}` without touching MQ — the liveness probe: a queue manager outage is no reason to restart the service. `/health/ready` makes a call to the queue manager: `200` with `{"status","qmgr","host","version"}`, or `403` / `502` / `500` with the MQ reason name — the readiness probe. `GET /health` is the older name of `/health/ready`, kept for existing probes.

### GET /queues?name=DEV.*

The queues of the queue manager, sorted by name, each in the same shape as `GET /queues/{queue}` returns. `name` is a queue name or a generic name with a trailing `*` (default `*`); `SYSTEM.*` queues are left out unless `includeSystem=true`.

This uses the PCF command `MQCMD_INQUIRE_Q`, which needs more than queue access. Without these permissions the answer is `403` with an explanation in `cause`; every other endpoint still works. If the command server does not answer, the answer is `502`. The set below is checked against `icr.io/ibm-messaging/mq` (replace `app` and `DEV.**` with your user and queues):

```
SET AUTHREC OBJTYPE(QMGR) PRINCIPAL('app') AUTHADD(DSP)
SET AUTHREC PROFILE('SYSTEM.ADMIN.COMMAND.QUEUE') OBJTYPE(QUEUE) PRINCIPAL('app') AUTHADD(PUT,INQ,DSP)
SET AUTHREC PROFILE('SYSTEM.DEFAULT.MODEL.QUEUE') OBJTYPE(QUEUE) PRINCIPAL('app') AUTHADD(GET,INQ,DSP)
SET AUTHREC PROFILE('DEV.**') OBJTYPE(QUEUE) PRINCIPAL('app') AUTHADD(DSP)
```

Queues the user may not display are silently left out by the queue manager. Note that MQ applies the most specific matching profile: a `DEV.**` record without `DSP` hides `DEV.QUEUE.1` even if `**` grants it.

### GET /queues/{queue}

`queue`, `type` (`LOCAL`, `ALIAS`, `REMOTE`, `MODEL`), `description`, `depth`, `maxDepth`, `maxMessageLength`, `openInputCount`, `openOutputCount`, `getInhibited`, `putInhibited`, and for an alias or remote queue `target` (plus `targetQueueManager`) — where it leads. Fields that do not apply to the type are `null`; depth exists for local queues only. Plain MQINQ: it needs inquire permission on the queue, not PCF.

### GET /queues/{queue}/messages?limit=200&correlationId=...

Non-destructive browse. Returns `queue`, `depth`, `returned`, `moreAvailable`, `nextAfter` and `messages[]`.

Per message: MQMD fields, `properties` and `bodyPreview` (first 2000 characters of text; `null` for binary bodies). Two format fields, matching the two response headers of the single-message endpoint:

| Field | Header | Meaning |
|---|---|---|
| `mqmdFormat` | `X-MQ-Mqmd-Format` | Format on the wire: `MQHRF2` when the message carries an RFH2, `MQDEAD` on a dead-letter queue |
| `bodyFormat` | `X-MQ-Format` | Format of the body itself once headers are stripped, e.g. `MQSTR` |

Browse reads only the first 32 KB of each message — enough for the preview and properties — so listing a queue of large messages stays fast; `bodyTruncated` says when that happened, and `bodyLength` is always the full length. The full body comes from the single-message endpoint. `limit` is 1..1000, default 200.

`correlationId` (hex) keeps only the messages with that CorrelId; the queue manager does the matching, so it stays fast on deep queues.

Message order is whatever MQ delivers — with the default `MSGDLVSQ(PRIORITY)` higher-priority messages come first, not the order they were put. Browsing works through an alias; `depth` is then `null`.

**Paging.** While `moreAvailable` is true, repeat with `after=<nextAfter>`:

```bash
curl 'http://localhost:8080/queues/DEV.QUEUE.1/messages?limit=100'
curl 'http://localhost:8080/queues/DEV.QUEUE.1/messages?limit=100&after=414D5120...'
```

If the `after` message has been consumed meanwhile, the call returns `404` — restart paging from the beginning.

### GET | DELETE /queues/{queue}/messages/{messageId}

One message. `{messageId}` is a MsgId in hex — or `next` for the first message of the queue. `GET` leaves it on the queue, `DELETE` **consumes** it (the response is the message itself, so nothing is lost).

| Parameter | Meaning |
|---|---|
| `correlationId` | Only a message with this CorrelId (hex) |
| `waitSeconds` | Wait up to this long for a matching message, 0..300 (default 0) — how a test waits until the system under test has put something |
| `raw` | `true` — the stored bytes as `application/octet-stream`, no transcoding |

Nothing matching (within the wait) is `404` with `MQRC_NO_MSG_AVAILABLE` and an explanation in `cause`. An all-zero MsgId or CorrelId (here, in `correlationId`, in browse's `after` and in `/rpc` with `correlation=corrId`) is `400`: MQ treats it as "match any message", so it cannot select one.

```bash
# put a request, then collect exactly its reply
curl -X DELETE 'http://localhost:8080/queues/APP.REPLY.Q/messages/next?correlationId=414D5120...&waitSeconds=30'
```

The message body is the response body: text is transcoded to UTF-8 with a sniffed `Content-Type`; binary — and any body that does not decode exactly in its CCSID, so no byte is replaced — comes as `application/octet-stream`. The body is served with `Content-Security-Policy: sandbox` and `X-Content-Type-Options: nosniff`, so a message opened in a browser cannot run scripts against the API. Metadata comes back as response headers — the same names POST accepts, so copying them reproduces the message:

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

### POST /queues/{queue}/messages

Put a message. The request body becomes the message body:

- text (JSON/XML/plain) is transcoded from the request charset into the target CCSID (`X-MQ-Character-Set`, default 1208 = UTF-8). The conversion is strict: a body that is not valid text in its declared charset, a CCSID the service does not know, or characters the CCSID cannot represent give `400` instead of a silently mangled message;
- `Content-Type: application/octet-stream` or `X-MQ-Format: NONE` — bytes pass through untouched.

| Header | Value | Default |
|---|---|---|
| `X-MQ-Message-Type` | `DATAGRAM` / `REQUEST` / `REPLY` / `REPORT`, or a number | `DATAGRAM` |
| `X-MQ-Format` | **body** format, up to 8 characters (`NONE` = binary) | `MQSTR` |
| `X-MQ-Character-Set` | body CCSID | `1208` |
| `X-MQ-Encoding` | MQMD Encoding | platform |
| `X-MQ-Message-Id` / `X-MQ-Correlation-Id` | hex, up to 48 characters (24 bytes) | MQ-generated / zeros |
| `X-MQ-Reply-To-Queue` / `X-MQ-Reply-To-Queue-Manager` | string | empty |
| `X-MQ-Priority` | 0–9 | queue default |
| `X-MQ-Persistence` | 0 / 1 / 2 | queue default |
| `X-MQ-Expiry` | tenths of a second, `-1` = unlimited | `-1` |
| `X-MQ-Usr-<name>` | one usr-folder property | — |
| `X-MQ-Prop-<folder.name>` | one property of another RFH2 folder | — |
| `X-MQ-Properties` | all properties as one JSON object | — |

Response `201` with `{"queue","messageId","correlationId"}` and a `Location` header pointing at the new message.

MQ itself rejects `X-MQ-Message-Type: REQUEST` without `X-MQ-Reply-To-Queue` — the service reports that as `400` with `MQRC_MISSING_REPLY_TO_Q`.

### DELETE /queues/{queue}/messages

Purge the queue — **destructive and irreversible**. Bodies are not transferred over the network (truncated get with a zero buffer), so clearing tens of thousands of messages takes seconds. Response: `{"queue","purged","remaining"}`; `remaining` counts anything produced while the purge ran. Through an alias the depth is unknown: the purge runs until the queue is empty (at most 100 000 messages) and `remaining` is `null`. It takes no query parameters: any is `400` and nothing is deleted — `DELETE .../messages?correlationId=...` is almost certainly a forgotten `/next`.

### POST /rpc?requestQueue=A&replyQueue=B&timeoutSeconds=30&correlation=msgId

Synchronous request-reply in one call — for integrations that read a request from one queue and answer into another:

1. The body and `X-MQ-*` headers (exactly as POST) are sent to `requestQueue`; `ReplyToQ` is set to `replyQueue` automatically and the message type defaults to `REQUEST`.
2. The service waits up to `timeoutSeconds` (1..300, default 30) for a reply on `replyQueue` and returns it like the single-message GET, plus `X-MQ-Request-Message-Id`.

The reply queue is opened before the request is put, so a typo in it fails the call without sending anything.

`correlation=msgId` (default, the MQ standard) matches the reply by `CorrelId = request MsgId`. `correlation=corrId` (passthrough) matches by `CorrelId = request CorrelId`; it requires `X-MQ-Correlation-Id` and sends the request with `MQRO_PASS_CORREL_ID`, so integrations that honor MQMD Report flags reply as expected.

On timeout the answer is `504` — and the request is already on the queue, so it can still be collected later: its MsgId is in `X-MQ-Request-Message-Id` and the awaited CorrelId is in `X-MQ-Correlation-Id`.

```bash
curl -X POST 'http://localhost:8080/rpc?requestQueue=APP.REQUEST.Q&replyQueue=APP.REPLY.Q' \
  -H 'Content-Type: application/json' \
  -H 'X-MQ-Properties: {"operation":"CreateOrder"}' \
  -d '{"customer":"ACME","amount":150300}'
```

## Responders: stubbing MQ integrations with WireMock

A responder is a background listener that impersonates a queue-based integration:

```
request → requestQueue → [responder] → POST {wiremockUrl}/mq/{operation} → WireMock stub
reply queue ← correlated reply message ← stub's response body
```

```bash
curl -X PUT http://localhost:8080/responders/orders-stub -H 'Content-Type: application/json' -d '{
  "requestQueue": "APP.REQUEST.Q",
  "replyQueue": "APP.REPLY.Q",
  "wiremockUrl": "http://localhost:8888"
}'
```

`PUT` creates the responder or replaces it, and is idempotent: sending the configuration it already runs with changes nothing — the listener keeps running with its statistics and journal — so test setup can call it on every run. `POST /responders` (with `name` in the body) is the older create-only form: it answers `409` if the name is taken and is deprecated in favour of `PUT`.

| Field | Required | Default | Meaning |
|---|---|---|---|
| `name` | in POST | — | Unique name: latin letters, digits, `.`, `_`, `-`, up to 64 characters. In PUT it comes from the URL |
| `requestQueue` | yes | — | Queue to listen on |
| `wiremockUrl` | yes | — | WireMock base URL (scheme and host required) |
| `replyQueue` | no | — | Reply queue used when the request has no MQMD `ReplyToQ` |
| `pathTemplate` | no | `/mq/{operation}` | Stub path; `{operation}` and `{queue}` (= `requestQueue`) are substituted. Checked on create: any other `{...}` or a path that is not a valid URL is `400` |
| `operationProperty` | no | `operation` | Which RFH2 property selects the stub |
| `correlation` | no | `auto` | `auto` honors the request's MQMD Report flags (as MQReply does in IIB/ACE); `msgId` = reply CorrelId := request MsgId; `corrId` = passthrough |
| `wiremockTimeoutSeconds` | no | `10` | HTTP timeout for the stub call, 1..120 |
| `useRequestReplyToQueue` | no | `true` | Prefer the request's `ReplyToQ` over `replyQueue` |

Replies honor the (`ReplyToQ`, `ReplyToQMgr`) pair, so request-reply across queue managers works.

`requestQueue` is checked when the responder is created: a typo, a missing permission or a queue that cannot be read is rejected at once (`404` / `403` / `400`). If the queue manager is down at that moment, the responder starts anyway and connects when it is back.

**The contract with the stub is the API itself: the stub receives the message like `GET /queues/{queue}/messages/{messageId}` returns it, and answers like `POST /queues/{queue}/messages` accepts one.**

- **What the stub receives:** the body (text transcoded to UTF-8, so body matchers work for messages in any CCSID) and the same `X-MQ-*` headers a GET returns — `X-MQ-Message-Id`, `X-MQ-Message-Type`, `X-MQ-Usr-<name>`, `X-MQ-Properties`, … — plus `X-MQ-Operation` and `X-MQ-Queue`. Stubs can match on URL, header or body.
- **What the stub controls:** the reply body, and through `X-MQ-*` response headers everything a POST accepts — properties, format, CCSID, priority, persistence, expiry. The reply is a `REPLY` correlated by the responder's `correlation` mode; `X-MQ-Correlation-Id` or `X-MQ-Message-Type` from the stub override that, for negative scenarios. An invalid `X-MQ-*` header from the stub is a `STUB_ERROR`.
- **HTTP 204 means stay silent** — the integration never answers, which is how you test timeout handling in the system under test. Delays, response templates and scenarios come from WireMock itself (`fixedDelayMilliseconds`, `{{jsonPath request.body ...}}`, stateful scenarios).

**Delivery.** The request is taken under syncpoint and committed together with the reply, so a message is never lost:

| What happens | Outcome |
|---|---|
| Stub answers 2xx | Reply put, request committed (`REPLIED`) |
| Stub answers 204 | No reply, request committed (`SILENCED`) |
| Stub answers another status (e.g. 404 — no stub matched) | No reply, request dropped (`STUB_ERROR`) |
| No `ReplyToQ` and no `replyQueue` | Request dropped (`NO_REPLY_QUEUE`) |
| WireMock unreachable | Request stays in the queue until WireMock is back; state `STUB_UNAVAILABLE` |
| Stub timeout, failed reply put | Request returned to the queue and retried; dropped after 3 attempts (`GAVE_UP`) |
| Responder stopped or MQ connection lost mid-processing | Request returned to the queue |

**Journal.** `GET /responders/{name}/journal` shows the last deliveries, newest first: the request (ids, properties, body preview), the WireMock call (URL, status, duration, response preview), the reply that was put, and the outcome. When no stub matches, WireMock answers 404 with a near-miss report — the closest stub and what differed — and that report is in the journal entry, so you do not have to dig through WireMock's own logs.

**Managing responders.**

| Endpoint | What it does |
|---|---|
| `PUT /responders/{name}` | Create (`201`) or replace (`200`); the same configuration changes nothing |
| `POST /responders` | Deprecated create-only form: `201` with `Location`, `409` if the name is taken |
| `GET /responders` | List all with live statistics |
| `GET /responders/{name}` | Status of one; the output can be sent back to `PUT` as is |
| `GET /responders/{name}/journal?limit=50` | Recent deliveries (up to 200 kept) |
| `POST /responders/{name}/reset` | Zero the counters and clear the journal — handy at the start of a test |
| `DELETE /responders/{name}` | Stop and remove; returns the final statistics |

Statistics per responder: `state` (`STARTING` → `RUNNING`; `STUB_UNAVAILABLE` while WireMock is unreachable; `RECONNECTING` while the queue manager is away or the queue cannot be opened; `STOPPING` → `STOPPED` after removal), `received` (a retried message counts once), `replied`, `silenced` (stub answered 204), `retried`, `errors` (messages dropped without a reply) and `lastError`.

`DELETE` waits up to 10 s for the listener to stop. `200` means it has stopped, so recreating a responder with the same name never leaves two competing listeners on one queue; a message it was processing returns to the queue. `202` means it is still finishing: it stays in the list as `STOPPING`, keeps the name reserved and disappears on its own.

**Persistence.** With `--responders=file.json` (or `RESPONDERS_FILE`) every change made through the API is written to that file, and the responders in it are started with the service — on a shared stand they survive restarts. The file is a JSON array of the same configuration objects; it is created on the first change. A broken entry is skipped and logged, and the original file is copied to `<file>.<timestamp>.bak` before it is rewritten. Without the file, responders live in process memory only. Either way they survive queue manager restarts (automatic reconnect with backoff).

## RFH2 and message properties

- **Reading.** Properties are forced into RFH2 form (`MQGMO_PROPERTIES_FORCE_MQRFH2`) and parsed by the service — whether they were set by a JMS application, by IIB/ACE, or carried as a physical RFH2. `usr` folder fields keep their own names (`operation`); fields of other folders are prefixed with the folder (`jms.Dst`). Body format, CCSID and encoding are taken from the RFH2 and the body is served without the header.
- **Writing.** `X-MQ-Usr-<name>`, `X-MQ-Prop-<folder.name>` and `X-MQ-Properties` all feed the same set; `X-MQ-Properties` wins on conflicts. Dotted keys are written into their native folders, so replaying a browsed message preserves folder placement. Synthetic `dlh.*` keys (produced when reading a dead-letter header) are ignored on write.
- **Case sensitivity.** MQ property names are case-sensitive (`operation` ≠ `Operation`) while HTTP header **names** are not, and some clients normalize them — Python's `urllib` turns `X-MQ-Usr-operation` into `X-Mq-Usr-Operation`. Postman and curl preserve case. When case matters, use `X-MQ-Properties`: JSON inside a header **value** always survives intact.
- Non-ASCII values in response headers are URL-encoded and `X-MQ-Encoded-Headers` lists which ones; POST accepts the same header and decodes them, so copied headers replay correctly. A property whose name cannot be an HTTP header name (Cyrillic, spaces) appears only in `X-MQ-Properties`. If the properties do not fit the header budget, `X-MQ-Properties-Omitted` says so — the full set is always available from the browse endpoint, whose JSON body has no such limit.
- When `X-MQ-Properties` names a property, a per-property header with the same name in any letter case is ignored — so a client that re-cases header names does not produce both `operation` and `Operation`.

## Error mapping

All errors are JSON: `{"error","details","mqCompletionCode","mqReasonCode","cause"}`, where `details` is the symbolic MQ reason name (or a plain message for input errors).

| Condition | HTTP |
|---|---|
| 2085 no such queue, 2033 no such message, 2082 alias without its base queue, 2087 unknown remote queue manager | 404 |
| 2035/2063 not authorized | 403 |
| 2042 exclusive use, 2016/2051 get/put inhibited, 2053 queue full | 409 |
| 2030/2031/2218 message too big | 413 |
| 2043/2045/2068 wrong object type (remote or alias queue), 2142 malformed header, 2152 invalid queue name | 400 |
| 2013/2026/2027/2029/2047/2050/2110/2111 invalid MQMD field in an `X-MQ-*` header | 400 |
| Invalid parameter or header value (validated before MQ) | 400 |
| Missing or invalid API token (`API_TOKEN` set) | 401 |
| State-changing request from another site's page (no `API_TOKEN`) | 403 |
| 2009/2058/2059/2537/2538/2540/2161/2162/2202 connection, channel or queue manager problems | 502 |
| `GET /queues`: no PCF permission / command server silent | 403 / 502 |
| RPC timeout | 504 |
| Any other MQ reason code | 500 |

## Limitations

- **One shared API token, no TLS on the HTTP side.** There are no per-user tokens or permissions; put a TLS-terminating proxy in front if the token crosses an untrusted network. MQ-side TLS is not configured either; only plain TCP with optional MQCSP user/password.
- **One queue manager per process.** Point separate instances at separate stands.
- Without `RESPONDERS_FILE`, responders are held in memory only.
- Responder delivery is at-least-once: if the connection breaks exactly while the reply is being committed, the request may be processed again and answered twice.
- The manual endpoints (`DELETE .../messages/{messageId}`, `/rpc`) work outside syncpoint: a consumed message lives on in the HTTP response only.
- Browse reads the first 32 KB of each message; use the single-message endpoint for the full payload.
- Browse filters only by CorrelId, not by body text or property value.
- Queue names containing `/` cannot be addressed through the path.

## Testing

Unit tests need no queue manager and run with the build: `./gradlew test`. They cover configuration, access control, the `X-MQ-*` codec (header replay, strict charsets, header budget), PCF answer parsing, the HTTP layer as a whole — routes, the OpenAPI spec and Swagger UI — and how responders handle messages, against a fake WireMock: replies and correlation, silence, stub errors, retries, an unreachable stub, the journal and the responders file.

Two end-to-end suites run against a real IBM MQ (and WireMock for responders) — 99 checks total: put/browse/get/consume/purge, RFH2 properties and folder replay, paging, waiting for the next message, CorrelId filters, the queue list, aliases, RPC round-trip and timeout, binary bodies, UTF-8/UTF-16, input validation, error codes, responder lifecycle, statistics, journal, the stub contract, idempotent PUT, and a message returned to the queue when its responder is stopped mid-processing.

```bash
# 1. IBM MQ Advanced for Developers (add --platform linux/amd64 on Apple Silicon)
docker run -d --name mq -e LICENSE=accept -e MQ_QMGR_NAME=QM1 \
  -e MQ_APP_PASSWORD=passw0rd -p 11414:1414 icr.io/ibm-messaging/mq:latest

# 2. WireMock — only needed for the responder suite (this image also ships a UI at /__admin/webapp)
docker run -d --name wiremock -p 8888:8080 holomekc/wiremock-gui:latest

# 3. the service under test
java -jar app/build/libs/mq-workbench.jar --host=localhost --port=11414 \
  --channel=DEV.APP.SVRCONN --qmgr=QM1 --user=app --password=passw0rd --api-port=18080

# 4. the suites (Python 3, standard library only)
python3 e2e/e2e.py
python3 e2e/responder-e2e.py
```

Locally, one command starts IBM MQ and WireMock in containers, builds the service and runs both suites: `./e2e/run.sh` (`DOCKER=podman` for podman, `KEEP=1` to keep the containers). The manual steps it automates are above.

In GitHub Actions the same suites run on every pull request and push to `main`, with IBM MQ and WireMock as service containers; **Actions → e2e → Run workflow** repeats them on demand.

Both scripts honor `MQWB_URL` (default `http://localhost:18080`) and `MQWB_TOKEN` (when the service runs with `API_TOKEN`); the responder suite also honors `WIREMOCK_URL` (default `http://localhost:8888`). They clean up after themselves and expect `DEV.QUEUE.1..3`, which the developer image creates out of the box.

## Contributing

Issues and pull requests are welcome, in English or Russian. Please keep the two READMEs in sync. CI builds the project, runs the unit tests, builds and starts the Docker image, and runs both e2e suites against IBM MQ in a container; `./e2e/run.sh` gives the same answer locally, sooner.

**Releases.** The version lives in `gradle.properties` and reaches the health checks and the OpenAPI spec through the jar. Push a tag `vX.Y.Z`: the release workflow builds and tests with that version and attaches `mq-workbench.jar` to the GitHub release, then publishes the image to `ghcr.io`.

## Project layout

Five packages under `me.waldemar.mqworkbench`, each depending only on the ones above it: `config` ← `mq` ← `codec` ← `responder` ← `http`.

```
app/src/main/java/me/waldemar/mqworkbench/
├── MqWorkbench.java            entry point: configuration -> components -> HTTP
├── config/                     where settings come from
│   ├── AppConfig.java          CLI > environment > .env; unknown options are an error
│   ├── CliArgs.java            --key=value parser
│   └── BuildInfo.java          version from the build
├── mq/                         IBM MQ, no HTTP
│   ├── MqConnectionFactory.java  connections: pooled for API calls, dedicated for responders (+ MQCSP)
│   ├── ConnectionPool.java     idle connections: reuse, check after idling, expiry
│   ├── MqService.java          messages: browse, get (by MsgId or next, with waiting), put, purge, request-reply
│   ├── QueueDirectory.java     queues as objects: list (PCF), attributes (MQINQ), aliases and remote queues
│   ├── Messages.java           MQMessage codec: MQMD, RFH2/MQDLH chains, CCSIDs
│   ├── StoredMessage.java      a parsed message
│   └── PutOptions.java         what to put
├── codec/                      MQ message <-> HTTP, used by the API and by responders alike
│   ├── HttpCodec.java          X-MQ-* headers and the body, both directions
│   └── BadInput.java           a client error (400)
├── responder/                  WireMock-backed listeners
│   ├── Responder.java          MQ loop under syncpoint, one delivery: stub call, reply, outcome
│   ├── ResponderManager.java   registry: create, replace, stop, queue check
│   ├── ResponderStore.java     responders file: load on start, atomic rewrite on change
│   ├── ResponderConfig.java    configuration and validation
│   ├── ResponderStatus.java    configuration + live statistics
│   └── JournalEntry.java       one delivery in the journal
└── http/                       Javalin
    ├── HttpApp.java            server, OpenAPI/Swagger, routes
    ├── QueueRoutes.java        manual queue work endpoints
    ├── ResponderRoutes.java    responder endpoints
    ├── ErrorMapping.java       exceptions and MQ reason codes -> HTTP status
    ├── ErrorResponse.java      the error body
    ├── ApiSecurity.java        API token, cross-site request protection
    ├── OpenApiDocs.java        section texts, X-MQ-* header tables, common responses
    └── Params.java             strict query-parameter parsing
app/src/test/java/me/waldemar/mqworkbench/   unit tests, same packages, no MQ needed
e2e/
├── run.sh                   IBM MQ + WireMock in containers, then both suites
├── e2e.py                   core API suite (70 checks)
└── responder-e2e.py         responder suite (29 checks)
Dockerfile, compose.yml      the image (built from source) and running it on a stand
```

## License

MIT — see [LICENSE](LICENSE).
