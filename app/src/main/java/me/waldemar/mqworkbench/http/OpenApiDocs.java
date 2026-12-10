package me.waldemar.mqworkbench.http;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import me.waldemar.mqworkbench.config.AppConfig;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Достройка OpenAPI-спеки поверх того, что генерирует annotation-процессор. Здесь — единственный источник
 * всего, что повторялось бы в аннотациях: описания разделов (контракт со стабом — у responders), заголовки
 * X-MQ-* запроса и ответа, общие ответы операций с MQ, требования авторизации.
 */
final class OpenApiDocs {

    /** Версия webjar Swagger UI — держать в согласии с gradle/libs.versions.toml (проверяется тестом). */
    static final String SWAGGER_UI_VERSION = "5.36.0";

    /** Пути, открытые без токена; маршруты в HttpApp помечены ролью PUBLIC (проверяется тестом). */
    static final Set<String> PUBLIC_PATHS = Set.of("/health/live", "/health/ready", "/health");

    /** Операции раздела service, которые в MQ не ходят: им не нужны ответы об ошибках MQ. */
    static final Set<String> WITHOUT_MQ = Set.of("/health/live");

    private static final String ERROR_SCHEMA_REF = "#/components/schemas/ErrorResponse";
    private static final String RESPONDER_CONFIG_REF = "#/components/schemas/ResponderConfig";

    private static final ObjectMapper JSON = new ObjectMapper();

    /** Разделы в порядке показа: два сценария работы, потом служебное. */
    private static final String[][] TAGS = {
            {"queues", "Manual work with queues: list and inspect them, browse, put, read or consume one message "
                    + "(by MsgId or the next one, optionally waiting for it), purge, and request-reply in one call.\n\n"
                    + "**Message body = HTTP body; MQMD fields and RFH2 properties = `X-MQ-*` headers.** "
                    + "Reading a message returns the same headers that putting one accepts, so copying them "
                    + "reproduces the message. Properties of the `usr` folder are `X-MQ-Usr-<name>`, other folders "
                    + "`X-MQ-Prop-<folder.name>`, and all of them together `X-MQ-Properties` (a JSON object whose "
                    + "names keep their case). Non-ASCII values are URL-encoded and listed in "
                    + "`X-MQ-Encoded-Headers`, in both directions.\n\n"
                    + "Every error has a stable `code` for scripts (QUEUE_NOT_FOUND, NO_MESSAGE, "
                    + "QMGR_UNAVAILABLE …); MQ errors also carry the symbolic reason name in `details` "
                    + "(MQRC_UNKNOWN_OBJECT_NAME). The client's fault is 400/404/409/413, permissions 403, the "
                    + "queue manager 502, anything else 500."},
            {"responders", "A responder is a listener that stands in for an MQ integration: every message from "
                    + "`requestQueue` goes to WireMock as `POST {wiremockUrl}{pathTemplate}` — `{operation}` is the "
                    + "value of the `operationProperty` RFH2 property, `{queue}` the request queue — and the stub's "
                    + "response becomes the correlated reply. Without its own `wiremockUrl` a responder calls the "
                    + "service's WireMock (WIREMOCK_URL).\n\n"
                    + "**The stub receives** the message exactly as GET /queues/{queue}/messages/{messageId} "
                    + "returns it — the body (text in UTF-8, so body matchers work for any CCSID) and the `X-MQ-*` "
                    + "headers — plus `X-MQ-Operation` and `X-MQ-Queue`.\n\n"
                    + "**The stub answers** like POST /queues/{queue}/messages: the response body becomes the reply "
                    + "body, and `X-MQ-*` response headers set its properties, format, CCSID, priority, expiry. "
                    + "The reply is a REPLY correlated by the responder's `correlation` mode; `X-MQ-Correlation-Id` "
                    + "or `X-MQ-Message-Type` from the stub override that, for negative scenarios. "
                    + "**HTTP 204 means stay silent**; any other non-2xx drops the request and is recorded in the "
                    + "journal together with WireMock's near-miss report. Delays, templates and scenarios come from "
                    + "WireMock itself.\n\n"
                    + "The reply goes to the request's ReplyToQ (with ReplyToQMgr), falling back to `replyQueue`.\n\n"
                    + "**Delivery.** The request is taken under syncpoint and committed together with the reply. "
                    + "While WireMock is unreachable, requests wait in the queue (state STUB_UNAVAILABLE); other "
                    + "transient failures are retried, and the request is dropped after 3 attempts. Stopping a "
                    + "responder returns the request it was processing to the queue.\n\n"
                    + "Responders are saved to RESPONDERS_FILE when it is set, and restored on start."},
            {"service", "Health checks for probes and monitoring, open without the API token: "
                    + "`/health/live` — the service is running, `/health/ready` — the queue manager answers too."}
    };

    /** Заголовок X-MQ-*: имя, схема (JSON), описание. */
    private record HeaderDoc(String name, String schema, String description) {}

    private static final String STRING = "{\"type\":\"string\"}";
    private static final String INTEGER = "{\"type\":\"integer\"}";
    /** MsgId/CorrelId в hex: до 24 байт; на входе принимается и JMS-префикс ID:. */
    private static final String HEX_ID_SCHEMA = "{\"type\":\"string\",\"pattern\":\"^[0-9A-Fa-f]{1,48}$\"}";
    private static final String HEX_ID_INPUT = "{\"type\":\"string\",\"pattern\":\"^(ID:)?[0-9A-Fa-f]{1,48}$\"}";

    /**
     * Заголовки, которые принимает отправка сообщения (POST /queues/{queue}/messages и /rpc). Без примеров:
     * Swagger UI подставляет пример в поле как значение, и он ушёл бы в сообщение.
     */
    private static final List<HeaderDoc> REQUEST_HEADERS = List.of(
            new HeaderDoc("X-MQ-Message-Type", STRING,
                    "DATAGRAM (default) / REQUEST / REPLY / REPORT, or a numeric MQMT value"),
            new HeaderDoc("X-MQ-Format", "{\"type\":\"string\",\"maxLength\":8}",
                    "Body format, up to 8 characters, e.g. MQSTR (default) or NONE for binary"),
            new HeaderDoc("X-MQ-Character-Set", INTEGER, "Body CCSID (default 1208 = UTF-8)"),
            new HeaderDoc("X-MQ-Encoding", INTEGER, "MQMD Encoding (default: native)"),
            new HeaderDoc("X-MQ-Message-Id", HEX_ID_INPUT, "Hex, up to 48 characters (a JMS-style `ID:` prefix "
                    + "is accepted); MQ generates one when omitted"),
            new HeaderDoc("X-MQ-Correlation-Id", HEX_ID_INPUT, "Hex, up to 48 characters (a JMS-style `ID:` prefix "
                    + "is accepted)"),
            new HeaderDoc("X-MQ-Reply-To-Queue", STRING, "MQMD ReplyToQ; MQ requires it for REQUEST"),
            new HeaderDoc("X-MQ-Reply-To-Queue-Manager", STRING, "MQMD ReplyToQMgr"),
            new HeaderDoc("X-MQ-Priority", "{\"type\":\"integer\",\"minimum\":0,\"maximum\":9}",
                    "0–9 (default: queue default)"),
            new HeaderDoc("X-MQ-Persistence",
                    "{\"type\":\"string\",\"enum\":[\"NOT_PERSISTENT\",\"PERSISTENT\",\"AS_Q_DEF\",\"0\",\"1\",\"2\"]}",
                    "NOT_PERSISTENT (0), PERSISTENT (1) or AS_Q_DEF (2, the queue default; default)"),
            new HeaderDoc("X-MQ-Expiry", STRING,
                    "How long the message lives: tenths of a second as in MQMD (300 = 30 s), or with a unit — "
                            + "`500ms`, `30s`, `5m`, `1h`; `-1` or `unlimited` (default)"),
            new HeaderDoc("X-MQ-Properties", STRING,
                    "RFH2 properties as one JSON object, e.g. `{\"operation\":\"CreateOrder\"}`; dotted keys go to "
                            + "their own folder (jms.Dst). Wins over X-MQ-Usr-<name> / X-MQ-Prop-<folder.name> "
                            + "headers with the same name in any case"),
            new HeaderDoc("X-MQ-Encoded-Headers", STRING,
                    "Names of headers whose values are URL-encoded — as reading a message returns them"));

    /** Имена документированных заголовков отправки — тест сверяет их с тем, что принимает HttpCodec. */
    static List<String> requestHeaderNames() {
        return REQUEST_HEADERS.stream().map(HeaderDoc::name).toList();
    }

    /** Для /rpc два заголовка значат другое: умолчания берутся из параметров вызова. */
    private static final Map<String, String> RPC_HEADER_DESCRIPTIONS = Map.of(
            "X-MQ-Message-Type", "REQUEST by default here; override only if the integration expects otherwise",
            "X-MQ-Reply-To-Queue", "MQMD ReplyToQ; `replyQueue` by default — override if the integration must "
                    + "answer elsewhere");

    /**
     * Заголовки ответа с сообщением (чтение, изъятие, ответ /rpc). X-MQ-Usr-*, X-MQ-Prop-* — в описании
     * X-MQ-Properties: имя заголовка с {name} инструменты приняли бы за буквальное.
     */
    private static final List<HeaderDoc> RESPONSE_HEADERS = List.of(
            new HeaderDoc("X-MQ-Message-Id", HEX_ID_SCHEMA, "MsgId in hex"),
            new HeaderDoc("X-MQ-Correlation-Id", HEX_ID_SCHEMA, "CorrelId in hex"),
            new HeaderDoc("X-MQ-Message-Type", STRING, "DATAGRAM / REQUEST / REPLY / REPORT, or the number"),
            new HeaderDoc("X-MQ-Format", STRING, "Format of the body itself, e.g. MQSTR"),
            new HeaderDoc("X-MQ-Mqmd-Format", STRING, "MQMD format on the wire: MQHRF2 with an RFH2, MQDEAD for "
                    + "dead-letter messages"),
            new HeaderDoc("X-MQ-Character-Set", INTEGER, "Body CCSID"),
            new HeaderDoc("X-MQ-Encoding", INTEGER, "MQMD Encoding"),
            new HeaderDoc("X-MQ-Priority", INTEGER, "0–9"),
            new HeaderDoc("X-MQ-Persistence", INTEGER, "0 or 1"),
            new HeaderDoc("X-MQ-Expiry", INTEGER, "Tenths of a second; -1 = unlimited"),
            new HeaderDoc("X-MQ-Put-DateTime", "{\"type\":\"string\",\"format\":\"date-time\"}", "Put time"),
            new HeaderDoc("X-MQ-Reply-To-Queue", STRING, "MQMD ReplyToQ"),
            new HeaderDoc("X-MQ-Reply-To-Queue-Manager", STRING, "MQMD ReplyToQMgr"),
            new HeaderDoc("X-MQ-User-Id", STRING, "MQMD UserIdentifier"),
            new HeaderDoc("X-MQ-Put-Appl-Name", STRING, "MQMD PutApplName"),
            new HeaderDoc("X-MQ-Properties", STRING, "All properties as one JSON object, names case-exact. Each "
                    + "property also comes as its own header: `X-MQ-Usr-<name>` for the usr folder, "
                    + "`X-MQ-Prop-<folder.name>` for other folders (jms.*, mcd.*, dlh.* for dead-letter messages)"),
            new HeaderDoc("X-MQ-Encoded-Headers", STRING, "Headers whose values are URL-encoded (non-ASCII)"),
            new HeaderDoc("X-MQ-Properties-Omitted", STRING, "Present when the properties did not fit the header "
                    + "budget; the browse endpoint has them all"));

    /**
     * Ограничения query- и path-параметров: Swagger UI проверяет их до отправки, генераторы клиентов
     * переносят в код. Ключ — «operationId.имя» или просто имя для всех операций. Значения — из констант
     * обработчиков, чтобы не разойтись с проверкой.
     */
    private static final Map<String, String> PARAMETER_SCHEMAS = Map.ofEntries(
            Map.entry("browseMessages.limit", range(1, QueueRoutes.MAX_BROWSE_LIMIT, QueueRoutes.DEFAULT_BROWSE_LIMIT)),
            Map.entry("getResponderJournal.limit",
                    range(1, me.waldemar.mqworkbench.responder.Responder.JOURNAL_CAPACITY,
                            ResponderRoutes.DEFAULT_JOURNAL_LIMIT)),
            Map.entry("waitSeconds", range(0, QueueRoutes.MAX_WAIT_SECONDS, 0)),
            Map.entry("timeoutSeconds", range(1, QueueRoutes.MAX_WAIT_SECONDS, QueueRoutes.DEFAULT_RPC_TIMEOUT_SECONDS)),
            Map.entry("correlation", "{\"type\":\"string\",\"enum\":[\"msgId\",\"corrId\"],\"default\":\"msgId\"}"),
            Map.entry("includeSystem", "{\"type\":\"boolean\",\"default\":false}"),
            Map.entry("raw", "{\"type\":\"boolean\",\"default\":false}"),
            Map.entry("after", HEX_ID_INPUT),
            Map.entry("correlationId", HEX_ID_INPUT),
            Map.entry("messageId", "{\"type\":\"string\",\"pattern\":\"^(next|(ID:)?[0-9A-Fa-f]{1,48})$\"}"),
            Map.entry("listQueues.name", STRING),
            Map.entry("getResponderJournal.messageId", HEX_ID_INPUT),
            // имя респондера в пути
            Map.entry("name", "{\"type\":\"string\",\"pattern\":\"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$\"}"));

    /** Поля схем, которые процессор аннотаций описать не может: перечисления в строковых полях, даты. */
    private static final String CORRELATION_ENUM = "{\"enum\":[\"auto\",\"msgId\",\"corrId\"]}";
    private static final String DATE_TIME = "{\"format\":\"date-time\"}";
    private static final Map<String, String> PROPERTY_SCHEMAS = Map.of(
            "ResponderConfig.correlation", CORRELATION_ENUM,
            "ResponderStatus.correlation", CORRELATION_ENUM,
            "ResponderStatus.state", "{\"enum\":" + enumNames(me.waldemar.mqworkbench.responder.Responder.State.values()) + "}",
            "ResponderStatus.lastActivityAt", DATE_TIME,
            "ResponderStatus.startedAt", DATE_TIME,
            "JournalEntry.at", DATE_TIME,
            "MessageSummary.putDateTime", DATE_TIME);

    /** «null when …», «null for …» в описании поля — поле может быть null, и схема должна это разрешать. */
    private static final java.util.regex.Pattern MAY_BE_NULL =
            java.util.regex.Pattern.compile("\\bnull (when|for|through|until|if|unless)\\b");

    /** Устаревшие операции: дата, с которой они устарели (RFC 9745), и замена. */
    static final String DEPRECATED_SINCE = "@1796428800"; // 2026-12-05

    /** operationsSorter Swagger UI (JS как есть): устаревшие операции — в конец, порядок остальных не меняется. */
    static final String DEPRECATED_LAST = "(a, b) => (a.get('operation').get('deprecated') === true) "
            + "- (b.get('operation').get('deprecated') === true)";

    /** Операции, которые кладут сообщение, и те, что отдают его в ответе. */
    private static final Set<String> PUTS_MESSAGE = Set.of("putMessage", "requestReply");
    private static final Set<String> RETURNS_MESSAGE = Set.of("getMessage", "consumeMessage", "requestReply");

    /** Ответы, общие для всех операций, которые ходят в MQ (разделы queues и service). */
    private static final String[][] MQ_RESPONSES = {
            {"403", "The service's MQ user is not authorized for this queue (MQ_NOT_AUTHORIZED)"},
            {"500", "Any other MQ reason code (MQ_ERROR); `details` has its symbolic name"},
            {"502", "The queue manager cannot be reached or refused the connection (QMGR_UNAVAILABLE); `cause` "
                    + "says what to check"},
    };

    private OpenApiDocs() {}

    static String description(AppConfig cfg, boolean tokenRequired) {
        String base = "HTTP workbench for IBM MQ: manual queue work and WireMock-backed responders that stand in "
                + "for MQ integrations.\n\n"
                + "**This instance works with queue manager `" + cfg.qmgr() + "` at `" + cfg.host() + ":"
                + cfg.port() + "`, channel `" + cfg.channel() + "`"
                + (cfg.wiremockUrl() == null ? "" : "; responders without `wiremockUrl` call WireMock at `"
                        + cfg.wiremockUrl() + "`")
                + ".**\n\n"
                + "Message body = HTTP body; MQMD and RFH2 metadata = `X-MQ-*` headers.\n\n";
        if (tokenRequired) {
            return base + "**Authentication:** every call except the health checks and this documentation needs "
                    + "`Authorization: Bearer <API_TOKEN>` — here, press **Authorize** and paste the token. "
                    + "Any token holder can run destructive operations (consume, purge) on every queue the "
                    + "configured MQ user can access.";
        }
        return base + "**Authentication is off** (no `API_TOKEN` configured): anyone who can reach this port can "
                + "read, put and purge every queue the configured MQ user can access. Browser requests from "
                + "other sites are rejected. Set `API_TOKEN` on any shared host.";
    }

    /** DefinitionProcessor: получает сгенерированную спеку, возвращает итоговый JSON. */
    static String process(ObjectNode spec, AppConfig cfg, boolean tokenRequired) {
        ArrayNode tags = spec.putArray("tags");
        for (String[] tag : TAGS) {
            tags.addObject().put("name", tag[0]).put("description", tag[1]);
        }

        // генератор всегда пишет "securitySchemes": {} — Swagger UI тогда рисует кнопку Authorize
        // с пустым окном даже там, где авторизации нет
        if (spec.path("components") instanceof ObjectNode components
                && components.path("securitySchemes").isEmpty()) {
            components.remove("securitySchemes");
        }
        // без глобальной авторизации плагин пишет "security": null — по схеме OpenAPI там допустим только массив
        if (spec.path("security").isNull()) {
            spec.remove("security");
        }
        describeReferencedProperties(spec);
        for (Iterator<Map.Entry<String, JsonNode>> it = spec.path("components").path("schemas").fields(); it.hasNext(); ) {
            Map.Entry<String, JsonNode> schema = it.next();
            for (Iterator<Map.Entry<String, JsonNode>> p = schema.getValue().path("properties").fields(); p.hasNext(); ) {
                Map.Entry<String, JsonNode> property = p.next();
                numericExample(property.getValue(), property.getValue());
                if (!(property.getValue() instanceof ObjectNode node)) continue;
                merge(node, PROPERTY_SCHEMAS.get(schema.getKey() + "." + property.getKey()));
                if (MAY_BE_NULL.matcher(node.path("description").asText()).find()) nullable(node);
            }
        }

        JsonNode paths = spec.path("paths");
        for (Iterator<Map.Entry<String, JsonNode>> it = paths.fields(); it.hasNext(); ) {
            Map.Entry<String, JsonNode> path = it.next();
            boolean open = PUBLIC_PATHS.contains(path.getKey());
            for (JsonNode op : path.getValue()) {
                if (!(op instanceof ObjectNode operation)) continue;
                String id = operation.path("operationId").asText();
                parseJsonExamples(operation);
                if (PUTS_MESSAGE.contains(id)) addRequestHeaders(operation, "requestReply".equals(id));
                if (RETURNS_MESSAGE.contains(id)) addResponseHeaders(operation);
                for (JsonNode param : operation.path("parameters")) {
                    numericExample(param, param.path("schema"));
                    String name = param.path("name").asText();
                    String constraints = PARAMETER_SCHEMAS.getOrDefault(id + "." + name, PARAMETER_SCHEMAS.get(name));
                    if (!"header".equals(param.path("in").asText()) && param.get("schema") instanceof ObjectNode schema) {
                        merge(schema, constraints);
                    }
                }
                describeResponseHeaders(operation);
                String tag = operation.at("/tags/0").asText();
                if ((tag.equals("queues") || tag.equals("service")) && !WITHOUT_MQ.contains(path.getKey())) {
                    addMqResponses(operation, path.getKey(), tag.equals("queues"));
                }
                // процессор аннотаций пишет каждой операции "security": [] — явное «без авторизации»,
                // которое перекрыло бы глобальное требование, и Swagger UI не отправил бы токен
                operation.putArray("security");
                if (tokenRequired && !open) {
                    ((ArrayNode) operation.get("security")).addObject().putArray(ApiSecurity.SCHEME_NAME);
                    addErrorResponse(operation, "401", "Missing or invalid API token");
                }
            }
        }
        describeDefaultWiremock(spec, cfg.wiremockUrl());
        return spec.toPrettyString();
    }

    /**
     * Описание и примеры wiremockUrl — под этот стенд. «Try it out» в Swagger UI отправляет пример тела как настоящее
     * значение: на стенде с WIREMOCK_URL пример с wiremockUrl привязал бы каждый респондер, созданный из
     * Swagger UI, к адресу из примера, — поэтому там в примерах его нет, и респондер следует за WIREMOCK_URL.
     * Без WIREMOCK_URL адрес обязателен, и пример его показывает.
     */
    private static void describeDefaultWiremock(ObjectNode spec, String defaultWiremockUrl) {
        if (spec.at("/components/schemas/ResponderConfig/properties/wiremockUrl") instanceof ObjectNode property) {
            property.put("description", property.path("description").asText() + (defaultWiremockUrl == null
                    ? ". Required here: this instance runs without WIREMOCK_URL"
                    : ". This instance runs with WIREMOCK_URL `" + defaultWiremockUrl + "`"));
            if (defaultWiremockUrl != null) property.remove("example");
        }
        if (defaultWiremockUrl == null) return;
        for (JsonNode path : spec.path("paths")) {
            for (JsonNode operation : path) {
                JsonNode json = operation.at("/requestBody/content/application~1json");
                if (RESPONDER_CONFIG_REF.equals(json.at("/schema/$ref").asText())
                        && json.get("example") instanceof ObjectNode example) {
                    example.remove("wiremockUrl");
                }
            }
        }
    }

    private static void addRequestHeaders(ObjectNode operation, boolean rpc) {
        ArrayNode params = operation.has("parameters") ? (ArrayNode) operation.get("parameters")
                : operation.putArray("parameters");
        for (HeaderDoc h : REQUEST_HEADERS) {
            ObjectNode p = params.addObject();
            p.put("name", h.name()).put("in", "header").put("required", false)
                    .put("description", rpc ? RPC_HEADER_DESCRIPTIONS.getOrDefault(h.name(), h.description())
                            : h.description());
            p.set("schema", parse(h.schema()));
        }
    }

    private static void addResponseHeaders(ObjectNode operation) {
        if (!(operation.at("/responses/200") instanceof ObjectNode ok)) return;
        ObjectNode headers = ok.has("headers") ? (ObjectNode) ok.get("headers") : ok.putObject("headers");
        for (HeaderDoc h : RESPONSE_HEADERS) {
            ObjectNode header = headers.putObject(h.name());
            header.put("description", h.description());
            header.set("schema", parse(h.schema()));
        }
        if ("requestReply".equals(operation.path("operationId").asText())) {
            ObjectNode request = headers.putObject("X-MQ-Request-Message-Id");
            request.put("description", "MsgId of the request that was put");
            request.putObject("schema").put("type", "string");
        }
    }

    private static void addMqResponses(ObjectNode operation, String path, boolean queueOperation) {
        boolean hasInput = !operation.path("parameters").isEmpty() || operation.has("requestBody");
        if (hasInput) addErrorResponse(operation, "400", "Invalid or unknown parameter, header or body field "
                + "(`code` INVALID_PARAMETER or UNKNOWN_PARAMETER)");
        if (path.contains("{queue}")) addErrorResponse(operation, "404", "No such queue (QUEUE_NOT_FOUND)");
        for (String[] r : MQ_RESPONSES) {
            // проверки здоровья не открывают очередей: «нет прав на очередь» к ним не относится
            if (queueOperation || !r[0].equals("403")) addErrorResponse(operation, r[0], r[1]);
        }
    }

    /**
     * Заголовки, которые ставят обработчики: Location у 201, Deprecation и Link у устаревших операций.
     * Процессор аннотаций заголовков ответа не знает.
     */
    private static void describeResponseHeaders(ObjectNode operation) {
        boolean deprecated = operation.path("deprecated").asBoolean();
        for (Iterator<Map.Entry<String, JsonNode>> it = operation.path("responses").fields(); it.hasNext(); ) {
            Map.Entry<String, JsonNode> response = it.next();
            if (!response.getKey().startsWith("2") || !(response.getValue() instanceof ObjectNode r)) continue;
            ObjectNode headers = r.has("headers") ? (ObjectNode) r.get("headers") : r.putObject("headers");
            if (response.getKey().equals("201")) {
                header(headers, "Location", "Path of what was created");
            }
            if (deprecated) {
                header(headers, "Deprecation", "Since when this operation is deprecated (RFC 9745), e.g. "
                        + DEPRECATED_SINCE);
                header(headers, "Link", "The operation to use instead: `<…>; rel=\"successor-version\"`");
            }
            if (headers.isEmpty()) r.remove("headers");
        }
    }

    private static void header(ObjectNode headers, String name, String description) {
        ObjectNode h = headers.putObject(name);
        h.put("description", description);
        h.putObject("schema").put("type", "string");
    }

    /** Ключи из JSON-строки поверх узла схемы. */
    private static void merge(ObjectNode schema, String extra) {
        if (extra != null) schema.setAll(parse(extra));
    }

    private static ObjectNode parse(String json) {
        try {
            return (ObjectNode) JSON.readTree(json);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Bad schema JSON in OpenApiDocs: " + json, e);
        }
    }

    /** OpenAPI 3.1: null — отдельный тип; у ссылки — вариант anyOf. */
    private static void nullable(ObjectNode property) {
        if (property.get("type") instanceof JsonNode type && type.isTextual()) {
            property.putArray("type").add(type.asText()).add("null");
        } else if (property.get("allOf") instanceof ArrayNode refs && refs.size() == 1) {
            property.remove("allOf");
            property.putArray("anyOf").add(refs.get(0)).addObject().put("type", "null");
        }
    }

    private static String range(int min, int max, int dflt) {
        return "{\"type\":\"integer\",\"minimum\":" + min + ",\"maximum\":" + max + ",\"default\":" + dflt + "}";
    }

    private static String enumNames(Enum<?>[] values) {
        StringBuilder b = new StringBuilder("[");
        for (Enum<?> v : values) b.append(b.length() > 1 ? "," : "").append('"').append(v.name()).append('"');
        return b.append(']').toString();
    }

    /** Ответ с ErrorResponse — если операция не описала этот код сама. */
    private static void addErrorResponse(ObjectNode operation, String status, String description) {
        ObjectNode responses = operation.has("responses") && operation.get("responses") instanceof ObjectNode r
                ? r
                : operation.putObject("responses");
        if (responses.has(status)) return;
        ObjectNode response = responses.putObject(status);
        response.put("description", description);
        response.putObject("content").putObject("application/json").putObject("schema").put("$ref", ERROR_SCHEMA_REF);
    }

    /**
     * Описание поля-ссылки (например, outcome в журнале): OpenAPI 3.1 разрешает ключи рядом с $ref, но 3.0
     * их игнорировал, и инструменты, выросшие на 3.0, их теряют. Обёртку allOf с одним $ref понимают все.
     */
    private static void describeReferencedProperties(ObjectNode spec) {
        for (JsonNode schema : spec.path("components").path("schemas")) {
            for (JsonNode property : schema.path("properties")) {
                if (property instanceof ObjectNode p && p.has("$ref") && p.size() > 1) {
                    String ref = p.remove("$ref").asText();
                    p.putArray("allOf").addObject().put("$ref", ref);
                }
            }
        }
    }

    /**
     * Пример в аннотации — всегда строка, и для integer-параметра или поля в спеку попадает "200": по схеме
     * это неверный пример, и генератор клиента подставил бы строку. Числа становятся числами.
     */
    private static void numericExample(JsonNode holder, JsonNode schema) {
        if (!(holder instanceof ObjectNode node) || !"integer".equals(schema.path("type").asText())) return;
        JsonNode example = node.get("example");
        if (example == null || !example.isTextual()) return;
        try {
            node.put("example", Long.parseLong(example.asText().trim()));
        } catch (NumberFormatException e) {
            // не число — оставляем как написано
        }
    }

    /**
     * В аннотациях пример JSON-тела задаётся строкой, и в спеку он попадает строкой. Swagger UI это
     * переживает, а Postman и генераторы клиентов подставили бы строку в кавычках вместо объекта.
     */
    private static void parseJsonExamples(ObjectNode operation) {
        if (!(operation.at("/requestBody/content/application~1json") instanceof ObjectNode json)) return;
        JsonNode example = json.get("example");
        if (example == null || !example.isTextual()) return;
        try {
            json.set("example", JSON.readTree(example.asText()));
        } catch (JsonProcessingException e) {
            // не JSON — оставляем как написано
        }
    }
}
