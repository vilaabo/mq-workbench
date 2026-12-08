package me.waldemar.mqworkbench.http;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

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
                    + "MQ errors come with the symbolic reason name in `details` (MQRC_UNKNOWN_OBJECT_NAME): the "
                    + "client's fault is 400/404/409/413, permissions 403, the queue manager 502, anything else 500."},
            {"responders", "A responder is a listener that stands in for an MQ integration: every message from "
                    + "`requestQueue` goes to WireMock as `POST {wiremockUrl}{pathTemplate}` — `{operation}` is the "
                    + "value of the `operationProperty` RFH2 property, `{queue}` the request queue — and the stub's "
                    + "response becomes the correlated reply.\n\n"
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

    /** Заголовок X-MQ-*: имя, тип, описание, пример. */
    private record HeaderDoc(String name, String type, String description, String example) {}

    /** Заголовки, которые принимает отправка сообщения (POST /queues/{queue}/messages и /rpc). */
    private static final List<HeaderDoc> REQUEST_HEADERS = List.of(
            new HeaderDoc("X-MQ-Message-Type", "string",
                    "DATAGRAM (default) / REQUEST / REPLY / REPORT, or a numeric MQMT value", "DATAGRAM"),
            new HeaderDoc("X-MQ-Format", "string", "Body format, up to 8 characters; NONE = binary (default MQSTR)",
                    "MQSTR"),
            new HeaderDoc("X-MQ-Character-Set", "integer", "Body CCSID (default 1208 = UTF-8)", "1208"),
            new HeaderDoc("X-MQ-Encoding", "integer", "MQMD Encoding (default: native)", null),
            new HeaderDoc("X-MQ-Message-Id", "string", "Hex, up to 48 characters; MQ generates one when omitted", null),
            new HeaderDoc("X-MQ-Correlation-Id", "string", "Hex, up to 48 characters", null),
            new HeaderDoc("X-MQ-Reply-To-Queue", "string", "MQMD ReplyToQ; MQ requires it for REQUEST", null),
            new HeaderDoc("X-MQ-Reply-To-Queue-Manager", "string", "MQMD ReplyToQMgr", null),
            new HeaderDoc("X-MQ-Priority", "integer", "0–9 (default: queue default)", null),
            new HeaderDoc("X-MQ-Persistence", "integer", "0 not persistent, 1 persistent, 2 queue default", null),
            new HeaderDoc("X-MQ-Expiry", "integer", "Tenths of a second; -1 = unlimited (default)", null),
            new HeaderDoc("X-MQ-Properties", "string",
                    "RFH2 properties as one JSON object; dotted keys go to their own folder (jms.Dst). Wins over "
                            + "X-MQ-Usr-<name> / X-MQ-Prop-<folder.name> headers with the same name in any case",
                    "{\"operation\":\"CreateOrder\"}"),
            new HeaderDoc("X-MQ-Encoded-Headers", "string",
                    "Names of headers whose values are URL-encoded — as reading a message returns them", null));

    /** Имена документированных заголовков отправки — тест сверяет их с тем, что принимает HttpCodec. */
    static List<String> requestHeaderNames() {
        return REQUEST_HEADERS.stream().map(HeaderDoc::name).toList();
    }

    /** Для /rpc два заголовка значат другое: умолчания берутся из параметров вызова. */
    private static final Map<String, String> RPC_HEADER_DESCRIPTIONS = Map.of(
            "X-MQ-Message-Type", "REQUEST by default here; override only if the integration expects otherwise",
            "X-MQ-Reply-To-Queue", "MQMD ReplyToQ; `replyQueue` by default — override if the integration must "
                    + "answer elsewhere");

    /** Заголовки ответа с сообщением (чтение, изъятие, ответ /rpc). */
    private static final List<HeaderDoc> RESPONSE_HEADERS = List.of(
            new HeaderDoc("X-MQ-Message-Id", "string", "MsgId in hex", null),
            new HeaderDoc("X-MQ-Correlation-Id", "string", "CorrelId in hex", null),
            new HeaderDoc("X-MQ-Message-Type", "string", "DATAGRAM / REQUEST / REPLY / REPORT", null),
            new HeaderDoc("X-MQ-Format", "string", "Format of the body itself, e.g. MQSTR", null),
            new HeaderDoc("X-MQ-Mqmd-Format", "string", "MQMD format on the wire: MQHRF2 with an RFH2, MQDEAD for "
                    + "dead-letter messages", null),
            new HeaderDoc("X-MQ-Character-Set", "integer", "Body CCSID", null),
            new HeaderDoc("X-MQ-Encoding", "integer", "MQMD Encoding", null),
            new HeaderDoc("X-MQ-Priority", "integer", "0–9", null),
            new HeaderDoc("X-MQ-Persistence", "integer", "0 or 1", null),
            new HeaderDoc("X-MQ-Expiry", "integer", "Tenths of a second; -1 = unlimited", null),
            new HeaderDoc("X-MQ-Put-DateTime", "string", "Put time, ISO-8601", null),
            new HeaderDoc("X-MQ-Reply-To-Queue", "string", "MQMD ReplyToQ", null),
            new HeaderDoc("X-MQ-Reply-To-Queue-Manager", "string", "MQMD ReplyToQMgr", null),
            new HeaderDoc("X-MQ-User-Id", "string", "MQMD UserIdentifier", null),
            new HeaderDoc("X-MQ-Put-Appl-Name", "string", "MQMD PutApplName", null),
            new HeaderDoc("X-MQ-Usr-{name}", "string", "One per usr-folder property", null),
            new HeaderDoc("X-MQ-Prop-{folder.name}", "string", "One per property of another folder (jms.*, mcd.*, "
                    + "dlh.* for dead-letter messages)", null),
            new HeaderDoc("X-MQ-Properties", "string", "All properties as one JSON object, names case-exact", null),
            new HeaderDoc("X-MQ-Encoded-Headers", "string", "Headers whose values are URL-encoded (non-ASCII)", null),
            new HeaderDoc("X-MQ-Properties-Omitted", "string", "Present when the properties did not fit the header "
                    + "budget; the browse endpoint has them all", null));

    /** Операции, которые кладут сообщение, и те, что отдают его в ответе. */
    private static final Set<String> PUTS_MESSAGE = Set.of("putMessage", "requestReply");
    private static final Set<String> RETURNS_MESSAGE = Set.of("getMessage", "consumeMessage", "requestReply");

    /** Ответы, общие для всех операций, которые ходят в MQ (разделы queues и service). */
    private static final String[][] MQ_RESPONSES = {
            {"403", "The MQ user is not authorized for this queue (MQRC_NOT_AUTHORIZED)"},
            {"500", "Any other MQ reason code; `details` has its symbolic name"},
            {"502", "Queue manager unavailable: connection, channel or queue manager problem"},
    };

    private OpenApiDocs() {}

    static String description(boolean tokenRequired) {
        String base = "HTTP workbench for IBM MQ: manual queue work and WireMock-backed responders that stand in "
                + "for MQ integrations.\n\n"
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
    static String process(ObjectNode spec, boolean tokenRequired) {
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
        for (JsonNode schema : spec.path("components").path("schemas")) {
            for (JsonNode property : schema.path("properties")) numericExample(property, property);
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
                for (JsonNode param : operation.path("parameters")) numericExample(param, param.path("schema"));
                String tag = operation.at("/tags/0").asText();
                if ((tag.equals("queues") || tag.equals("service")) && !WITHOUT_MQ.contains(path.getKey())) {
                    addMqResponses(operation, path.getKey());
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
        return spec.toPrettyString();
    }

    private static void addRequestHeaders(ObjectNode operation, boolean rpc) {
        ArrayNode params = operation.has("parameters") ? (ArrayNode) operation.get("parameters")
                : operation.putArray("parameters");
        for (HeaderDoc h : REQUEST_HEADERS) {
            ObjectNode p = params.addObject();
            p.put("name", h.name()).put("in", "header").put("required", false)
                    .put("description", rpc ? RPC_HEADER_DESCRIPTIONS.getOrDefault(h.name(), h.description())
                            : h.description());
            p.putObject("schema").put("type", h.type());
            if (h.example() != null && !(rpc && h.name().equals("X-MQ-Message-Type"))) p.put("example", h.example());
        }
    }

    private static void addResponseHeaders(ObjectNode operation) {
        if (!(operation.at("/responses/200") instanceof ObjectNode ok)) return;
        ObjectNode headers = ok.has("headers") ? (ObjectNode) ok.get("headers") : ok.putObject("headers");
        for (HeaderDoc h : RESPONSE_HEADERS) {
            ObjectNode header = headers.putObject(h.name());
            header.put("description", h.description());
            header.putObject("schema").put("type", h.type());
        }
        if ("requestReply".equals(operation.path("operationId").asText())) {
            ObjectNode request = headers.putObject("X-MQ-Request-Message-Id");
            request.put("description", "MsgId of the request that was put");
            request.putObject("schema").put("type", "string");
        }
    }

    private static void addMqResponses(ObjectNode operation, String path) {
        boolean hasInput = !operation.path("parameters").isEmpty() || operation.has("requestBody");
        if (hasInput) addErrorResponse(operation, "400", "Invalid parameter, header or body");
        if (path.contains("{queue}")) addErrorResponse(operation, "404", "No such queue (MQRC_UNKNOWN_OBJECT_NAME)");
        for (String[] r : MQ_RESPONSES) addErrorResponse(operation, r[0], r[1]);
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
