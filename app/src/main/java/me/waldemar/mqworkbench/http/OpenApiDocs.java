package me.waldemar.mqworkbench.http;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.Iterator;
import java.util.Map;
import java.util.Set;

/**
 * Достройка OpenAPI-спеки поверх того, что генерирует annotation-процессор:
 * разделы (tags) с описаниями в нужном порядке и требования авторизации по операциям.
 */
final class OpenApiDocs {

    /** Версия webjar Swagger UI — держать в согласии с build.gradle.kts (проверяется тестом). */
    static final String SWAGGER_UI_VERSION = "5.36.0";

    /** Пути, открытые без токена; маршруты в MqApi.createApp помечены ролью PUBLIC (проверяется тестом). */
    static final Set<String> PUBLIC_PATHS = Set.of("/health");

    private static final String ERROR_SCHEMA_REF = "#/components/schemas/ErrorResponse";

    private static final ObjectMapper JSON = new ObjectMapper();

    /** Порядок разделов в Swagger UI: два сценария работы, потом служебное. */
    private static final String[][] TAGS = {
            {"queues", "Manual work with queues: list them, browse one, put a message, read or consume a message "
                    + "by MsgId or wait for the next one, purge, and synchronous request-reply (`/rpc`).\n\n"
                    + "Message body = HTTP body; MQMD fields and RFH2 properties travel as `X-MQ-*` headers."},
            {"responders", "Listeners that stand in for MQ integrations: each message from `requestQueue` is "
                    + "POSTed to WireMock, and the stub's response becomes the correlated reply. "
                    + "Stub behaviour, delays and response templates live in WireMock itself."},
            {"service", "Service health."}
    };

    private OpenApiDocs() {}

    static String description(boolean tokenRequired) {
        String base = "HTTP workbench for IBM MQ: manual queue work and WireMock-backed responders that stand in "
                + "for MQ integrations.\n\n"
                + "Message body = HTTP body; MQMD and RFH2 metadata = `X-MQ-*` headers.\n\n";
        if (tokenRequired) {
            return base + "**Authentication:** every call except `/health` and this documentation needs "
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

        JsonNode paths = spec.path("paths");
        for (Iterator<Map.Entry<String, JsonNode>> it = paths.fields(); it.hasNext(); ) {
            Map.Entry<String, JsonNode> path = it.next();
            boolean open = PUBLIC_PATHS.contains(path.getKey());
            for (JsonNode op : path.getValue()) {
                if (!(op instanceof ObjectNode operation)) continue;
                parseJsonExamples(operation);
                // процессор аннотаций пишет каждой операции "security": [] — явное «без авторизации»,
                // которое перекрыло бы глобальное требование, и Swagger UI не отправил бы токен
                operation.putArray("security");
                if (tokenRequired && !open) {
                    ((ArrayNode) operation.get("security")).addObject().putArray(ApiSecurity.SCHEME_NAME);
                    addUnauthorizedResponse(operation);
                }
            }
        }
        return spec.toPrettyString();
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

    /**
     * В OpenAPI 3.0 соседние с $ref ключи игнорируются: описание поля-ссылки (например, outcome в журнале)
     * Swagger UI не показал бы. Обёртка allOf с одним $ref — стандартный способ сохранить описание.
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

    private static void addUnauthorizedResponse(ObjectNode operation) {
        ObjectNode responses = operation.has("responses") && operation.get("responses") instanceof ObjectNode r
                ? r
                : operation.putObject("responses");
        if (responses.has("401")) return;
        ObjectNode unauthorized = responses.putObject("401");
        unauthorized.put("description", "Missing or invalid API token");
        unauthorized.putObject("content").putObject("application/json").putObject("schema")
                .put("$ref", ERROR_SCHEMA_REF);
    }
}
