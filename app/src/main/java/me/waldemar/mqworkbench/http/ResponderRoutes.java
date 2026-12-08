package me.waldemar.mqworkbench.http;

import io.javalin.http.Context;
import io.javalin.http.HttpStatus;
import io.javalin.openapi.HttpMethod;
import io.javalin.openapi.OpenApi;
import io.javalin.openapi.OpenApiContent;
import io.javalin.openapi.OpenApiParam;
import io.javalin.openapi.OpenApiRequestBody;
import io.javalin.openapi.OpenApiResponse;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import me.waldemar.mqworkbench.codec.BadInput;
import me.waldemar.mqworkbench.codec.DidYouMean;
import me.waldemar.mqworkbench.responder.JournalEntry;
import me.waldemar.mqworkbench.responder.Responder;
import me.waldemar.mqworkbench.responder.ResponderConfig;
import me.waldemar.mqworkbench.responder.ResponderManager;
import me.waldemar.mqworkbench.responder.ResponderStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.RecordComponent;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Stream;

/**
 * Листенеры с ответами из WireMock. Как респондер работает и что получает стаб — в описании раздела
 * responders ({@link OpenApiDocs}); здесь — только операции.
 */
class ResponderRoutes {

    static final int DEFAULT_JOURNAL_LIMIT = 50;

    private static final Logger log = LoggerFactory.getLogger(ResponderRoutes.class);

    /** Неизвестные поля проверяются явно (rejectUnknownFields) — с подсказкой, а не исключением Jackson. */
    private static final ObjectMapper CONFIG_JSON = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private static final String CONFIG_EXAMPLE = "{\n"
            + "  \"requestQueue\": \"APP.REQUEST.Q\",\n"
            + "  \"replyQueue\": \"APP.REPLY.Q\",\n"
            + "  \"wiremockUrl\": \"http://localhost:8888\"\n"
            + "}";

    private final ResponderManager responders;

    ResponderRoutes(ResponderManager responders) {
        this.responders = responders;
    }

    @OpenApi(
            path = "/responders/{name}",
            methods = HttpMethod.PUT,
            operationId = "putResponder",
            summary = "Create or replace a responder",
            description = "Starts a responder with this configuration, or replaces the running one. Idempotent: "
                    + "the configuration it already runs with changes nothing — the listener keeps its statistics "
                    + "and journal, so test setup can PUT on every run. On replacement the old listener stops first; "
                    + "a message it was processing returns to the queue.\n\n"
                    + "`name` in the body is optional and must match the URL if present; the output of "
                    + "GET /responders/{name} can be sent back as is.\n\n"
                    + "`requestQueue` is checked right away: a typo (404), a missing permission (403) or a queue "
                    + "that cannot be read (400) is rejected. If the queue manager is down, the responder starts "
                    + "anyway and connects when it is back.",
            tags = "responders",
            pathParams = @OpenApiParam(name = "name", description = "Responder name", required = true),
            requestBody = @OpenApiRequestBody(required = true,
                    content = @OpenApiContent(from = ResponderConfig.class, example = CONFIG_EXAMPLE)),
            responses = {
                    @OpenApiResponse(status = "200", description = "Already running with this configuration, or replaced",
                            content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "201", description = "Created; `Location` points at it",
                            content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "400", description = "Invalid configuration, a name in the body that "
                            + "differs from the URL, or a requestQueue that cannot be read (remote queue)",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "The MQ user may not read requestQueue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "requestQueue does not exist",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "409", description = "The previous instance is still stopping; "
                            + "repeat in a few seconds", content = @OpenApiContent(from = ErrorResponse.class))
            })
    void putResponder(Context ctx) {
        Params.allowOnly(ctx);
        String name = ctx.pathParam("name");
        ResponderManager.Upsert result = responders.put(name, configBody(ctx));
        if (result.created()) {
            ctx.header("Location", location(name));
            ctx.status(HttpStatus.CREATED);
        }
        ctx.json(result.status());
        log.info("RESPONDER '{}' {} via PUT: {} -> {}", name, result.created() ? "created" : "updated or unchanged",
                result.status().requestQueue(), result.status().wiremockUrl());
    }

    @OpenApi(
            path = "/responders",
            methods = HttpMethod.POST,
            operationId = "createResponder",
            deprecated = true,
            summary = "Create a responder (use PUT /responders/{name})",
            description = "Create-only form of PUT /responders/{name}, with `name` in the body: 409 when the name is "
                    + "taken. Kept for existing scripts; PUT does the same and can be repeated safely.",
            tags = "responders",
            requestBody = @OpenApiRequestBody(required = true,
                    content = @OpenApiContent(from = ResponderConfig.class,
                            example = "{\n  \"name\": \"orders-stub\",\n"
                                    + "  \"requestQueue\": \"APP.REQUEST.Q\",\n"
                                    + "  \"replyQueue\": \"APP.REPLY.Q\",\n"
                                    + "  \"wiremockUrl\": \"http://localhost:8888\"\n"
                                    + "}")),
            responses = {
                    @OpenApiResponse(status = "201", description = "Created; `Location` points at it",
                            content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "400", description = "Invalid configuration, or a requestQueue that "
                            + "cannot be read", content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "The MQ user may not read requestQueue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "requestQueue does not exist",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "409", description = "A responder with that name exists",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void createResponder(Context ctx) {
        ctx.header("Deprecation", OpenApiDocs.DEPRECATED_SINCE);
        Params.allowOnly(ctx);
        ResponderConfig cfg = configBody(ctx);
        if (cfg.name() != null) ctx.header("Link", "<" + location(cfg.name()) + ">; rel=\"successor-version\"");
        ResponderStatus status = responders.create(cfg);
        ctx.header("Location", location(status.name()));
        ctx.status(HttpStatus.CREATED);
        ctx.json(status);
        log.info("RESPONDER '{}' created: {} -> {}", status.name(), status.requestQueue(), status.wiremockUrl());
    }

    @OpenApi(
            path = "/responders",
            methods = HttpMethod.GET,
            operationId = "listResponders",
            summary = "List responders",
            description = "Every responder with its configuration, state and counters, sorted by name.",
            tags = "responders",
            responses = @OpenApiResponse(status = "200", content = @OpenApiContent(from = ResponderStatus[].class)))
    void listResponders(Context ctx) {
        Params.allowOnly(ctx);
        ctx.json(responders.list());
    }

    @OpenApi(
            path = "/responders/{name}",
            methods = HttpMethod.GET,
            operationId = "getResponder",
            summary = "Status of one responder",
            description = "Configuration, state and counters. The output can be sent back to PUT as is.",
            tags = "responders",
            pathParams = @OpenApiParam(name = "name", description = "Responder name", required = true),
            responses = {
                    @OpenApiResponse(status = "200", content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "404", description = "No responder with that name",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void getResponder(Context ctx) {
        Params.allowOnly(ctx);
        String name = ctx.pathParam("name");
        ResponderStatus status = responders.status(name);
        if (status == null) {
            notFound(ctx, name);
            return;
        }
        ctx.json(status);
    }

    @OpenApi(
            path = "/responders/{name}",
            methods = HttpMethod.DELETE,
            operationId = "deleteResponder",
            summary = "Stop and remove a responder",
            description = "Waits up to 10 s for the listener to stop. `200`: stopped — the queue is free and the name "
                    + "can be reused at once; a message it was processing returns to the queue. `202`: still "
                    + "finishing — it stays in the list as STOPPING, keeps the name and disappears on its own.",
            tags = "responders",
            pathParams = @OpenApiParam(name = "name", description = "Responder name", required = true),
            responses = {
                    @OpenApiResponse(status = "200", description = "Stopped; final statistics",
                            content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "202", description = "Stop requested, not finished yet (STOPPING)",
                            content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "404", description = "No responder with that name",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void deleteResponder(Context ctx) {
        Params.allowOnly(ctx);
        String name = ctx.pathParam("name");
        ResponderManager.Deletion deletion = responders.delete(name);
        if (deletion == null) {
            notFound(ctx, name);
            return;
        }
        if (!deletion.stopped()) ctx.status(HttpStatus.ACCEPTED);
        ctx.json(deletion.status());
        log.info("RESPONDER '{}' {}", name, deletion.stopped() ? "stopped and removed" : "is still stopping");
    }

    @OpenApi(
            path = "/responders/{name}/journal",
            methods = HttpMethod.GET,
            operationId = "getResponderJournal",
            summary = "Recent deliveries",
            description = "The last deliveries, newest first (up to " + Responder.JOURNAL_CAPACITY + " are kept): "
                    + "the request, the WireMock call, the reply that was put, and the outcome. When no stub matches, "
                    + "WireMock answers 404 with a near-miss report — the closest stub and what differed — and it is "
                    + "in `stub.bodyPreview` of the STUB_ERROR entry.",
            tags = "responders",
            pathParams = @OpenApiParam(name = "name", description = "Responder name", required = true),
            queryParams = @OpenApiParam(name = "limit", type = Integer.class,
                    description = "Maximum entries, 1.." + Responder.JOURNAL_CAPACITY + " (default "
                            + DEFAULT_JOURNAL_LIMIT + ")"),
            responses = {
                    @OpenApiResponse(status = "200", content = @OpenApiContent(from = JournalEntry[].class)),
                    @OpenApiResponse(status = "400", description = "Invalid limit",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "No responder with that name",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void responderJournal(Context ctx) {
        Params.allowOnly(ctx, "limit");
        String name = ctx.pathParam("name");
        int limit = Params.intQuery(ctx, "limit", DEFAULT_JOURNAL_LIMIT, 1, Responder.JOURNAL_CAPACITY);
        List<JournalEntry> entries = responders.journal(name, limit);
        if (entries == null) {
            notFound(ctx, name);
            return;
        }
        ctx.json(entries);
    }

    @OpenApi(
            path = "/responders/{name}/reset",
            methods = HttpMethod.POST,
            operationId = "resetResponder",
            summary = "Reset statistics and journal",
            description = "Zeroes the counters and clears `lastError` and the journal; the listener keeps running. "
                    + "Call it at the start of a test to assert on exact numbers afterwards.",
            tags = "responders",
            pathParams = @OpenApiParam(name = "name", description = "Responder name", required = true),
            responses = {
                    @OpenApiResponse(status = "200", description = "Status with zeroed counters",
                            content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "404", description = "No responder with that name",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void resetResponder(Context ctx) {
        Params.allowOnly(ctx);
        String name = ctx.pathParam("name");
        ResponderStatus status = responders.reset(name);
        if (status == null) {
            notFound(ctx, name);
            return;
        }
        ctx.json(status);
    }

    private static ResponderConfig configBody(Context ctx) {
        JsonNode body;
        ResponderConfig cfg;
        try {
            body = CONFIG_JSON.readTree(ctx.bodyAsBytes());
            if (body == null || !body.isObject()) {
                throw new BadInput("Request body must be a ResponderConfig JSON object");
            }
            rejectUnknownFields(body);
            cfg = CONFIG_JSON.treeToValue(body, ResponderConfig.class);
        } catch (BadInput e) {
            throw e;
        } catch (Exception e) {
            Throwable root = e;
            while (root.getCause() != null) root = root.getCause();
            throw new BadInput("Request body must be a ResponderConfig JSON object: " + root.getMessage());
        }
        return cfg;
    }

    /** Поля конфигурации и статуса: вывод GET /responders/{name} можно отправить в PUT как есть. */
    private static final List<String> KNOWN_FIELDS = Stream.concat(
                    Arrays.stream(ResponderConfig.class.getRecordComponents()),
                    Arrays.stream(ResponderStatus.class.getRecordComponents()))
            .map(RecordComponent::getName)
            .distinct()
            .toList();

    private static final List<String> CONFIG_FIELDS = Arrays.stream(ResponderConfig.class.getRecordComponents())
            .map(RecordComponent::getName)
            .toList();

    /**
     * Неизвестное поле — 400: "replyQeue" иначе молча отбрасывается, респондер создаётся без очереди ответов,
     * и каждое сообщение выбрасывается с исходом NO_REPLY_QUEUE.
     */
    private static void rejectUnknownFields(JsonNode body) {
        for (Iterator<String> it = body.fieldNames(); it.hasNext(); ) {
            String field = it.next();
            if (KNOWN_FIELDS.contains(field)) continue;
            throw new BadInput(BadInput.Kind.UNKNOWN_NAME, "Unknown responder field '" + field + "'."
                    + DidYouMean.hint(field, CONFIG_FIELDS) + " Fields: " + String.join(", ", CONFIG_FIELDS));
        }
    }

    private static String location(String name) {
        return "/responders/" + URLEncoder.encode(name, StandardCharsets.UTF_8);
    }

    private static void notFound(Context ctx, String name) {
        ctx.status(HttpStatus.NOT_FOUND);
        ctx.json(ErrorResponse.of("Not found", ErrorCode.RESPONDER_NOT_FOUND, "No responder named '" + name + "'"));
    }
}
