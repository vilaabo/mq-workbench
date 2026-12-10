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
import me.waldemar.mqworkbench.codec.HttpCodec;
import me.waldemar.mqworkbench.mq.Messages;
import me.waldemar.mqworkbench.responder.JournalEntry;
import me.waldemar.mqworkbench.responder.JournalEntry.DeliveryOutcome;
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
import java.util.EnumSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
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

    /** На стенде с WIREMOCK_URL OpenApiDocs убирает из примеров wiremockUrl — см. describeDefaultWiremock. */
    private static final String CONFIG_EXAMPLE = "{\n"
            + "  \"requestQueue\": \"APP.REQUEST.Q\",\n"
            + "  \"replyQueue\": \"APP.REPLY.Q\",\n"
            + "  \"wiremockUrl\": \"http://localhost:8888\",\n"
            + "  \"description\": \"Order service stub for the checkout tests\",\n"
            + "  \"owner\": \"team-checkout\"\n"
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
                    + "`wiremockUrl` can be left out when the service runs with WIREMOCK_URL: the responder then "
                    + "calls the service's WireMock, and GET shows that address. Sending it back unchanged keeps "
                    + "the responder following WIREMOCK_URL.\n\n"
                    + "`requestQueue` is checked right away: a typo (404), a missing permission (403) or a queue "
                    + "that cannot be read (400) is rejected. If the queue manager is down, the responder starts "
                    + "anyway and connects when it is back.\n\n"
                    + "The answer may carry `warnings` — things to check that do not stop the responder: the queue "
                    + "could not be checked now, another responder listens on the same queue, WireMock did not "
                    + "answer `GET /__admin/health` within 2 s.\n\n"
                    + "`If-None-Match: *` creates only: if the name is taken, 412 and nothing changes.",
            tags = "responders",
            pathParams = @OpenApiParam(name = "name", description = "Responder name", required = true),
            headers = @OpenApiParam(name = "If-None-Match",
                    description = "`*` — create only; 412 if a responder with this name exists"),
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
                            + "repeat in a few seconds", content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "412", description = "`If-None-Match: *` and the name is taken "
                            + "(RESPONDER_EXISTS)", content = @OpenApiContent(from = ErrorResponse.class))
            })
    void putResponder(Context ctx) {
        Params.allowOnly(ctx);
        String name = ctx.pathParam("name");
        String ifNoneMatch = ctx.header("If-None-Match");
        if (ifNoneMatch != null) {
            createOnly(ctx, name, ifNoneMatch);
            return;
        }
        ResponderManager.Upsert result = responders.put(name, configBody(ctx));
        if (result.created()) {
            ctx.header("Location", location(name));
            ctx.status(HttpStatus.CREATED);
        }
        ctx.json(result.status());
        log.info("RESPONDER '{}' {} via PUT: {} -> {}", name, result.created() ? "created" : "updated or unchanged",
                result.status().requestQueue(), result.status().wiremockUrl());
    }

    /** PUT с If-None-Match: * — создать или 412; заменять нельзя. */
    private void createOnly(Context ctx, String name, String ifNoneMatch) {
        if (!ifNoneMatch.trim().equals("*")) {
            throw new BadInput("If-None-Match: only * is supported (create only if the name is free), got: "
                    + ifNoneMatch);
        }
        ResponderStatus status;
        try {
            status = responders.createOnly(name, configBody(ctx));
        } catch (ResponderManager.Conflict e) {
            if (e.stopping) throw e;
            ctx.status(HttpStatus.PRECONDITION_FAILED);
            ctx.json(ErrorResponse.of("Precondition failed", ErrorCode.RESPONDER_EXISTS, "A responder named '"
                    + name + "' already exists, and If-None-Match: * asks to create only. Nothing was changed; "
                    + "send the PUT without If-None-Match to replace it"));
            return;
        }
        ctx.header("Location", location(name));
        ctx.status(HttpStatus.CREATED);
        ctx.json(status);
        log.info("RESPONDER '{}' created via PUT If-None-Match: {} -> {}", name, status.requestQueue(),
                status.wiremockUrl());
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
                    + "in `stub.bodyPreview` of the STUB_ERROR entry.\n\n"
                    + "Filters narrow the journal to one message: `messageId` — the request's MsgId (as returned "
                    + "by the put), `correlationId` — the CorrelId of the request or of the reply, `outcome` — one "
                    + "or more outcomes, comma-separated. `limit` applies after the filters.",
            tags = "responders",
            pathParams = @OpenApiParam(name = "name", description = "Responder name", required = true),
            queryParams = {
                    @OpenApiParam(name = "limit", type = Integer.class,
                            description = "Maximum entries, 1.." + Responder.JOURNAL_CAPACITY + " (default "
                                    + DEFAULT_JOURNAL_LIMIT + ")"),
                    @OpenApiParam(name = "messageId", description = "Only the deliveries of the request with this "
                            + "MsgId (hex)"),
                    @OpenApiParam(name = "correlationId", description = "Only deliveries whose request or reply has "
                            + "this CorrelId (hex)"),
                    @OpenApiParam(name = "outcome", description = "Only these outcomes, comma-separated, e.g. "
                            + "`STUB_ERROR,GAVE_UP`")
            },
            responses = {
                    @OpenApiResponse(status = "200", content = @OpenApiContent(from = JournalEntry[].class)),
                    @OpenApiResponse(status = "400", description = "Invalid limit or filter",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "No responder with that name",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void responderJournal(Context ctx) {
        Params.allowOnly(ctx, "limit", "messageId", "correlationId", "outcome");
        String name = ctx.pathParam("name");
        int limit = Params.intQuery(ctx, "limit", DEFAULT_JOURNAL_LIMIT, 1, Responder.JOURNAL_CAPACITY);
        List<JournalEntry> entries = responders.journal(name, limit, journalFilter(ctx.queryParam("messageId"),
                ctx.queryParam("correlationId"), ctx.queryParam("outcome")));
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

    /** Фильтр журнала из query-параметров; id сравниваются в нормальной форме (24 байта в hex). */
    static Predicate<JournalEntry> journalFilter(String messageIdParam, String correlationIdParam, String outcome) {
        byte[] messageId = blank(messageIdParam) ? null : HttpCodec.parseId(messageIdParam, "messageId");
        byte[] correlationId = blank(correlationIdParam) ? null : HttpCodec.parseId(correlationIdParam, "correlationId");
        Set<DeliveryOutcome> outcomes = outcomes(outcome);
        String msg = messageId == null ? null : Messages.hex(messageId);
        String corr = correlationId == null ? null : Messages.hex(correlationId);
        return e -> {
            if (!outcomes.isEmpty() && !outcomes.contains(e.outcome())) return false;
            if (msg != null && (e.request() == null || !msg.equalsIgnoreCase(e.request().messageId()))) return false;
            if (corr == null) return true;
            return e.request() != null && corr.equalsIgnoreCase(e.request().correlationId())
                    || e.reply() != null && corr.equalsIgnoreCase(e.reply().correlationId());
        };
    }

    private static boolean blank(String s) {
        return s == null || s.isBlank();
    }

    static Set<DeliveryOutcome> outcomes(String param) {
        if (param == null || param.isBlank()) return Set.of();
        Set<DeliveryOutcome> result = EnumSet.noneOf(DeliveryOutcome.class);
        List<String> known = Arrays.stream(DeliveryOutcome.values()).map(Enum::name).toList();
        for (String part : param.split(",")) {
            String v = part.trim();
            if (v.isEmpty()) continue;
            try {
                result.add(DeliveryOutcome.valueOf(v.toUpperCase(java.util.Locale.ROOT)));
            } catch (IllegalArgumentException e) {
                throw new BadInput("outcome: unknown value '" + v + "'." + DidYouMean.hint(v, known)
                        + " Outcomes: " + String.join(", ", known));
            }
        }
        return result;
    }

    private static void notFound(Context ctx, String name) {
        ctx.status(HttpStatus.NOT_FOUND);
        ctx.json(ErrorResponse.of("Not found", ErrorCode.RESPONDER_NOT_FOUND, "No responder named '" + name + "'"));
    }
}
