package me.waldemar;

import me.waldemar.MqApi.ErrorResponse;

import io.javalin.http.Context;
import io.javalin.http.HttpStatus;
import io.javalin.openapi.HttpMethod;
import io.javalin.openapi.OpenApi;
import io.javalin.openapi.OpenApiContent;
import io.javalin.openapi.OpenApiParam;
import io.javalin.openapi.OpenApiRequestBody;
import io.javalin.openapi.OpenApiResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;

/** Листенеры с ответами из WireMock: создание, замена, статистика, журнал, остановка. */
class ResponderRoutes {

    private static final Logger log = LoggerFactory.getLogger(ResponderRoutes.class);

    private final ResponderManager responders;

    ResponderRoutes(ResponderManager responders) {
        this.responders = responders;
    }

    @OpenApi(
            path = "/responders",
            methods = HttpMethod.POST,
            operationId = "createResponder",
            summary = "Create and start a WireMock-backed responder",
            description = "A responder is a background listener on `requestQueue`. For every message it calls "
                    + "WireMock as POST {wiremockUrl}{pathTemplate} — `{operation}` is the value of the "
                    + "`operationProperty` RFH2 property, `{queue}` is `requestQueue` — and puts the stub's "
                    + "response body on the reply queue with proper correlation.\n\n"
                    + "**What the stub receives:** the message body (text transcoded to UTF-8) and headers "
                    + "`X-MQ-Operation`, `X-MQ-Queue`, `X-MQ-Message-Id`, `X-MQ-Correlation-Id`, "
                    + "`X-MQ-Message-Type`, `X-MQ-Format`, `X-MQ-Character-Set` (original CCSID), "
                    + "`X-MQ-Reply-To-Queue`, `X-MQ-Reply-To-Queue-Manager`, `X-MQ-Priority`, `X-MQ-Persistence`, "
                    + "`X-MQ-Put-Appl-Name`, `X-MQ-User-Id` and `X-MQ-Properties` (JSON). Non-ASCII values are "
                    + "URL-encoded and listed in `X-MQ-Encoded-Headers`.\n\n"
                    + "**What the stub controls:** the reply body, plus response headers `X-MQ-Properties`, "
                    + "`X-MQ-Format`, `X-MQ-Character-Set`, `X-MQ-Message-Type`, `X-MQ-Expiry`. "
                    + "**HTTP 204 means stay silent** — to test how the system under test copes with an integration "
                    + "that never answers. Any other non-2xx drops the message and shows up in the journal, "
                    + "including WireMock's near-miss report.\n\n"
                    + "The reply goes to the request's MQMD ReplyToQ (honoring ReplyToQMgr) and falls back to "
                    + "`replyQueue`.\n\n"
                    + "**Delivery.** The request is taken under syncpoint and committed together with the reply. "
                    + "If WireMock is unreachable, messages stay in the queue until it is back; other transient "
                    + "failures are retried up to 3 times. Stopping the responder never loses a message.\n\n"
                    + "`requestQueue` is checked on creation: a typo, missing permission or a queue that cannot be "
                    + "read is rejected at once. If the queue manager is down, the responder starts anyway and "
                    + "connects when it is back.",
            tags = "responders",
            requestBody = @OpenApiRequestBody(required = true,
                    content = @OpenApiContent(from = ResponderConfig.class,
                            example = "{\n"
                                    + "  \"name\": \"orders-stub\",\n"
                                    + "  \"requestQueue\": \"APP.REQUEST.Q\",\n"
                                    + "  \"replyQueue\": \"APP.REPLY.Q\",\n"
                                    + "  \"wiremockUrl\": \"http://localhost:8888\"\n"
                                    + "}")),
            responses = {
                    @OpenApiResponse(status = "201", description = "Responder started; `Location` points at it",
                            content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "400",
                            description = "Invalid configuration (name, requestQueue, wiremockUrl, correlation mode, "
                                    + "timeout range), or requestQueue is not a local queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "The MQ user may not read requestQueue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "requestQueue does not exist",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "409",
                            description = "A responder with that name already exists — PUT replaces it",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void createResponder(Context ctx) {
        ResponderStatus status = responders.create(responderConfigBody(ctx));
        ctx.header("Location", responderLocation(status.name()));
        ctx.status(HttpStatus.CREATED);
        ctx.json(status);
        log.info("RESPONDER '{}' created: {} -> {}", status.name(), status.requestQueue(), status.wiremockUrl());
    }

    @OpenApi(
            path = "/responders/{name}",
            methods = HttpMethod.PUT,
            operationId = "putResponder",
            summary = "Create or replace a responder (idempotent)",
            description = "Creates the responder, or replaces the running one with the new configuration. "
                    + "Sending the configuration it already runs with changes nothing: the listener keeps running "
                    + "and keeps its statistics and journal — so test setup can PUT on every run.\n\n"
                    + "`name` in the body is optional; when present it must match the URL. The output of "
                    + "GET /responders/{name} can be sent back as is.\n\n"
                    + "On replacement the old listener is stopped first (messages in flight return to the queue), "
                    + "then the new one starts. `requestQueue` is checked exactly as in POST.",
            tags = "responders",
            pathParams = @OpenApiParam(name = "name", description = "Responder name", required = true,
                    example = "orders-stub"),
            requestBody = @OpenApiRequestBody(required = true,
                    content = @OpenApiContent(from = ResponderConfig.class,
                            example = "{\n"
                                    + "  \"name\": \"orders-stub\",\n"
                                    + "  \"requestQueue\": \"APP.REQUEST.Q\",\n"
                                    + "  \"replyQueue\": \"APP.REPLY.Q\",\n"
                                    + "  \"wiremockUrl\": \"http://localhost:8888\"\n"
                                    + "}")),
            responses = {
                    @OpenApiResponse(status = "200",
                            description = "Already running with this configuration, or replaced",
                            content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "201", description = "Created; `Location` points at it",
                            content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "400",
                            description = "Invalid configuration, name in the body differs from the URL, or "
                                    + "requestQueue is not a local queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "The MQ user may not read requestQueue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "requestQueue does not exist",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "409",
                            description = "The previous instance is still stopping; repeat in a few seconds",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void putResponder(Context ctx) {
        String name = ctx.pathParam("name");
        ResponderManager.Upsert result = responders.put(name, responderConfigBody(ctx));
        if (result.created()) {
            ctx.header("Location", responderLocation(name));
            ctx.status(HttpStatus.CREATED);
        }
        ctx.json(result.status());
        log.info("RESPONDER '{}' {} via PUT: {} -> {}", name, result.created() ? "created" : "updated or unchanged",
                result.status().requestQueue(), result.status().wiremockUrl());
    }

    private static ResponderConfig responderConfigBody(Context ctx) {
        try {
            return ctx.bodyAsClass(ResponderConfig.class);
        } catch (Exception e) {
            Throwable root = e;
            while (root.getCause() != null) root = root.getCause();
            throw new BadInput("Request body must be a ResponderConfig JSON object: " + root.getMessage());
        }
    }

    private static String responderLocation(String name) {
        return "/responders/" + URLEncoder.encode(name, StandardCharsets.UTF_8);
    }

    @OpenApi(
            path = "/responders",
            methods = HttpMethod.GET,
            operationId = "listResponders",
            summary = "List responders with live statistics",
            description = "Per responder: its configuration, `state` and counters — `received`, `replied`, "
                    + "`silenced` (the stub answered 204), `retried` and `errors` with `lastError`. "
                    + "What happened to individual messages is in GET /responders/{name}/journal.",
            tags = "responders",
            responses = @OpenApiResponse(status = "200",
                    content = @OpenApiContent(from = ResponderStatus[].class)))
    void listResponders(Context ctx) {
        ctx.json(responders.list());
    }

    @OpenApi(
            path = "/responders/{name}",
            methods = HttpMethod.GET,
            operationId = "getResponder",
            summary = "Status of one responder",
            tags = "responders",
            pathParams = @OpenApiParam(name = "name", description = "Responder name", required = true,
                    example = "orders-stub"),
            responses = {
                    @OpenApiResponse(status = "200", content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "404", description = "No responder with that name",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void getResponder(Context ctx) {
        ResponderStatus status = responders.status(ctx.pathParam("name"));
        if (status == null) {
            notFoundResponder(ctx, ctx.pathParam("name"));
            return;
        }
        ctx.json(status);
    }

    @OpenApi(
            path = "/responders/{name}",
            methods = HttpMethod.DELETE,
            operationId = "deleteResponder",
            summary = "Stop and remove a responder",
            description = "Waits for the listener to finish (up to 10 s) before answering. `200` means it has "
                    + "stopped and the request queue is free, so recreating a responder with the same name cannot "
                    + "leave two competing listeners. A message being processed at that moment returns to the "
                    + "queue.\n\n"
                    + "`202` means it is still finishing: it stays in the list as STOPPING, keeps its name "
                    + "reserved and disappears on its own once stopped.",
            tags = "responders",
            pathParams = @OpenApiParam(name = "name", description = "Responder name", required = true,
                    example = "orders-stub"),
            responses = {
                    @OpenApiResponse(status = "200", description = "Stopped; final statistics returned",
                            content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "202", description = "Stop requested but not finished yet (STOPPING)",
                            content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "404", description = "No responder with that name",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void deleteResponder(Context ctx) {
        String name = ctx.pathParam("name");
        ResponderManager.Deletion deletion = responders.delete(name);
        if (deletion == null) {
            notFoundResponder(ctx, name);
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
            summary = "Recent deliveries: request, stub call, reply, outcome",
            description = "The last deliveries, newest first (up to " + Responder.JOURNAL_CAPACITY + " are kept). "
                    + "Each entry shows the request (ids, properties, body preview), the WireMock call (URL, "
                    + "status, duration, response preview), the reply that was put, and the outcome.\n\n"
                    + "When a stub does not match, WireMock answers 404 with a near-miss report — the closest stub "
                    + "and what differed. It is in `stub.bodyPreview` of the STUB_ERROR entry.",
            tags = "responders",
            pathParams = @OpenApiParam(name = "name", description = "Responder name", required = true,
                    example = "orders-stub"),
            queryParams = @OpenApiParam(name = "limit", type = Integer.class,
                    description = "Maximum entries (1.." + Responder.JOURNAL_CAPACITY + ", default 50)",
                    example = "50"),
            responses = {
                    @OpenApiResponse(status = "200", content = @OpenApiContent(from = JournalEntry[].class)),
                    @OpenApiResponse(status = "400", description = "Invalid limit",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "No responder with that name",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void responderJournal(Context ctx) {
        String name = ctx.pathParam("name");
        int limit = Params.intQuery(ctx, "limit", 50, 1, Responder.JOURNAL_CAPACITY);
        List<JournalEntry> entries = responders.journal(name, limit);
        if (entries == null) {
            notFoundResponder(ctx, name);
            return;
        }
        ctx.json(entries);
    }

    @OpenApi(
            path = "/responders/{name}/reset",
            methods = HttpMethod.POST,
            operationId = "resetResponder",
            summary = "Reset statistics and journal",
            description = "Zeroes the counters, clears `lastError` and the journal. The listener keeps running. "
                    + "Call it at the start of a test to assert on exact numbers afterwards.",
            tags = "responders",
            pathParams = @OpenApiParam(name = "name", description = "Responder name", required = true,
                    example = "orders-stub"),
            responses = {
                    @OpenApiResponse(status = "200", description = "Status with zeroed counters",
                            content = @OpenApiContent(from = ResponderStatus.class)),
                    @OpenApiResponse(status = "404", description = "No responder with that name",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void resetResponder(Context ctx) {
        String name = ctx.pathParam("name");
        ResponderStatus status = responders.reset(name);
        if (status == null) {
            notFoundResponder(ctx, name);
            return;
        }
        ctx.json(status);
    }

    private static void notFoundResponder(Context ctx, String name) {
        ctx.status(HttpStatus.NOT_FOUND);
        ctx.json(new ErrorResponse("Not found", "No responder named '" + name + "'", null, null, null));
    }
}
