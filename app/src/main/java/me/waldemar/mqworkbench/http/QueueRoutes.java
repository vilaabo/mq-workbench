package me.waldemar.mqworkbench.http;

import com.ibm.mq.MQException;
import com.ibm.mq.MQMessage;
import com.ibm.mq.constants.MQConstants;
import io.javalin.http.Context;
import io.javalin.http.HttpStatus;
import io.javalin.openapi.HttpMethod;
import io.javalin.openapi.OpenApi;
import io.javalin.openapi.OpenApiContent;
import io.javalin.openapi.OpenApiDescription;
import io.javalin.openapi.OpenApiParam;
import io.javalin.openapi.OpenApiRequestBody;
import io.javalin.openapi.OpenApiResponse;
import me.waldemar.mqworkbench.codec.BadInput;
import me.waldemar.mqworkbench.codec.HttpCodec;
import me.waldemar.mqworkbench.mq.Messages;
import me.waldemar.mqworkbench.mq.MqService;
import me.waldemar.mqworkbench.mq.PutOptions;
import me.waldemar.mqworkbench.mq.QueueDirectory;
import me.waldemar.mqworkbench.mq.StoredMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

/**
 * Ручная работа с очередями. Аннотации описывают только то, что специфично для операции: общие ответы
 * (403/404/500/502), заголовки X-MQ-* запроса и ответа дописывает {@link OpenApiDocs}.
 */
class QueueRoutes {

    private static final Logger log = LoggerFactory.getLogger(QueueRoutes.class);

    private static final int DEFAULT_BROWSE_LIMIT = 200;
    private static final int MAX_BROWSE_LIMIT = 1_000;
    private static final int PREVIEW_CHARS = 2_000;
    private static final int DEFAULT_RPC_TIMEOUT_SECONDS = 30;
    private static final int MAX_WAIT_SECONDS = 300;
    /** Значение {messageId}, означающее «первое сообщение очереди». */
    static final String NEXT = "next";

    private final MqService mq;
    private final QueueDirectory directory;

    QueueRoutes(MqService mq, QueueDirectory directory) {
        this.mq = mq;
        this.directory = directory;
    }

    // ---------- очереди ----------

    @OpenApi(
            path = "/queues",
            methods = HttpMethod.GET,
            operationId = "listQueues",
            summary = "List queues",
            description = "Queues of the queue manager, sorted by name, in the same shape as GET /queues/{queue}. "
                    + "`SYSTEM.*` queues are left out unless `includeSystem=true`.\n\n"
                    + "Uses the PCF command MQCMD_INQUIRE_Q, which needs more than queue access: dsp on the queue "
                    + "manager, put and inq on SYSTEM.ADMIN.COMMAND.QUEUE, get and dsp on SYSTEM.DEFAULT.MODEL.QUEUE. "
                    + "Without them: 403 with that explanation; every other endpoint still works. Queues the user may "
                    + "not display are left out by the queue manager itself.",
            tags = "queues",
            queryParams = {
                    @OpenApiParam(name = "name",
                            description = "Queue name, or a generic name with a trailing `*` (default `*`)",
                            example = "DEV.*"),
                    @OpenApiParam(name = "includeSystem", type = Boolean.class,
                            description = "Include SYSTEM.* queues (default false)")
            },
            responses = {
                    @OpenApiResponse(status = "200", content = @OpenApiContent(from = QueueListResponse.class)),
                    @OpenApiResponse(status = "400", description = "Invalid name pattern",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "The MQ user may not run PCF inquiries",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "502",
                            description = "Queue manager unavailable, or its command server did not answer",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void listQueues(Context ctx) throws MQException, IOException {
        Params.allowOnly(ctx, "name", "includeSystem");
        String name = ctx.queryParam("name");
        String pattern = name == null || name.isBlank() ? "*" : name.trim();
        // имя MQ: до 48 символов из A-Z a-z 0-9 . _ / %, звёздочка — только в конце (generic-имя)
        if (!pattern.matches("[A-Za-z0-9._/%]{1,48}|[A-Za-z0-9._/%]{0,47}\\*")) {
            throw new BadInput("name must be a queue name or a generic name with a trailing '*' "
                    + "(letters, digits, '.', '_', '/', '%'; up to 48 characters), got: " + name);
        }
        boolean includeSystem = Params.boolQuery(ctx, "includeSystem");
        List<QueueDirectory.Queue> queues = directory.list(pattern).stream()
                .filter(q -> includeSystem || !q.queue().startsWith("SYSTEM."))
                .toList();
        ctx.json(new QueueListResponse(pattern, queues.size(), queues));
    }

    @OpenApi(
            path = "/queues/{queue}",
            methods = HttpMethod.GET,
            operationId = "getQueue",
            summary = "Queue attributes",
            description = "Type, description, depth, limits, open counts and inhibit flags. An alias shows the "
                    + "queue it resolves to, a remote queue its target; depth exists for local queues only. "
                    + "Plain MQINQ — needs inquire permission on the queue, not PCF.",
            tags = "queues",
            pathParams = @OpenApiParam(name = "queue", description = "Queue name", required = true,
                    example = "DEV.QUEUE.1"),
            responses = @OpenApiResponse(status = "200", content = @OpenApiContent(from = QueueDirectory.Queue.class)))
    void queueInfo(Context ctx) throws MQException, IOException {
        Params.allowOnly(ctx);
        ctx.json(directory.describe(ctx.pathParam("queue")));
    }

    // ---------- сообщения ----------

    @OpenApi(
            path = "/queues/{queue}/messages",
            methods = HttpMethod.GET,
            operationId = "browseMessages",
            summary = "Browse messages without consuming them",
            description = "MQMD fields, RFH2 properties and a text preview per message, as JSON. Only the first "
                    + "32 KB of each message is read — enough for the preview; `bodyLength` is still the full "
                    + "length, and GET /queues/{queue}/messages/{messageId} returns the whole body.\n\n"
                    + "Order is whatever MQ delivers: with the default MSGDLVSQ(PRIORITY) higher priority first. "
                    + "Works through aliases; `depth` is then null.\n\n"
                    + "Paging: while `moreAvailable` is true, repeat with `after=<nextAfter>`.",
            tags = "queues",
            pathParams = @OpenApiParam(name = "queue", description = "Queue name", required = true,
                    example = "DEV.QUEUE.1"),
            queryParams = {
                    @OpenApiParam(name = "limit", type = Integer.class,
                            description = "Maximum messages in the response, 1..1000 (default 200)", example = "200"),
                    @OpenApiParam(name = "after",
                            description = "`nextAfter` of the previous page. 404 if that message is gone meanwhile"),
                    @OpenApiParam(name = "correlationId",
                            description = "Only messages with this CorrelId (hex); the queue manager does the matching")
            },
            responses = {
                    @OpenApiResponse(status = "200", content = @OpenApiContent(from = BrowseResponse.class)),
                    @OpenApiResponse(status = "404", description = "No such queue, or the `after` message is gone",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void browse(Context ctx) throws MQException, IOException {
        Params.allowOnly(ctx, "limit", "after", "correlationId");
        String queue = ctx.pathParam("queue");
        int limit = Params.intQuery(ctx, "limit", DEFAULT_BROWSE_LIMIT, 1, MAX_BROWSE_LIMIT);
        byte[] after = Params.idQuery(ctx, "after");
        byte[] correlationId = Params.idQuery(ctx, "correlationId");

        MqService.BrowseResult r = mq.browse(queue, limit, after, correlationId);
        List<MessageSummary> messages = r.messages().stream().map(QueueRoutes::toSummary).toList();
        String nextAfter = r.moreAvailable() && !messages.isEmpty()
                ? messages.get(messages.size() - 1).messageId()
                : null;
        ctx.json(new BrowseResponse(queue, r.depth(), messages.size(), r.moreAvailable(), nextAfter, messages));
        log.info("BROWSE {}: {} of {}", queue, messages.size(), r.depth());
    }

    @OpenApi(
            path = "/queues/{queue}/messages",
            methods = HttpMethod.POST,
            operationId = "putMessage",
            summary = "Put a message",
            description = "The request body becomes the message body. Text is transcoded from the request charset "
                    + "into `X-MQ-Character-Set` (default 1208 = UTF-8) — strictly: invalid text, an unknown CCSID "
                    + "or characters the CCSID cannot hold give 400. `application/octet-stream` or "
                    + "`X-MQ-Format: NONE` puts the bytes untouched.\n\n"
                    + "MQMD fields and RFH2 properties come from the `X-MQ-*` headers below — the same names "
                    + "GET returns, so copying the headers of a read message reproduces it. For properties prefer "
                    + "`X-MQ-Properties`: header *names* are case-insensitive, MQ property names are not.",
            tags = "queues",
            pathParams = @OpenApiParam(name = "queue", description = "Queue name", required = true,
                    example = "DEV.QUEUE.1"),
            requestBody = @OpenApiRequestBody(description = "Message body, taken as-is",
                    content = {
                            @OpenApiContent(mimeType = "application/json", type = "object",
                                    example = "{\"orderId\": 42, \"customer\": \"ACME\"}"),
                            @OpenApiContent(mimeType = "application/xml", type = "string",
                                    example = "<order><id>42</id></order>"),
                            @OpenApiContent(mimeType = "text/plain", type = "string"),
                            @OpenApiContent(mimeType = "application/octet-stream", type = "string", format = "binary")
                    }),
            responses = {
                    @OpenApiResponse(status = "201", description = "Put; `Location` points at the message",
                            content = @OpenApiContent(from = PutResponse.class)),
                    @OpenApiResponse(status = "400",
                            description = "Invalid X-MQ-* header or body, or MQ rejected an MQMD field "
                                    + "(e.g. MQRC_MISSING_REPLY_TO_Q for REQUEST without X-MQ-Reply-To-Queue)",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "409", description = "Queue full or put inhibited",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "413", description = "Message exceeds MAXMSGL of the queue, channel or "
                            + "queue manager", content = @OpenApiContent(from = ErrorResponse.class))
            })
    void put(Context ctx) throws MQException, IOException {
        Params.allowOnly(ctx);
        String queue = ctx.pathParam("queue");
        PutOptions opts = putOptions(ctx);
        byte[] body = HttpCodec.requestBody(ctx.bodyAsBytes(), ctx.contentType(), opts);
        MqService.PutResult r = mq.put(queue, Messages.build(body, opts));
        String messageId = Messages.hex(r.messageId());
        ctx.header("Location", "/queues/" + URLEncoder.encode(queue, StandardCharsets.UTF_8) + "/messages/" + messageId);
        ctx.status(HttpStatus.CREATED);
        ctx.json(new PutResponse(queue, messageId, Messages.hex(r.correlationId())));
        log.info("PUT {}: msgId={}", queue, messageId);
    }

    @OpenApi(
            path = "/queues/{queue}/messages",
            methods = HttpMethod.DELETE,
            operationId = "purgeQueue",
            summary = "Purge a queue (destructive, irreversible)",
            description = "Takes every message off the queue without transferring the bodies, so tens of "
                    + "thousands of messages go in seconds. Bounded by the depth at the start: messages put during "
                    + "the purge are counted in `remaining`. Through an alias the depth is unknown: the purge stops "
                    + "when the queue is empty or after 100 000 messages, and `remaining` is null. Takes no query "
                    + "parameters: any is rejected with 400 and nothing is deleted, so a request meant for "
                    + "`DELETE .../messages/next?correlationId=...` cannot empty the queue.",
            tags = "queues",
            pathParams = @OpenApiParam(name = "queue", description = "Queue name", required = true,
                    example = "DEV.QUEUE.1"),
            responses = {
                    @OpenApiResponse(status = "200", content = @OpenApiContent(from = PurgeResponse.class)),
                    @OpenApiResponse(status = "409", description = "Queue held exclusively, or get inhibited",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void purge(Context ctx) throws MQException, IOException {
        String queue = ctx.pathParam("queue");
        // у очистки нет параметров. ?correlationId=... здесь почти наверняка значит, что забыли /next
        // в пути, и молча очистить всю очередь вместо одного сообщения нельзя
        if (!ctx.queryParamMap().isEmpty()) {
            throw new BadInput(BadInput.Kind.UNKNOWN_NAME, "Unknown query parameter '"
                    + ctx.queryParamMap().keySet().iterator().next() + "': purge takes no query parameters. "
                    + "Nothing was deleted. To consume one message use DELETE /queues/" + queue
                    + "/messages/next (or /{messageId})");
        }
        MqService.PurgeResult r = mq.purge(queue);
        ctx.json(new PurgeResponse(queue, r.purged(), r.remaining()));
        log.info("PURGE {}: purged={} remaining={}", queue, r.purged(), r.remaining());
    }

    @OpenApi(
            path = "/queues/{queue}/messages/{messageId}",
            methods = HttpMethod.GET,
            operationId = "getMessage",
            summary = "Read one message, without consuming it",
            description = "`{messageId}` is a MsgId in hex — or `next` for the first message of the queue. "
                    + "`correlationId` narrows the choice to messages with that CorrelId, and `waitSeconds` waits "
                    + "for a matching message to arrive — the way for a test to wait until the system under test "
                    + "has put something.\n\n"
                    + "The message body is the response body: text transcoded to UTF-8 with a sniffed Content-Type, "
                    + "binary as application/octet-stream, `raw=true` for the stored bytes. MQMD and properties come "
                    + "as `X-MQ-*` response headers — the names POST accepts.",
            tags = "queues",
            pathParams = {
                    @OpenApiParam(name = "queue", description = "Queue name", required = true, example = "DEV.QUEUE.1"),
                    @OpenApiParam(name = "messageId", required = true, example = NEXT,
                            description = "MsgId in hex (up to 48 characters), or `next` for the first message")
            },
            queryParams = {
                    @OpenApiParam(name = "correlationId", description = "Only a message with this CorrelId (hex)"),
                    @OpenApiParam(name = "waitSeconds", type = Integer.class, example = "0",
                            description = "Wait up to this long for a matching message, 0..300 (default 0)"),
                    @OpenApiParam(name = "raw", type = Boolean.class,
                            description = "true — the stored bytes as application/octet-stream, no transcoding")
            },
            responses = {
                    @OpenApiResponse(status = "200", description = "The message; metadata in X-MQ-* headers",
                            content = {
                                    @OpenApiContent(mimeType = "application/json", type = "object"),
                                    @OpenApiContent(mimeType = "application/xml", type = "string"),
                                    @OpenApiContent(mimeType = "text/plain", type = "string"),
                                    @OpenApiContent(mimeType = "application/octet-stream", type = "string",
                                            format = "binary")
                            }),
                    @OpenApiResponse(status = "404",
                            description = "No such queue, or no matching message (within waitSeconds)",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void getMessage(Context ctx) throws MQException, IOException {
        readOne(ctx, false);
    }

    @OpenApi(
            path = "/queues/{queue}/messages/{messageId}",
            methods = HttpMethod.DELETE,
            operationId = "consumeMessage",
            summary = "Consume one message",
            description = "Same as the GET form — MsgId or `next`, `correlationId`, `waitSeconds` — but the message "
                    + "is taken off the queue. The response is the message itself, so nothing is lost.\n\n"
                    + "Typical test step: put a request, then `DELETE /queues/APP.REPLY.Q/messages/next"
                    + "?correlationId=<request MsgId>&waitSeconds=30`.",
            tags = "queues",
            pathParams = {
                    @OpenApiParam(name = "queue", description = "Queue name", required = true, example = "DEV.QUEUE.1"),
                    @OpenApiParam(name = "messageId", required = true, example = NEXT,
                            description = "MsgId in hex (up to 48 characters), or `next` for the first message")
            },
            queryParams = {
                    @OpenApiParam(name = "correlationId", description = "Only a message with this CorrelId (hex)"),
                    @OpenApiParam(name = "waitSeconds", type = Integer.class, example = "0",
                            description = "Wait up to this long for a matching message, 0..300 (default 0)"),
                    @OpenApiParam(name = "raw", type = Boolean.class,
                            description = "true — the stored bytes as application/octet-stream, no transcoding")
            },
            responses = {
                    @OpenApiResponse(status = "200", description = "The consumed message; metadata in X-MQ-* headers",
                            content = {
                                    @OpenApiContent(mimeType = "application/json", type = "object"),
                                    @OpenApiContent(mimeType = "application/xml", type = "string"),
                                    @OpenApiContent(mimeType = "text/plain", type = "string"),
                                    @OpenApiContent(mimeType = "application/octet-stream", type = "string",
                                            format = "binary")
                            }),
                    @OpenApiResponse(status = "404",
                            description = "No such queue, or no matching message (within waitSeconds)",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "409", description = "Queue held exclusively, or get inhibited",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void consumeMessage(Context ctx) throws MQException, IOException {
        readOne(ctx, true);
    }

    private void readOne(Context ctx, boolean destructive) throws MQException, IOException {
        Params.allowOnly(ctx, "correlationId", "waitSeconds", "raw");
        String queue = ctx.pathParam("queue");
        String id = ctx.pathParam("messageId");
        byte[] messageId = NEXT.equalsIgnoreCase(id) ? null : HttpCodec.parseId(id, "messageId");
        byte[] correlationId = Params.idQuery(ctx, "correlationId");
        int wait = Params.intQuery(ctx, "waitSeconds", 0, 0, MAX_WAIT_SECONDS);
        boolean raw = Params.boolQuery(ctx, "raw"); // до ожидания: битый параметр не должен стоить 300 секунд
        StoredMessage m;
        try {
            m = mq.get(queue, messageId, correlationId, wait, destructive);
        } catch (MQException e) {
            if (e.reasonCode != MQConstants.MQRC_NO_MSG_AVAILABLE) throw e;
            ctx.status(HttpStatus.NOT_FOUND);
            ctx.json(new ErrorResponse("Not found", ErrorCode.NO_MESSAGE, "MQRC_NO_MSG_AVAILABLE",
                    e.completionCode, e.reasonCode,
                    "No message" + (messageId == null ? "" : " with MsgId=" + Messages.hex(messageId))
                            + (correlationId == null ? "" : " with CorrelId=" + Messages.hex(correlationId))
                            + " on " + queue + (wait > 0 ? " within " + wait + " s" : "")));
            return;
        }
        respondMessage(ctx, m, raw);
        log.info("{} {}: msgId={}", destructive ? "CONSUME" : "GET", queue, Messages.hex(m.messageId()));
    }

    // ---------- запрос-ответ ----------

    @OpenApi(
            path = "/rpc",
            methods = HttpMethod.POST,
            operationId = "requestReply",
            summary = "Request-reply in one call",
            description = "Puts the body with the `X-MQ-*` headers — exactly as POST /queues/{queue}/messages — on "
                    + "`requestQueue`, then waits for the correlated reply on `replyQueue` and returns it like "
                    + "GET of a message. ReplyToQ is set to `replyQueue` and the message type defaults to REQUEST "
                    + "unless the headers say otherwise.\n\n"
                    + "`correlation=msgId` (default, the MQ convention) expects reply CorrelId = request MsgId. "
                    + "`correlation=corrId` expects reply CorrelId = request CorrelId; it needs `X-MQ-Correlation-Id` "
                    + "and sets MQRO_PASS_CORREL_ID so report-honoring integrations answer accordingly.\n\n"
                    + "The reply queue is opened before the request is put: a typo in it fails the call without "
                    + "sending anything. On timeout (504) the request is on the queue; its MsgId and the awaited "
                    + "CorrelId are in the response headers.",
            tags = "queues",
            queryParams = {
                    @OpenApiParam(name = "requestQueue", required = true, example = "APP.REQUEST.Q",
                            description = "Queue to put the request on"),
                    @OpenApiParam(name = "replyQueue", required = true, example = "APP.REPLY.Q",
                            description = "Queue to wait for the reply on"),
                    @OpenApiParam(name = "timeoutSeconds", type = Integer.class, example = "30",
                            description = "Reply timeout, 1..300 (default 30)"),
                    @OpenApiParam(name = "correlation", example = "msgId", description = "msgId (default) or corrId"),
                    @OpenApiParam(name = "raw", type = Boolean.class,
                            description = "true — the reply's stored bytes as application/octet-stream")
            },
            requestBody = @OpenApiRequestBody(description = "Request body, taken as-is",
                    content = {
                            @OpenApiContent(mimeType = "application/json", type = "object",
                                    example = "{\"customer\": \"ACME\", \"amount\": 150300}"),
                            @OpenApiContent(mimeType = "application/xml", type = "string"),
                            @OpenApiContent(mimeType = "text/plain", type = "string"),
                            @OpenApiContent(mimeType = "application/octet-stream", type = "string", format = "binary")
                    }),
            responses = {
                    @OpenApiResponse(status = "200", description = "The reply: body plus X-MQ-* headers, and "
                            + "X-MQ-Request-Message-Id with the MsgId of the request",
                            content = {
                                    @OpenApiContent(mimeType = "application/json", type = "object"),
                                    @OpenApiContent(mimeType = "application/xml", type = "string"),
                                    @OpenApiContent(mimeType = "text/plain", type = "string"),
                                    @OpenApiContent(mimeType = "application/octet-stream", type = "string",
                                            format = "binary")
                            }),
                    @OpenApiResponse(status = "400", description = "Missing requestQueue/replyQueue, unknown "
                            + "correlation mode, invalid header or body",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "No such request or reply queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "409", description = "Request queue full or put inhibited, reply queue "
                            + "held exclusively or get inhibited", content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "413", description = "Request exceeds MAXMSGL",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "504", description = "No reply within timeoutSeconds; "
                            + "X-MQ-Request-Message-Id and X-MQ-Correlation-Id identify what to collect later",
                            headers = {
                                    @OpenApiParam(name = "X-MQ-Request-Message-Id",
                                            description = "MsgId of the request that was put"),
                                    @OpenApiParam(name = "X-MQ-Correlation-Id",
                                            description = "CorrelId the reply was expected with")
                            },
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void rpc(Context ctx) throws MQException, IOException {
        Params.allowOnly(ctx, "requestQueue", "replyQueue", "timeoutSeconds", "correlation", "raw");
        String requestQueue = Params.requireQuery(ctx, "requestQueue");
        String replyQueue = Params.requireQuery(ctx, "replyQueue");
        int timeout = Params.intQuery(ctx, "timeoutSeconds", DEFAULT_RPC_TIMEOUT_SECONDS, 1, MAX_WAIT_SECONDS);
        String correlation = ctx.queryParam("correlation");
        boolean byCorrelId = "corrId".equalsIgnoreCase(correlation);
        if (correlation != null && !correlation.isBlank() && !byCorrelId && !"msgId".equalsIgnoreCase(correlation)) {
            throw new BadInput("correlation must be msgId (reply CorrelId = request MsgId, the MQ convention) "
                    + "or corrId (reply CorrelId = request CorrelId), got: " + correlation);
        }
        boolean raw = Params.boolQuery(ctx, "raw"); // до ожидания ответа
        PutOptions opts = putOptions(ctx);
        if (byCorrelId && opts.correlationId() == null) {
            throw new BadInput("correlation=corrId requires the X-MQ-Correlation-Id header");
        }
        if (byCorrelId) {
            // ответ ищется по этому CorrelId; нулевой совпал бы с любым — забрали бы чужой ответ
            HttpCodec.requireNonZeroId(Messages.padId(opts.correlationId()), "X-MQ-Correlation-Id");
        }
        MQMessage request = Messages.build(HttpCodec.requestBody(ctx.bodyAsBytes(), ctx.contentType(), opts), opts);
        if (opts.replyToQueue() == null) request.replyToQueueName = replyQueue;
        if (opts.messageType() == null) request.messageType = MQConstants.MQMT_REQUEST;

        MqService.RpcResult r = mq.rpc(requestQueue, replyQueue, request, byCorrelId, timeout);
        ctx.header("X-MQ-Request-Message-Id", Messages.hex(r.requestMessageId()));
        if (r.reply() == null) {
            ctx.header("X-MQ-Correlation-Id", Messages.hex(r.correlationUsed()));
            ctx.status(HttpStatus.GATEWAY_TIMEOUT);
            ctx.json(ErrorResponse.of("RPC timeout", ErrorCode.RPC_TIMEOUT, "No reply with CorrelId=" + Messages.hex(r.correlationUsed())
                    + " arrived on " + replyQueue + " within " + timeout + " s; the request is on " + requestQueue
                    + " with MsgId=" + Messages.hex(r.requestMessageId())));
            log.info("RPC {} -> {}: timed out after {} s", requestQueue, replyQueue, timeout);
            return;
        }
        respondMessage(ctx, r.reply(), raw);
        log.info("RPC {} -> {}: reply msgId={}", requestQueue, replyQueue, Messages.hex(r.reply().messageId()));
    }

    // ---------- общее ----------

    private static PutOptions putOptions(Context ctx) {
        Map<String, String> headers = HttpCodec.caseInsensitive(ctx.headerMap());
        // только для API: ответы стабов респондеров читаются тем же parsePutOptions, но мягко —
        // существующие маппинги WireMock не должны сломаться из-за лишнего заголовка
        HttpCodec.rejectUnknownHeaders(headers);
        return HttpCodec.parsePutOptions(headers);
    }

    /** Одно сообщение: тело — телом HTTP-ответа, MQMD и свойства — заголовками X-MQ-*. */
    private static void respondMessage(Context ctx, StoredMessage m, boolean raw) {
        HttpCodec.messageHeaders(m).forEach(ctx::header);
        HttpCodec.HttpBody body = HttpCodec.httpBody(m, raw);
        // тело — чужие данные из очереди, а отдаётся с origin сервиса: XHTML/SVG со <script>, открытый в
        // браузере, выполнился бы здесь и прошёл бы проверку Origin (создать респондер, читать очереди).
        // sandbox — документ без скриптов и с уникальным origin; nosniff — браузер не угадывает тип сам
        ctx.header("Content-Security-Policy", "sandbox");
        ctx.header("X-Content-Type-Options", "nosniff");
        ctx.contentType(body.contentType());
        ctx.result(body.bytes());
    }

    private static MessageSummary toSummary(StoredMessage m) {
        String preview = Messages.tryDecodeText(m.body(), m.bodyCharacterSet(), m.bodyEncoding());
        boolean previewTruncated = preview != null && preview.length() > PREVIEW_CHARS;
        if (previewTruncated) preview = preview.substring(0, PREVIEW_CHARS);
        return new MessageSummary(
                Messages.hex(m.messageId()),
                Messages.hex(m.correlationId()),
                Messages.messageTypeName(m.messageType()),
                m.mqmdFormat(),
                m.bodyFormat(),
                m.bodyCharacterSet(),
                m.bodyEncoding(),
                m.priority(),
                m.persistence(),
                m.expiry(),
                m.putDateTime(),
                emptyToNull(m.replyToQueue()),
                emptyToNull(m.replyToQueueManager()),
                emptyToNull(m.userId()),
                emptyToNull(m.putApplicationName()),
                m.bodyLength(),
                m.bodyTruncated(),
                m.properties().isEmpty() ? null : m.properties(),
                preview,
                previewTruncated);
    }

    private static String emptyToNull(String s) {
        return s == null || s.isEmpty() ? null : s;
    }

    // ---------- DTO ----------

    public record QueueListResponse(
            @OpenApiDescription("The name pattern that was used")
            String filter,
            int returned,
            List<QueueDirectory.Queue> queues) {}

    public record BrowseResponse(
            String queue,
            @OpenApiDescription("Current depth; null when browsing through an alias")
            Integer depth,
            int returned,
            boolean moreAvailable,
            @OpenApiDescription("Pass as `after` to get the next page; null when there is none")
            String nextAfter,
            List<MessageSummary> messages) {}

    public record MessageSummary(
            String messageId,
            String correlationId,
            @OpenApiDescription("DATAGRAM, REQUEST, REPLY, REPORT or the numeric MQMT value")
            String messageType,
            @OpenApiDescription("Format on the wire: MQHRF2 with an RFH2, MQDEAD on a dead-letter queue — the "
                    + "X-MQ-Mqmd-Format header of a single message")
            String mqmdFormat,
            @OpenApiDescription("Format of the body once headers are stripped — the X-MQ-Format header")
            String bodyFormat,
            int characterSet,
            int encoding,
            int priority,
            int persistence,
            @OpenApiDescription("Tenths of a second; -1 = unlimited")
            int expiry,
            String putDateTime,
            String replyToQueue,
            String replyToQueueManager,
            String userId,
            String putApplicationName,
            @OpenApiDescription("Full body length in bytes, after RFH2/MQDLH headers")
            int bodyLength,
            @OpenApiDescription("Only the first 32 KB of the message was read for the listing")
            boolean bodyTruncated,
            @OpenApiDescription("RFH2 properties: usr folder under their own names, other folders as folder.name")
            Map<String, String> properties,
            @OpenApiDescription("First 2000 characters of a text body, transcoded to UTF-8; null for binary")
            String bodyPreview,
            boolean bodyPreviewTruncated) {}

    public record PutResponse(String queue, String messageId, String correlationId) {}

    public record PurgeResponse(
            String queue,
            int purged,
            @OpenApiDescription("Depth after the purge; null through an alias")
            Integer remaining) {}
}
