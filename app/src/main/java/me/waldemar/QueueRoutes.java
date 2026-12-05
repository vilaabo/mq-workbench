package me.waldemar;

import me.waldemar.MqApi.ErrorResponse;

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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Ручная работа с очередями: список, атрибуты, browse, put, get/consume, next, purge, request-reply. */
class QueueRoutes {

    private static final Logger log = LoggerFactory.getLogger(QueueRoutes.class);

    private static final int DEFAULT_BROWSE_LIMIT = 200;
    private static final int MAX_BROWSE_LIMIT = 1_000;
    private static final int PREVIEW_CHARS = 2_000;
    private static final int DEFAULT_RPC_TIMEOUT_SECONDS = 30;
    private static final int MAX_RPC_TIMEOUT_SECONDS = 300;
    private static final int MAX_WAIT_SECONDS = 300;

    private final MqService mq;

    QueueRoutes(MqService mq) {
        this.mq = mq;
    }

    @OpenApi(
            path = "/queues",
            methods = HttpMethod.GET,
            operationId = "listQueues",
            summary = "List queues with their depth",
            description = "Queues of the queue manager, by name: type, current depth and limits for local "
                    + "queues, the target of aliases and remote queues. `SYSTEM.*` queues are left out unless "
                    + "`includeSystem=true`.\n\n"
                    + "Uses the PCF command MQCMD_INQUIRE_Q, which needs more than queue access: dsp on the queue "
                    + "manager, put and inq on SYSTEM.ADMIN.COMMAND.QUEUE, get and dsp on "
                    + "SYSTEM.DEFAULT.MODEL.QUEUE. Without them the answer is 403 with that explanation; the other "
                    + "endpoints still work. Queues the MQ user may not display (no dsp) are left out of the list "
                    + "by the queue manager itself.",
            tags = "queues",
            queryParams = {
                    @OpenApiParam(name = "name",
                            description = "Queue name or generic name with a trailing `*` (default `*`)",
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
        String name = ctx.queryParam("name");
        String pattern = name == null || name.isBlank() ? "*" : name.trim();
        // имя MQ: до 48 символов из A-Z a-z 0-9 . _ / %, звёздочка — только в конце (generic-имя)
        if (!pattern.matches("[A-Za-z0-9._/%]{1,48}|[A-Za-z0-9._/%]{0,47}\\*")) {
            throw new BadInput("name must be a queue name or a generic name with a trailing '*' "
                    + "(letters, digits, '.', '_', '/', '%'; up to 48 characters), got: " + name);
        }
        boolean includeSystem = Params.boolQuery(ctx, "includeSystem");
        List<MqService.QueueSummary> queues = mq.listQueues(pattern).stream()
                .filter(q -> includeSystem || !q.name().startsWith("SYSTEM."))
                .toList();
        ctx.json(new QueueListResponse(pattern, queues.size(), queues));
    }

    @OpenApi(
            path = "/queues/{queue}",
            methods = HttpMethod.GET,
            operationId = "getQueue",
            summary = "Queue attributes",
            description = "Current depth, limits, open counts and inhibit flags. Local queues only — "
                    + "remote queues and aliases cannot be inquired and return 400.",
            tags = "queues",
            pathParams = @OpenApiParam(name = "queue", description = "Queue name", required = true,
                    example = "DEV.QUEUE.1"),
            responses = {
                    @OpenApiResponse(status = "200", content = @OpenApiContent(from = QueueInfoResponse.class)),
                    @OpenApiResponse(status = "400", description = "Not a local queue (remote or alias)",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "Not authorized for this queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "No such queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "502", description = "Queue manager unavailable",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void queueInfo(Context ctx) throws MQException, IOException {
        String queue = ctx.pathParam("queue");
        MqService.QueueInfo info = mq.queueInfo(queue);
        ctx.json(new QueueInfoResponse(queue, info.depth(), info.maxDepth(), info.maxMessageLength(),
                info.openInputCount(), info.openOutputCount(), info.getInhibited(), info.putInhibited()));
    }

    @OpenApi(
            path = "/queues/{queue}/messages",
            methods = HttpMethod.GET,
            operationId = "browseMessages",
            summary = "Browse a queue without consuming messages",
            description = "Returns MQMD fields, RFH2/JMS properties and a text preview per message. "
                    + "Only the first 32 KB of each message is read — enough for the preview and properties; "
                    + "`bodyLength` is still the full length. The full body is served by "
                    + "GET /queues/{queue}/messages/{messageId}.\n\n"
                    + "`correlationId` keeps only the messages with that CorrelId; the queue manager does the "
                    + "matching, so it stays fast on deep queues.\n\n"
                    + "Message order is whatever MQ delivers — with the default MSGDLVSQ(PRIORITY) "
                    + "higher-priority messages come first, not the order they were put.\n\n"
                    + "Paging: while `moreAvailable` is true, repeat the call with `after=<nextAfter>`.",
            tags = "queues",
            pathParams = @OpenApiParam(name = "queue", description = "Queue name", required = true,
                    example = "DEV.QUEUE.1"),
            queryParams = {
                    @OpenApiParam(name = "limit", type = Integer.class,
                            description = "Maximum messages in the response (1..1000, default 200)", example = "200"),
                    @OpenApiParam(name = "after",
                            description = "MsgId of the last message of the previous page (the `nextAfter` field). "
                                    + "404 if that message is no longer in the queue."),
                    @OpenApiParam(name = "correlationId",
                            description = "Only messages with this CorrelId (hex, up to 48 characters)")
            },
            responses = {
                    @OpenApiResponse(status = "200", content = @OpenApiContent(from = BrowseResponse.class)),
                    @OpenApiResponse(status = "400", description = "Invalid limit or after, or not a local queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "Not authorized for this queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "No such queue, or the `after` message is gone",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "502", description = "Queue manager unavailable",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void browse(Context ctx) throws MQException, IOException {
        String queue = ctx.pathParam("queue");
        int limit = Params.intQuery(ctx, "limit", DEFAULT_BROWSE_LIMIT, 1, MAX_BROWSE_LIMIT);
        String afterHex = ctx.queryParam("after");
        byte[] after = afterHex == null || afterHex.isBlank() ? null : HeaderCodec.parseId(afterHex, "after");
        byte[] correlationId = Params.idQuery(ctx, "correlationId");

        MqService.BrowseResult r = mq.browse(queue, limit, after, correlationId);
        List<MessageSummary> messages = new ArrayList<>(r.messages().size());
        for (StoredMessage m : r.messages()) messages.add(toSummary(m));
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
            summary = "Put a message on a queue",
            description = "The request body becomes the message body: text is transcoded from the request "
                    + "charset into `X-MQ-Character-Set` (default 1208 = UTF-8); `application/octet-stream` "
                    + "or `X-MQ-Format: NONE` passes bytes through untouched.\n\n"
                    + "RFH2 properties come from `X-MQ-Usr-<name>` headers, `X-MQ-Prop-<folder.name>` for "
                    + "non-usr folders, or `X-MQ-Properties` (a JSON object — preferred for automation, "
                    + "because HTTP header *names* are case-insensitive while MQ property names are not).\n\n"
                    + "The `Location` response header points at the created message.",
            tags = "queues",
            pathParams = @OpenApiParam(name = "queue", description = "Queue name", required = true,
                    example = "DEV.QUEUE.1"),
            headers = {
                    @OpenApiParam(name = "X-MQ-Message-Type",
                            description = "DATAGRAM (default) / REQUEST / REPLY / REPORT, or a numeric MQMT value",
                            example = "DATAGRAM"),
                    @OpenApiParam(name = "X-MQ-Format",
                            description = "Body format, up to 8 characters; NONE = binary (default MQSTR)",
                            example = "MQSTR"),
                    @OpenApiParam(name = "X-MQ-Character-Set", type = Integer.class,
                            description = "Body CCSID (default 1208)", example = "1208"),
                    @OpenApiParam(name = "X-MQ-Encoding", type = Integer.class, description = "MQMD Encoding"),
                    @OpenApiParam(name = "X-MQ-Message-Id",
                            description = "Hex, up to 48 characters (24 bytes); MQ generates one when omitted"),
                    @OpenApiParam(name = "X-MQ-Correlation-Id", description = "Hex, up to 48 characters (24 bytes)"),
                    @OpenApiParam(name = "X-MQ-Reply-To-Queue",
                            description = "MQMD ReplyToQ — MQ requires it when the message type is REQUEST",
                            example = "DEV.QUEUE.3"),
                    @OpenApiParam(name = "X-MQ-Reply-To-Queue-Manager", description = "MQMD ReplyToQMgr"),
                    @OpenApiParam(name = "X-MQ-Priority", type = Integer.class, description = "0–9"),
                    @OpenApiParam(name = "X-MQ-Persistence", type = Integer.class,
                            description = "0 = not persistent, 1 = persistent, 2 = queue default"),
                    @OpenApiParam(name = "X-MQ-Expiry", type = Integer.class,
                            description = "Tenths of a second; -1 = unlimited"),
                    @OpenApiParam(name = "X-MQ-Properties",
                            description = "RFH2 properties as one JSON object; dotted keys go to their native folders",
                            example = "{\"operation\":\"CreateOrder\"}")
            },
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
                    @OpenApiResponse(status = "201", description = "Message put; `Location` points at it",
                            content = @OpenApiContent(from = PutResponse.class)),
                    @OpenApiResponse(status = "400",
                            description = "Invalid X-MQ-* header, or MQ rejected an MQMD field",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "Not authorized for this queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "No such queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "409", description = "Queue full or put inhibited",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "413", description = "Message exceeds MAXMSGL of queue, channel or QM",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "502", description = "Queue manager unavailable",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void put(Context ctx) throws MQException, IOException {
        String queue = ctx.pathParam("queue");
        PutOptions opts = parsePutOptions(ctx);
        byte[] body = requestBodyBytes(ctx, opts);
        MqService.PutResult r = mq.put(queue, Messages.build(body, opts));
        String messageId = Messages.hex(r.messageId());
        ctx.header("Location", "/queues/" + URLEncoder.encode(queue, StandardCharsets.UTF_8)
                + "/messages/" + messageId);
        ctx.status(HttpStatus.CREATED);
        ctx.json(new PutResponse(queue, messageId, Messages.hex(r.correlationId())));
        log.info("PUT {}: msgId={}", queue, messageId);
    }

    @OpenApi(
            path = "/queues/{queue}/messages/{messageId}",
            methods = HttpMethod.GET,
            operationId = "getMessage",
            summary = "Read one message by MsgId, without consuming it",
            description = "The message body is the response body: text is transcoded to UTF-8 and the "
                    + "`Content-Type` is sniffed from the content; binary comes as `application/octet-stream`. "
                    + "`?raw=true` returns the bytes exactly as stored.\n\n"
                    + "MQMD fields and RFH2 properties come back as `X-MQ-*` response headers — the same names "
                    + "POST accepts, so copying them reproduces the message. If the properties do not fit the "
                    + "header budget, `X-MQ-Properties-Omitted` says so and the full set is available from the "
                    + "browse endpoint.",
            tags = "queues",
            pathParams = {
                    @OpenApiParam(name = "queue", description = "Queue name", required = true, example = "DEV.QUEUE.1"),
                    @OpenApiParam(name = "messageId", description = "MsgId in hex (48 characters)", required = true)
            },
            queryParams = @OpenApiParam(name = "raw", type = Boolean.class,
                    description = "true — return the raw bytes as application/octet-stream, no transcoding"),
            responses = {
                    @OpenApiResponse(status = "200", description = "Message body; metadata in X-MQ-* headers",
                            headers = {
                                    @OpenApiParam(name = "X-MQ-Message-Id", description = "MsgId in hex"),
                                    @OpenApiParam(name = "X-MQ-Correlation-Id", description = "CorrelId in hex"),
                                    @OpenApiParam(name = "X-MQ-Message-Type",
                                            description = "DATAGRAM / REQUEST / REPLY / REPORT"),
                                    @OpenApiParam(name = "X-MQ-Format",
                                            description = "Format of the body itself, e.g. MQSTR"),
                                    @OpenApiParam(name = "X-MQ-Mqmd-Format",
                                            description = "MQMD format on the wire: MQHRF2 when the message carries "
                                                    + "an RFH2 header, MQDEAD for dead-letter messages"),
                                    @OpenApiParam(name = "X-MQ-Character-Set", description = "Body CCSID"),
                                    @OpenApiParam(name = "X-MQ-Encoding", description = "MQMD Encoding"),
                                    @OpenApiParam(name = "X-MQ-Priority", description = "0–9"),
                                    @OpenApiParam(name = "X-MQ-Persistence", description = "0 or 1"),
                                    @OpenApiParam(name = "X-MQ-Expiry",
                                            description = "Tenths of a second, -1 = unlimited"),
                                    @OpenApiParam(name = "X-MQ-Put-DateTime", description = "ISO-8601 put timestamp"),
                                    @OpenApiParam(name = "X-MQ-Reply-To-Queue", description = "MQMD ReplyToQ"),
                                    @OpenApiParam(name = "X-MQ-Reply-To-Queue-Manager",
                                            description = "MQMD ReplyToQMgr"),
                                    @OpenApiParam(name = "X-MQ-User-Id", description = "MQMD UserIdentifier"),
                                    @OpenApiParam(name = "X-MQ-Put-Appl-Name", description = "MQMD PutApplName"),
                                    @OpenApiParam(name = "X-MQ-Body-Truncated",
                                            description = "Present when the body was capped"),
                                    @OpenApiParam(name = "X-MQ-Usr-{name}",
                                            description = "One header per usr-folder property"),
                                    @OpenApiParam(name = "X-MQ-Prop-{folder.name}",
                                            description = "One header per property of a non-usr folder "
                                                    + "(jms.*, mcd.*, dlh.*)"),
                                    @OpenApiParam(name = "X-MQ-Properties",
                                            description = "All properties as one JSON object, names case-exact"),
                                    @OpenApiParam(name = "X-MQ-Encoded-Headers",
                                            description = "Comma-separated names of headers whose values are "
                                                    + "URL-encoded because they are not ASCII"),
                                    @OpenApiParam(name = "X-MQ-Properties-Omitted",
                                            description = "Present when properties exceeded the header budget")
                            },
                            content = {
                                    @OpenApiContent(mimeType = "application/json", type = "object"),
                                    @OpenApiContent(mimeType = "application/xml", type = "string"),
                                    @OpenApiContent(mimeType = "text/plain", type = "string"),
                                    @OpenApiContent(mimeType = "application/octet-stream", type = "string",
                                            format = "binary")
                            }),
                    @OpenApiResponse(status = "400", description = "messageId is not valid hex, or invalid raw value",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "Not authorized for this queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "No such queue, or no message with that MsgId",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "502", description = "Queue manager unavailable",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void getMessage(Context ctx) throws MQException, IOException {
        StoredMessage m = mq.getByMessageId(ctx.pathParam("queue"),
                HeaderCodec.parseId(ctx.pathParam("messageId"), "messageId"), false);
        respondMessage(ctx, m);
    }

    @OpenApi(
            path = "/queues/{queue}/messages/{messageId}",
            methods = HttpMethod.DELETE,
            operationId = "consumeMessage",
            summary = "Consume one message by MsgId (destructive get)",
            description = "Identical to the GET form, but the message is removed from the queue. "
                    + "The response is the message itself, so nothing is lost.",
            tags = "queues",
            pathParams = {
                    @OpenApiParam(name = "queue", description = "Queue name", required = true, example = "DEV.QUEUE.1"),
                    @OpenApiParam(name = "messageId", description = "MsgId in hex (48 characters)", required = true)
            },
            queryParams = @OpenApiParam(name = "raw", type = Boolean.class,
                    description = "true — return the raw bytes as application/octet-stream, no transcoding"),
            responses = {
                    @OpenApiResponse(status = "200", description = "The consumed message; metadata in X-MQ-* headers",
                            content = {
                                    @OpenApiContent(mimeType = "application/json", type = "object"),
                                    @OpenApiContent(mimeType = "application/xml", type = "string"),
                                    @OpenApiContent(mimeType = "text/plain", type = "string"),
                                    @OpenApiContent(mimeType = "application/octet-stream", type = "string",
                                            format = "binary")
                            }),
                    @OpenApiResponse(status = "400", description = "messageId is not valid hex",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "Not authorized for this queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "No such queue, or no message with that MsgId",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "409", description = "Queue held exclusively, or get inhibited",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "502", description = "Queue manager unavailable",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void consumeMessage(Context ctx) throws MQException, IOException {
        String queue = ctx.pathParam("queue");
        StoredMessage m = mq.getByMessageId(queue, HeaderCodec.parseId(ctx.pathParam("messageId"), "messageId"), true);
        respondMessage(ctx, m);
        log.info("CONSUME {}: msgId={}", queue, Messages.hex(m.messageId()));
    }

    @OpenApi(
            path = "/queues/{queue}/messages/next",
            methods = HttpMethod.GET,
            operationId = "peekNextMessage",
            summary = "Wait for the next message and read it, without consuming it",
            description = "The first message of the queue — or the first with `correlationId` — as the response "
                    + "body with `X-MQ-*` headers, exactly like GET /queues/{queue}/messages/{messageId}. "
                    + "With `waitSeconds` the call waits for a message to arrive: the way for a test to wait "
                    + "until the system under test has put something.\n\n"
                    + "Nothing within the wait: 404 with MQRC_NO_MSG_AVAILABLE.",
            tags = "queues",
            pathParams = @OpenApiParam(name = "queue", description = "Queue name", required = true,
                    example = "DEV.QUEUE.1"),
            queryParams = {
                    @OpenApiParam(name = "waitSeconds", type = Integer.class,
                            description = "How long to wait for a message, 0..300 (default 0 — do not wait)",
                            example = "10"),
                    @OpenApiParam(name = "correlationId",
                            description = "Only a message with this CorrelId (hex, up to 48 characters)"),
                    @OpenApiParam(name = "raw", type = Boolean.class,
                            description = "true — return the raw bytes as application/octet-stream, no transcoding")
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
                    @OpenApiResponse(status = "400", description = "Invalid waitSeconds, correlationId or raw",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "Not authorized for this queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "No such queue, or no message within waitSeconds",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "502", description = "Queue manager unavailable",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void peekNext(Context ctx) throws MQException, IOException {
        next(ctx, false);
    }

    @OpenApi(
            path = "/queues/{queue}/messages/next",
            methods = HttpMethod.DELETE,
            operationId = "consumeNextMessage",
            summary = "Wait for the next message and consume it",
            description = "Takes the first message of the queue — or the first with `correlationId` — off the "
                    + "queue and returns it like GET /queues/{queue}/messages/{messageId}. With `waitSeconds` "
                    + "the call waits for a message to arrive.\n\n"
                    + "Typical test step: put a request, then `DELETE .../messages/next?correlationId=<MsgId>"
                    + "&waitSeconds=30` on the reply queue.",
            tags = "queues",
            pathParams = @OpenApiParam(name = "queue", description = "Queue name", required = true,
                    example = "DEV.QUEUE.1"),
            queryParams = {
                    @OpenApiParam(name = "waitSeconds", type = Integer.class,
                            description = "How long to wait for a message, 0..300 (default 0 — do not wait)",
                            example = "10"),
                    @OpenApiParam(name = "correlationId",
                            description = "Only a message with this CorrelId (hex, up to 48 characters)"),
                    @OpenApiParam(name = "raw", type = Boolean.class,
                            description = "true — return the raw bytes as application/octet-stream, no transcoding")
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
                    @OpenApiResponse(status = "400", description = "Invalid waitSeconds, correlationId or raw",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "Not authorized for this queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "No such queue, or no message within waitSeconds",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "409", description = "Queue held exclusively, or get inhibited",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "502", description = "Queue manager unavailable",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void consumeNext(Context ctx) throws MQException, IOException {
        next(ctx, true);
    }

    private void next(Context ctx, boolean destructive) throws MQException, IOException {
        String queue = ctx.pathParam("queue");
        int wait = Params.intQuery(ctx, "waitSeconds", 0, 0, MAX_WAIT_SECONDS);
        byte[] correlationId = Params.idQuery(ctx, "correlationId");
        Params.boolQuery(ctx, "raw"); // проверить до ожидания: битый параметр не должен стоить 300 секунд
        StoredMessage m;
        try {
            m = mq.next(queue, correlationId, wait, destructive);
        } catch (MQException e) {
            if (e.reasonCode != MQConstants.MQRC_NO_MSG_AVAILABLE) throw e;
            ctx.status(HttpStatus.NOT_FOUND);
            ctx.json(new ErrorResponse("Not found", "MQRC_NO_MSG_AVAILABLE", e.completionCode, e.reasonCode,
                    "No message" + (correlationId == null ? "" : " with CorrelId=" + Messages.hex(correlationId))
                            + " on " + queue + (wait > 0 ? " within " + wait + " s" : "")));
            return;
        }
        respondMessage(ctx, m);
        log.info("{} NEXT {}: msgId={}", destructive ? "CONSUME" : "PEEK", queue, Messages.hex(m.messageId()));
    }

    @OpenApi(
            path = "/queues/{queue}/messages",
            methods = HttpMethod.DELETE,
            operationId = "purgeQueue",
            summary = "Purge a queue (destructive, irreversible)",
            description = "Destructive get of every message without transferring bodies over the network "
                    + "(truncated get with a zero buffer), so clearing tens of thousands of messages takes "
                    + "seconds. The iteration count is bounded by the depth at start; anything produced during "
                    + "the purge is reported in `remaining`.",
            tags = "queues",
            pathParams = @OpenApiParam(name = "queue", description = "Queue name", required = true,
                    example = "DEV.QUEUE.1"),
            responses = {
                    @OpenApiResponse(status = "200", content = @OpenApiContent(from = PurgeResponse.class)),
                    @OpenApiResponse(status = "400", description = "Not a local queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "Not authorized for this queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "No such queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "409", description = "Queue held exclusively, or get inhibited",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "502", description = "Queue manager unavailable",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void purge(Context ctx) throws MQException, IOException {
        String queue = ctx.pathParam("queue");
        MqService.PurgeResult r = mq.purge(queue);
        ctx.json(new PurgeResponse(queue, r.purged(), r.remaining()));
        log.info("PURGE {}: purged={} remaining={}", queue, r.purged(), r.remaining());
    }

    @OpenApi(
            path = "/rpc",
            methods = HttpMethod.POST,
            operationId = "requestReply",
            summary = "Synchronous request-reply over a pair of queues",
            description = "Puts the body and `X-MQ-*` headers (exactly as POST /queues/{queue}/messages does) "
                    + "on `requestQueue`, then waits for the correlated reply on `replyQueue`. ReplyToQ is set "
                    + "to `replyQueue` automatically and the message type defaults to REQUEST.\n\n"
                    + "`correlation=msgId` (default, the MQ standard) matches the reply by "
                    + "CorrelId = request MsgId. `correlation=corrId` (passthrough) matches by "
                    + "CorrelId = request CorrelId; it requires `X-MQ-Correlation-Id` and sends the request with "
                    + "MQRO_PASS_CORREL_ID so that report-honoring integrations reply as expected.\n\n"
                    + "On timeout the request is already on the queue — see the 504 response headers.",
            tags = "queues",
            queryParams = {
                    @OpenApiParam(name = "requestQueue", description = "Queue to put the request on",
                            required = true, example = "APP.REQUEST.Q"),
                    @OpenApiParam(name = "replyQueue", description = "Queue to wait for the reply on",
                            required = true, example = "APP.REPLY.Q"),
                    @OpenApiParam(name = "timeoutSeconds", type = Integer.class,
                            description = "Reply timeout, 1..300 (default 30)", example = "30"),
                    @OpenApiParam(name = "correlation", description = "msgId (default) or corrId", example = "msgId")
            },
            headers = {
                    @OpenApiParam(name = "X-MQ-Properties",
                            description = "RFH2 properties as one JSON object — this is how the integration "
                                    + "(or a mq-workbench responder) picks the operation",
                            example = "{\"operation\":\"CreateOrder\"}"),
                    @OpenApiParam(name = "X-MQ-Correlation-Id",
                            description = "Hex, up to 48 characters; required when correlation=corrId"),
                    @OpenApiParam(name = "X-MQ-Message-Type",
                            description = "REQUEST by default; override only if the integration expects otherwise"),
                    @OpenApiParam(name = "X-MQ-Format", description = "Body format (default MQSTR)"),
                    @OpenApiParam(name = "X-MQ-Character-Set", type = Integer.class,
                            description = "Body CCSID (default 1208)"),
                    @OpenApiParam(name = "X-MQ-Reply-To-Queue",
                            description = "Overrides MQMD ReplyToQ if the integration must answer elsewhere"),
                    @OpenApiParam(name = "X-MQ-Priority", type = Integer.class, description = "0–9"),
                    @OpenApiParam(name = "X-MQ-Persistence", type = Integer.class, description = "0 / 1 / 2"),
                    @OpenApiParam(name = "X-MQ-Expiry", type = Integer.class,
                            description = "Tenths of a second; -1 = unlimited")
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
                    @OpenApiResponse(status = "200",
                            description = "The integration's reply: body plus X-MQ-* headers",
                            headers = {
                                    @OpenApiParam(name = "X-MQ-Request-Message-Id",
                                            description = "MsgId of the request that was put"),
                                    @OpenApiParam(name = "X-MQ-Message-Id", description = "MsgId of the reply"),
                                    @OpenApiParam(name = "X-MQ-Correlation-Id", description = "CorrelId of the reply")
                            },
                            content = {
                                    @OpenApiContent(mimeType = "application/json", type = "object"),
                                    @OpenApiContent(mimeType = "application/xml", type = "string"),
                                    @OpenApiContent(mimeType = "text/plain", type = "string"),
                                    @OpenApiContent(mimeType = "application/octet-stream", type = "string",
                                            format = "binary")
                            }),
                    @OpenApiResponse(status = "400",
                            description = "Missing requestQueue/replyQueue, unknown correlation mode, invalid header",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "403", description = "Not authorized for one of the queues",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "404", description = "No such request or reply queue",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "409", description = "Reply queue held exclusively, or get inhibited",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "502", description = "Queue manager unavailable",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "504",
                            description = "No reply within timeoutSeconds. The request is already on requestQueue: "
                                    + "its MsgId is in X-MQ-Request-Message-Id and the awaited CorrelId is in "
                                    + "X-MQ-Correlation-Id, so the reply can still be collected later.",
                            headers = {
                                    @OpenApiParam(name = "X-MQ-Request-Message-Id",
                                            description = "MsgId of the request that was put"),
                                    @OpenApiParam(name = "X-MQ-Correlation-Id",
                                            description = "CorrelId the service waited for")
                            },
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    void rpc(Context ctx) throws MQException, IOException {
        String requestQueue = Params.requireQuery(ctx, "requestQueue");
        String replyQueue = Params.requireQuery(ctx, "replyQueue");
        int timeout = Params.intQuery(ctx, "timeoutSeconds", DEFAULT_RPC_TIMEOUT_SECONDS, 1, MAX_RPC_TIMEOUT_SECONDS);
        String correlation = ctx.queryParam("correlation");
        boolean byCorrelId = "corrId".equalsIgnoreCase(correlation);
        if (correlation != null && !correlation.isBlank() && !byCorrelId
                && !"msgId".equalsIgnoreCase(correlation)) {
            throw new BadInput("correlation must be msgId (reply CorrelId = request MsgId, the MQ standard) "
                    + "or corrId (passthrough), got: " + correlation);
        }
        PutOptions opts = parsePutOptions(ctx);
        if (byCorrelId && opts.correlationId() == null) {
            throw new BadInput("correlation=corrId requires the X-MQ-Correlation-Id header");
        }
        byte[] body = requestBodyBytes(ctx, opts);
        MQMessage request = Messages.build(body, opts);
        if (opts.replyToQueue() == null) request.replyToQueueName = replyQueue;
        if (opts.messageType() == null) request.messageType = MQConstants.MQMT_REQUEST;

        MqService.RpcResult r = mq.rpc(requestQueue, replyQueue, request, byCorrelId, timeout);
        ctx.header("X-MQ-Request-Message-Id", Messages.hex(r.requestMessageId()));
        if (r.reply() == null) {
            // машиночитаемая корреляция: по этому CorrelId ответ можно добрать позже
            ctx.header("X-MQ-Correlation-Id", Messages.hex(r.correlationUsed()));
            ctx.status(HttpStatus.GATEWAY_TIMEOUT);
            ctx.json(new ErrorResponse("RPC timeout",
                    "No reply with CorrelId=" + Messages.hex(r.correlationUsed()) + " arrived on " + replyQueue
                            + " within " + timeout + "s; the request is on " + requestQueue
                            + " with MsgId=" + Messages.hex(r.requestMessageId()),
                    null, null, null));
            log.info("RPC {} -> {}: timed out after {}s", requestQueue, replyQueue, timeout);
            return;
        }
        respondMessage(ctx, r.reply());
        log.info("RPC {} -> {}: reply msgId={}", requestQueue, replyQueue, Messages.hex(r.reply().messageId()));
    }

    // ---------- разбор запроса ----------

    private static PutOptions parsePutOptions(Context ctx) {
        return HeaderCodec.parsePutOptions(HeaderCodec.caseInsensitive(ctx.headerMap()));
    }

    private static byte[] requestBodyBytes(Context ctx, PutOptions opts) {
        return HeaderCodec.requestBody(ctx.bodyAsBytes(), ctx.contentType(), opts);
    }

    // ---------- формирование ответа ----------

    /** Одно сообщение: тело — телом HTTP-ответа, MQMD и свойства — заголовками X-MQ-*. */
    private static void respondMessage(Context ctx, StoredMessage m) {
        boolean raw = Params.boolQuery(ctx, "raw"); // разобрать до записи ответа, чтобы 400 не ушёл вместе с телом
        HeaderCodec.messageHeaders(m).forEach(ctx::header);
        if (raw) {
            ctx.contentType("application/octet-stream");
            ctx.result(m.body());
            return;
        }
        String text = Messages.tryDecodeText(m.body(), m.bodyCharacterSet(), m.bodyEncoding());
        if (text == null) {
            ctx.contentType("application/octet-stream");
            ctx.result(m.body());
        } else {
            ctx.contentType(HeaderCodec.sniffContentType(text) + "; charset=utf-8");
            ctx.result(text);
        }
    }

    private static MessageSummary toSummary(StoredMessage m) {
        String preview = Messages.tryDecodeText(m.body(), m.bodyCharacterSet(), m.bodyEncoding());
        boolean previewTruncated = false;
        if (preview != null && preview.length() > PREVIEW_CHARS) {
            preview = preview.substring(0, PREVIEW_CHARS);
            previewTruncated = true;
        }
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

    public record BrowseResponse(
            String queue,
            int depth,
            int returned,
            boolean moreAvailable,
            /** MsgId для параметра after следующей страницы; null, когда продолжения нет. */
            String nextAfter,
            List<MessageSummary> messages) {}

    public record MessageSummary(
            String messageId,
            String correlationId,
            String messageType,
            /** Формат MQMD на проводе (MQHRF2/MQDEAD/MQSTR) — то же, что заголовок X-MQ-Mqmd-Format. */
            String mqmdFormat,
            /** Формат тела после снятия заголовков — то же, что заголовок X-MQ-Format. */
            String bodyFormat,
            int characterSet,
            int encoding,
            int priority,
            int persistence,
            int expiry,
            String putDateTime,
            String replyToQueue,
            String replyToQueueManager,
            String userId,
            String putApplicationName,
            @OpenApiDescription("Full body length in bytes, after RFH2/MQDLH headers")
            int bodyLength,
            @OpenApiDescription("Only the first 32 KB of the message was read for the listing; the full body "
                    + "comes from GET /queues/{queue}/messages/{messageId}")
            boolean bodyTruncated,
            @OpenApiDescription("RFH2 properties: usr folder under their own names, other folders as folder.name")
            Map<String, String> properties,
            @OpenApiDescription("First 2000 characters of a text body, transcoded to UTF-8; null for binary")
            String bodyPreview,
            boolean bodyPreviewTruncated) {}

    public record QueueListResponse(
            @OpenApiDescription("The name pattern that was used")
            String filter,
            int returned,
            List<MqService.QueueSummary> queues) {}

    public record PutResponse(String queue, String messageId, String correlationId) {}

    public record PurgeResponse(String queue, int purged, int remaining) {}

    public record QueueInfoResponse(String queue, int depth, int maxDepth, int maxMessageLength,
                                    int openInputCount, int openOutputCount,
                                    boolean getInhibited, boolean putInhibited) {}
}
