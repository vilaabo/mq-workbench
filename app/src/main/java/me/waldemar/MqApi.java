package me.waldemar;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.ibm.mq.MQException;
import com.ibm.mq.MQMessage;
import com.ibm.mq.constants.MQConstants;
import io.javalin.Javalin;
import io.javalin.http.Context;
import io.javalin.http.HttpStatus;
import io.javalin.json.JavalinJackson;
import io.javalin.openapi.HttpMethod;
import io.javalin.openapi.OpenApi;
import io.javalin.openapi.OpenApiContent;
import io.javalin.openapi.OpenApiParam;
import io.javalin.openapi.OpenApiRequestBody;
import io.javalin.openapi.OpenApiResponse;
import io.javalin.openapi.plugin.OpenApiPlugin;
import io.javalin.openapi.plugin.swagger.SwaggerPlugin;
import io.javalin.security.RouteRole;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** HTTP-слой: маршруты, разбор X-MQ-* заголовков, маппинг ошибок MQ на HTTP-статусы. */
public class MqApi {

    private static final Logger log = LoggerFactory.getLogger(MqApi.class);

    /** Версия в OpenAPI-спеке и /health; держать в согласии с релизным тегом. */
    static final String API_VERSION = "1.3.0";

    private static final int DEFAULT_BROWSE_LIMIT = 200;
    private static final int MAX_BROWSE_LIMIT = 1_000;
    private static final int PREVIEW_CHARS = 2_000;
    private static final int DEFAULT_RPC_TIMEOUT_SECONDS = 30;
    private static final int MAX_RPC_TIMEOUT_SECONDS = 300;
    private static final int MAX_ID_HEX_CHARS = 48;
    private static final int MAX_FORMAT_CHARS = 8;
    /** Запас к лимиту заголовков ответа: свыше него свойства деградируют предсказуемо. */
    private static final int PROPERTY_HEADER_BUDGET = 6 * 1024;
    private static final int RESPONSE_HEADER_SIZE = 32 * 1024;

    private static final String USR_HEADER_PREFIX = "X-MQ-Usr-";
    private static final String PROP_HEADER_PREFIX = "X-MQ-Prop-";
    private static final String PROPERTIES_HEADER = "X-MQ-Properties";

    /** JSON для значений HTTP-заголовков: только ASCII, не-ASCII символы экранируются \\uXXXX. */
    private static final ObjectMapper HEADER_JSON =
            JsonMapper.builder().enable(JsonWriteFeature.ESCAPE_NON_ASCII).build();

    private final AppConfig cfg;
    private final MqService mq;
    private final ResponderManager responders;

    MqApi(AppConfig cfg, MqService mq, ResponderManager responders) {
        this.cfg = cfg;
        this.mq = mq;
        this.responders = responders;
    }

    public static void main(String[] args) {
        AppConfig cfg;
        try {
            cfg = AppConfig.load(args);
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.err.println("Usage: --host=... --port=... --channel=... --qmgr=... "
                    + "[--user=... --password=... --api-port=8080 --api-token=... --responders=file.json]");
            System.err.println("The same settings are read from MQ_HOST/MQ_PORT/MQ_CHANNEL/MQ_QMGR/MQ_USER/"
                    + "MQ_PASSWORD/API_PORT/API_TOKEN/RESPONDERS_FILE and from a .env file in the working directory.");
            System.exit(2);
            return;
        }

        MqConnectionFactory factory = new MqConnectionFactory(cfg);
        ResponderStore store = cfg.respondersFile() == null || cfg.respondersFile().isBlank()
                ? null
                : new ResponderStore(Path.of(cfg.respondersFile()));
        ResponderManager responderManager = new ResponderManager(factory, store);
        MqApi api = new MqApi(cfg, new MqService(factory), responderManager);
        ApiSecurity security = new ApiSecurity(cfg.apiToken());

        Javalin app = createApp(api, security);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            // незакоммиченные сообщения откатываются и остаются в очереди; файл респондеров не трогается
            responderManager.stopAll();
        }, "responders-shutdown"));

        app.start(cfg.apiPort());

        responderManager.startFromStore();

        log.info("mq-workbench {} — {} at {}:{} (channel {}), API port {}",
                API_VERSION, cfg.qmgr(), cfg.host(), cfg.port(), cfg.channel(), cfg.apiPort());
        log.info("  Swagger UI: http://localhost:{}/swagger (spec: /openapi.json)", cfg.apiPort());
        if (store != null) {
            log.info("  responders are saved to {} and restored on start", store.file().toAbsolutePath());
        } else {
            log.warn("  responders live in memory only — set RESPONDERS_FILE to keep them across restarts");
        }
        if (security.tokenRequired()) {
            log.info("  API token required: Authorization: Bearer <API_TOKEN> (/health and the docs stay open)");
        } else {
            log.warn("  NO API TOKEN — anyone who can reach this port can read, put and purge queues. "
                    + "Set API_TOKEN on any shared host.");
        }
    }

    /** Javalin со всеми маршрутами, без запуска: main стартует его на порту из конфига, тесты — на случайном. */
    static Javalin createApp(MqApi api, ApiSecurity security) {
        Javalin app = Javalin.create(config -> {
            config.showJavalinBanner = false;
            config.useVirtualThreads = true; // RPC блокирует поток до 300 с — Loom делает это дешёвым
            // без этого /queues/{q}/messages/ (пустой messageId) матчится на коллекцию,
            // и DELETE с оборванным id очистил бы всю очередь вместо 404
            config.router.ignoreTrailingSlashes = false;
            config.http.maxRequestSize = 32L * 1024 * 1024;
            config.jetty.modifyHttpConfiguration(http -> http.setResponseHeaderSize(RESPONSE_HEADER_SIZE));
            config.jsonMapper(new JavalinJackson().updateMapper(m -> m
                    .enable(SerializationFeature.INDENT_OUTPUT)
                    // лишние поля в теле (например, скопированный вывод GET /responders) не должны ронять запрос
                    .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)));
            config.registerPlugin(new OpenApiPlugin(openApi -> openApi
                    .withDocumentationPath("/openapi.json")
                    .withRoles(ApiSecurity.Access.PUBLIC)
                    .withDefinitionConfiguration((version, definition) -> {
                        definition
                                .withInfo(info -> {
                                    info.setTitle("mq-workbench");
                                    info.setVersion(API_VERSION);
                                    info.setDescription(OpenApiDocs.description(security.tokenRequired()));
                                    info.withLicense(license -> {
                                        license.setName("MIT");
                                        // identifier появился только в OpenAPI 3.1; спека 3.0.3 допускает url
                                        license.setUrl("https://opensource.org/licenses/MIT");
                                    });
                                })
                                // относительный адрес: «Try it out» идёт туда же, откуда открыт Swagger UI,
                                // а не на localhost машины, где открыт браузер
                                .withServer(server -> {
                                    server.setUrl("/");
                                    server.setDescription("This mq-workbench instance");
                                })
                                .withDefinitionProcessor(spec -> OpenApiDocs.process(spec, security.tokenRequired()));
                        if (security.tokenRequired()) {
                            definition.withSecurity(sec -> sec
                                    .withBearerAuth(ApiSecurity.SCHEME_NAME)
                                    .withGlobalSecurity(ApiSecurity.SCHEME_NAME));
                        }
                    })));
            config.registerPlugin(new SwaggerPlugin(swagger -> {
                swagger.setDocumentationPath("/openapi.json");
                swagger.setUiPath("/swagger");
                swagger.setRoles(new RouteRole[]{ApiSecurity.Access.PUBLIC});
                swagger.setTitle("mq-workbench API");
                swagger.setVersion(OpenApiDocs.SWAGGER_UI_VERSION);
                // разделы в порядке из спецификации (очереди, респондеры, сервис), а не по алфавиту.
                // Значение вставляется в JS страницы как есть (дефолт — "'alpha'" с кавычками),
                // поэтому здесь JS-выражение null, а не пустая строка — та ломает страницу
                swagger.setTagsSorter("null");
                // иначе браузер отправляет адрес спецификации внутреннего стенда на validator.swagger.io
                swagger.setValidatorUrl("none");
            }));
        });

        app.beforeMatched(security::check);

        app.get("/health", api::health, ApiSecurity.Access.PUBLIC);
        app.get("/queues/{queue}", api::queueInfo);
        app.get("/queues/{queue}/messages", api::browse);
        app.post("/queues/{queue}/messages", api::put);
        app.get("/queues/{queue}/messages/{messageId}", api::getMessage);
        app.delete("/queues/{queue}/messages/{messageId}", api::consumeMessage);
        app.delete("/queues/{queue}/messages", api::purge);
        app.post("/rpc", api::rpc);
        app.post("/responders", api::createResponder);
        app.get("/responders", api::listResponders);
        app.put("/responders/{name}", api::putResponder);
        app.get("/responders/{name}", api::getResponder);
        app.delete("/responders/{name}", api::deleteResponder);
        app.get("/responders/{name}/journal", api::responderJournal);
        app.post("/responders/{name}/reset", api::resetResponder);

        app.exception(ResponderManager.QueueRejected.class, (e, ctx) -> {
            MQException mq = e.mqException;
            ctx.status(statusFor(mq.reasonCode));
            ctx.json(new ErrorResponse("MQ error", MQConstants.lookup(mq.reasonCode, "MQRC_.*"),
                    mq.completionCode, mq.reasonCode, e.getMessage()));
        });

        app.exception(ApiSecurity.Unauthorized.class, (e, ctx) -> {
            ctx.status(HttpStatus.UNAUTHORIZED);
            ctx.header("WWW-Authenticate", "Bearer realm=\"mq-workbench\"");
            ctx.json(new ErrorResponse("Unauthorized", e.getMessage(), null, null, null));
        });

        app.exception(ApiSecurity.CrossOriginRejected.class, (e, ctx) -> {
            ctx.status(HttpStatus.FORBIDDEN);
            ctx.json(new ErrorResponse("Forbidden", e.getMessage(), null, null, null));
        });

        app.exception(ResponderManager.Conflict.class, (e, ctx) -> {
            ctx.status(HttpStatus.CONFLICT);
            ctx.json(new ErrorResponse("Conflict", e.getMessage(), null, null, null));
        });

        app.exception(MqService.CursorNotFound.class, (e, ctx) -> {
            ctx.status(HttpStatus.NOT_FOUND);
            ctx.json(new ErrorResponse("Not found", e.getMessage(), null, null, null));
        });

        app.exception(IllegalArgumentException.class, (e, ctx) -> {
            ctx.status(HttpStatus.BAD_REQUEST);
            ctx.json(new ErrorResponse("Bad request", e.getMessage(), null, null, null));
        });

        app.exception(BadInput.class, (e, ctx) -> {
            ctx.status(HttpStatus.BAD_REQUEST);
            ctx.json(new ErrorResponse("Bad request", e.getMessage(), null, null, null));
        });

        app.exception(MQException.class, (e, ctx) -> {
            String reason = MQConstants.lookup(e.reasonCode, "MQRC_.*");
            ctx.status(statusFor(e.reasonCode));
            ctx.json(new ErrorResponse("MQ error", reason, e.completionCode, e.reasonCode,
                    e.getCause() == null ? null : e.getCause().getMessage()));
            log.warn("{} {}: {} (CC={} RC={})", ctx.method(), ctx.path(), reason, e.completionCode, e.reasonCode);
        });

        app.exception(IOException.class, (e, ctx) -> {
            ctx.status(HttpStatus.BAD_REQUEST);
            ctx.json(new ErrorResponse("I/O error", e.toString(), null, null, null));
        });

        app.exception(Exception.class, (e, ctx) -> {
            log.error("Unhandled error on {} {}", ctx.method(), ctx.path(), e);
            ctx.status(HttpStatus.INTERNAL_SERVER_ERROR);
            ctx.json(new ErrorResponse("Internal error", e.toString(), null, null, null));
        });

        return app;
    }

    // ---------- хендлеры ----------

    @OpenApi(
            path = "/health",
            methods = HttpMethod.GET,
            operationId = "getHealth",
            summary = "Check the queue manager connection",
            description = "Opens a connection to the queue manager and closes it immediately. "
                    + "MQ failures are reported with their symbolic reason name.",
            tags = "service",
            responses = {
                    @OpenApiResponse(status = "200", description = "Connection established",
                            content = @OpenApiContent(from = HealthResponse.class)),
                    @OpenApiResponse(status = "403", description = "MQ rejected the credentials (MQRC_NOT_AUTHORIZED)",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "502", description = "Queue manager, host or channel unavailable",
                            content = @OpenApiContent(from = ErrorResponse.class)),
                    @OpenApiResponse(status = "500", description = "Any other MQ reason code",
                            content = @OpenApiContent(from = ErrorResponse.class))
            })
    private void health(Context ctx) throws MQException, IOException {
        mq.ping();
        ctx.json(new HealthResponse("ok", cfg.qmgr(), cfg.host() + ":" + cfg.port(), API_VERSION));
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
    private void queueInfo(Context ctx) throws MQException, IOException {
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
                    + "Bodies are capped at 256 KB per message (`bodyTruncated`) and 64 MB per response; "
                    + "the full body is served by GET /queues/{queue}/messages/{messageId}.\n\n"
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
                                    + "404 if that message is no longer in the queue.")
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
    private void browse(Context ctx) throws MQException, IOException {
        String queue = ctx.pathParam("queue");
        int limit = intQuery(ctx, "limit", DEFAULT_BROWSE_LIMIT, 1, MAX_BROWSE_LIMIT);
        String afterHex = ctx.queryParam("after");
        byte[] after = afterHex == null || afterHex.isBlank() ? null : parseId(afterHex, "after");

        MqService.BrowseResult r = mq.browse(queue, limit, after);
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
    private void put(Context ctx) throws MQException, IOException {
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
    private void getMessage(Context ctx) throws MQException, IOException {
        StoredMessage m = mq.getByMessageId(ctx.pathParam("queue"),
                parseId(ctx.pathParam("messageId"), "messageId"), false);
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
    private void consumeMessage(Context ctx) throws MQException, IOException {
        String queue = ctx.pathParam("queue");
        StoredMessage m = mq.getByMessageId(queue, parseId(ctx.pathParam("messageId"), "messageId"), true);
        respondMessage(ctx, m);
        log.info("CONSUME {}: msgId={}", queue, Messages.hex(m.messageId()));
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
    private void purge(Context ctx) throws MQException, IOException {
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
    private void rpc(Context ctx) throws MQException, IOException {
        String requestQueue = requireQuery(ctx, "requestQueue");
        String replyQueue = requireQuery(ctx, "replyQueue");
        int timeout = intQuery(ctx, "timeoutSeconds", DEFAULT_RPC_TIMEOUT_SECONDS, 1, MAX_RPC_TIMEOUT_SECONDS);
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
    private void createResponder(Context ctx) {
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
    private void putResponder(Context ctx) {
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
    private void listResponders(Context ctx) {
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
    private void getResponder(Context ctx) {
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
    private void deleteResponder(Context ctx) {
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
    private void responderJournal(Context ctx) {
        String name = ctx.pathParam("name");
        int limit = intQuery(ctx, "limit", 50, 1, Responder.JOURNAL_CAPACITY);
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
    private void resetResponder(Context ctx) {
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

    // ---------- разбор запроса ----------

    private static PutOptions parsePutOptions(Context ctx) {
        Map<String, String> usr = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : ctx.headerMap().entrySet()) {
            String name = e.getKey();
            // X-MQ-Usr-<имя> — свойство папки usr, X-MQ-Prop-<папка.имя> — свойство чужой папки:
            // симметрично тому, что отдаёт respondMessage, чтобы реплей копированием заголовков работал
            if (startsWithIgnoreCase(name, USR_HEADER_PREFIX)) {
                usr.put(name.substring(USR_HEADER_PREFIX.length()), e.getValue());
            } else if (startsWithIgnoreCase(name, PROP_HEADER_PREFIX)) {
                usr.put(name.substring(PROP_HEADER_PREFIX.length()), e.getValue());
            }
        }
        // HTTP-клиенты вправе менять регистр ИМЁН заголовков (urllib шлёт X-Mq-Usr-Operation),
        // а имена свойств в MQ регистрозависимы. X-MQ-Properties с JSON-объектом в ЗНАЧЕНИИ
        // заголовка сохраняет регистр всегда и перекрывает одноимённые X-MQ-Usr-*/X-MQ-Prop-*.
        String propsJson = ctx.header(PROPERTIES_HEADER);
        if (propsJson != null && !propsJson.isBlank()) {
            try {
                JsonNode node = HEADER_JSON.readTree(propsJson);
                if (!node.isObject()) {
                    throw new BadInput(PROPERTIES_HEADER + " must be a JSON object with string values");
                }
                node.fields().forEachRemaining(f -> usr.put(f.getKey(),
                        f.getValue().isValueNode() ? f.getValue().asText() : f.getValue().toString()));
            } catch (JsonProcessingException e) {
                throw new BadInput(PROPERTIES_HEADER + ": invalid JSON — " + e.getOriginalMessage());
            }
        }

        String format = ctx.header("X-MQ-Format");
        if (format != null && !format.isBlank()) {
            if (format.trim().length() > MAX_FORMAT_CHARS) {
                throw new BadInput("X-MQ-Format: at most " + MAX_FORMAT_CHARS + " characters, got "
                        + format.trim().length());
            }
            if (Messages.padFormat(format).equals(MQConstants.MQFMT_RF_HEADER_2) && !usr.isEmpty()) {
                throw new BadInput("X-MQ-Format: MQHRF2 conflicts with properties (X-MQ-Usr-*, X-MQ-Prop-*, "
                        + "X-MQ-Properties) — the RFH2 header is built automatically; set MQHRF2 only when the "
                        + "body already contains a complete RFH2");
            }
        }

        Integer priority = headerInt(ctx, "X-MQ-Priority");
        if (priority != null && (priority < 0 || priority > 9)) {
            throw new BadInput("X-MQ-Priority must be between 0 and 9, got: " + priority);
        }
        Integer persistence = headerInt(ctx, "X-MQ-Persistence");
        if (persistence != null && (persistence < 0 || persistence > 2)) {
            throw new BadInput("X-MQ-Persistence must be 0 (not persistent), 1 (persistent) "
                    + "or 2 (queue default), got: " + persistence);
        }

        return new PutOptions(
                parseMessageType(ctx.header("X-MQ-Message-Type")),
                format,
                headerInt(ctx, "X-MQ-Character-Set"),
                headerInt(ctx, "X-MQ-Encoding"),
                headerHex(ctx, "X-MQ-Message-Id"),
                headerHex(ctx, "X-MQ-Correlation-Id"),
                ctx.header("X-MQ-Reply-To-Queue"),
                ctx.header("X-MQ-Reply-To-Queue-Manager"),
                priority,
                persistence,
                headerInt(ctx, "X-MQ-Expiry"),
                usr);
    }

    private static boolean startsWithIgnoreCase(String name, String prefix) {
        return name.length() > prefix.length() && name.regionMatches(true, 0, prefix, 0, prefix.length());
    }

    /**
     * Тело запроса. Binary (Content-Type application/octet-stream или X-MQ-Format: NONE) уходит байт-в-байт;
     * текст перекодируется из кодировки HTTP-запроса в целевой CCSID сообщения.
     */
    private static byte[] requestBodyBytes(Context ctx, PutOptions opts) {
        byte[] raw = ctx.bodyAsBytes();
        String contentType = ctx.contentType();
        boolean binary = contentType != null
                && contentType.toLowerCase(Locale.ROOT).startsWith("application/octet-stream");
        if (opts.bodyFormat() != null && Messages.padFormat(opts.bodyFormat()).equals(MQConstants.MQFMT_NONE)) {
            binary = true;
        }
        if (binary || raw.length == 0) return raw;

        Charset requestCharset = requestCharset(contentType);
        int targetCcsid = opts.characterSet() != null ? opts.characterSet() : 1208;
        Charset target = Messages.charsetFor(targetCcsid,
                opts.encoding() != null ? opts.encoding() : MQConstants.MQENC_NATIVE);
        if (requestCharset.equals(target)) return raw;
        return new String(raw, requestCharset).getBytes(target);
    }

    private static Charset requestCharset(String contentType) {
        if (contentType != null) {
            int i = contentType.toLowerCase(Locale.ROOT).indexOf("charset=");
            if (i >= 0) {
                String cs = contentType.substring(i + "charset=".length()).trim();
                int semi = cs.indexOf(';');
                if (semi >= 0) cs = cs.substring(0, semi);
                try {
                    return Charset.forName(cs.replace("\"", "").trim());
                } catch (Exception ignored) {
                    // нераспознанный charset — считаем UTF-8
                }
            }
        }
        return StandardCharsets.UTF_8;
    }

    private static Integer headerInt(Context ctx, String name) {
        String s = ctx.header(name);
        if (s == null || s.isBlank()) return null;
        try {
            return Integer.parseInt(s.trim());
        } catch (NumberFormatException e) {
            throw new BadInput(name + " must be a number, got: " + s);
        }
    }

    private static byte[] headerHex(Context ctx, String name) {
        String s = ctx.header(name);
        if (s == null || s.isBlank()) return null;
        String trimmed = s.trim();
        if (trimmed.length() > MAX_ID_HEX_CHARS) {
            // молча обрезать нельзя: клиент получил бы 201 с идентификатором, о котором не просил
            throw new BadInput(name + ": at most " + MAX_ID_HEX_CHARS + " hex characters (24 bytes), got "
                    + trimmed.length());
        }
        try {
            return Messages.fromHex(trimmed);
        } catch (IllegalArgumentException e) {
            throw new BadInput(name + " must be a hex string, got: " + s);
        }
    }

    private static byte[] parseId(String s, String what) {
        String trimmed = s == null ? "" : s.trim();
        if (trimmed.length() > MAX_ID_HEX_CHARS) {
            throw new BadInput(what + ": at most " + MAX_ID_HEX_CHARS + " hex characters (24 bytes), got "
                    + trimmed.length());
        }
        try {
            return Messages.padId(Messages.fromHex(trimmed));
        } catch (IllegalArgumentException e) {
            throw new BadInput(what + " must be a hex string of up to " + MAX_ID_HEX_CHARS
                    + " characters, got: " + s);
        }
    }

    static Integer parseMessageType(String s) {
        if (s == null || s.isBlank()) return null;
        String t = s.trim();
        try {
            return Integer.parseInt(t);
        } catch (NumberFormatException ignored) {
            // не число — пробуем символьное имя
        }
        return switch (t.toUpperCase(Locale.ROOT)) {
            case "DATAGRAM" -> MQConstants.MQMT_DATAGRAM;
            case "REQUEST" -> MQConstants.MQMT_REQUEST;
            case "REPLY" -> MQConstants.MQMT_REPLY;
            case "REPORT" -> MQConstants.MQMT_REPORT;
            default -> throw new BadInput(
                    "X-MQ-Message-Type must be DATAGRAM, REQUEST, REPLY, REPORT or a number, got: " + s);
        };
    }

    private static int intQuery(Context ctx, String name, int def, int min, int max) {
        String s = ctx.queryParam(name);
        if (s == null || s.isBlank()) return def;
        int v;
        try {
            v = Integer.parseInt(s.trim());
        } catch (NumberFormatException e) {
            throw new BadInput(name + " must be a number, got: " + s);
        }
        if (v < min || v > max) throw new BadInput(name + " must be between " + min + " and " + max + ", got: " + v);
        return v;
    }

    /** Строгий разбор булева параметра: ?raw=1 не должен молча означать false. */
    private static boolean boolQuery(Context ctx, String name) {
        String s = ctx.queryParam(name);
        if (s == null) return false;
        String v = s.trim().toLowerCase(Locale.ROOT);
        if (v.isEmpty()) return true; // ?raw без значения — это «да»
        return switch (v) {
            case "true", "1", "yes" -> true;
            case "false", "0", "no" -> false;
            default -> throw new BadInput(name + " must be true or false, got: " + s);
        };
    }

    private static String requireQuery(Context ctx, String name) {
        String s = ctx.queryParam(name);
        if (s == null || s.isBlank()) throw new BadInput("Missing required query parameter: " + name);
        return s;
    }

    // ---------- формирование ответа ----------

    /** Одно сообщение: тело — телом HTTP-ответа, MQMD и свойства — заголовками X-MQ-*. */
    private static void respondMessage(Context ctx, StoredMessage m) {
        boolean raw = boolQuery(ctx, "raw"); // разобрать до записи ответа, чтобы 400 не ушёл вместе с телом

        ctx.header("X-MQ-Message-Id", Messages.hex(m.messageId()));
        ctx.header("X-MQ-Correlation-Id", Messages.hex(m.correlationId()));
        ctx.header("X-MQ-Message-Type", Messages.messageTypeName(m.messageType()));
        // X-MQ-Format симметричен POST-у: это формат ТЕЛА (копирование заголовков в новый PUT
        // воспроизводит сообщение). Формат MQMD на проводе (MQHRF2/MQDEAD) — отдельным заголовком.
        ctx.header("X-MQ-Format", m.bodyFormat());
        ctx.header("X-MQ-Mqmd-Format", m.mqmdFormat());
        ctx.header("X-MQ-Character-Set", String.valueOf(m.bodyCharacterSet()));
        ctx.header("X-MQ-Encoding", String.valueOf(m.bodyEncoding()));
        ctx.header("X-MQ-Priority", String.valueOf(m.priority()));
        ctx.header("X-MQ-Persistence", String.valueOf(m.persistence()));
        ctx.header("X-MQ-Expiry", String.valueOf(m.expiry()));
        if (m.putDateTime() != null) ctx.header("X-MQ-Put-DateTime", m.putDateTime());
        if (!m.replyToQueue().isEmpty()) ctx.header("X-MQ-Reply-To-Queue", m.replyToQueue());
        if (!m.replyToQueueManager().isEmpty()) ctx.header("X-MQ-Reply-To-Queue-Manager", m.replyToQueueManager());
        if (!m.userId().isEmpty()) ctx.header("X-MQ-User-Id", m.userId());
        if (!m.putApplicationName().isEmpty()) ctx.header("X-MQ-Put-Appl-Name", m.putApplicationName());
        if (m.bodyTruncated()) ctx.header("X-MQ-Body-Truncated", "true");
        writePropertyHeaders(ctx, m.properties());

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
            ctx.contentType(sniffContentType(text) + "; charset=utf-8");
            ctx.result(text);
        }
    }

    /**
     * Свойства в заголовках ответа: поштучно (X-MQ-Usr-* / X-MQ-Prop-*) плюс целиком в X-MQ-Properties.
     * Оба набора вместе не должны выбить лимит заголовков — при перерасходе деградируем предсказуемо
     * и помечаем это X-MQ-Properties-Omitted; полный набор всегда доступен в browse (JSON-тело).
     */
    private static void writePropertyHeaders(Context ctx, Map<String, String> properties) {
        if (properties.isEmpty()) return;

        String json;
        try {
            json = HEADER_JSON.writeValueAsString(properties);
        } catch (JsonProcessingException e) {
            json = null; // Map<String,String> сериализуется всегда; ветка ради полноты
        }

        Map<String, String> perProperty = new LinkedHashMap<>();
        List<String> encoded = new ArrayList<>();
        int perPropertySize = 0;
        for (Map.Entry<String, String> e : properties.entrySet()) {
            String headerName = (e.getKey().contains(".") ? PROP_HEADER_PREFIX : USR_HEADER_PREFIX) + e.getKey();
            String value = e.getValue();
            if (!isAscii(value)) {
                value = URLEncoder.encode(value, StandardCharsets.UTF_8);
                encoded.add(headerName);
            }
            perProperty.put(headerName, value);
            perPropertySize += headerName.length() + value.length() + 4;
        }

        int jsonSize = json == null ? 0 : PROPERTIES_HEADER.length() + json.length() + 4;
        if (json != null && jsonSize + perPropertySize <= PROPERTY_HEADER_BUDGET) {
            perProperty.forEach(ctx::header);
            if (!encoded.isEmpty()) ctx.header("X-MQ-Encoded-Headers", String.join(",", encoded));
            ctx.header(PROPERTIES_HEADER, json);
        } else if (json != null && jsonSize <= PROPERTY_HEADER_BUDGET) {
            ctx.header(PROPERTIES_HEADER, json);
            ctx.header("X-MQ-Properties-Omitted", "per-property headers omitted (header budget)");
        } else {
            ctx.header("X-MQ-Properties-Omitted",
                    "all property headers omitted (header budget); use GET /queues/{queue}/messages");
        }
    }

    private static boolean isAscii(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c > 0x7E) return false;
        }
        return true;
    }

    private static String sniffContentType(String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (Character.isWhitespace(c)) continue;
            if (c == '{' || c == '[') return "application/json";
            if (c == '<') return "application/xml";
            break;
        }
        return "text/plain";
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

    private static HttpStatus statusFor(int reasonCode) {
        return switch (reasonCode) {
            case MQConstants.MQRC_UNKNOWN_OBJECT_NAME, MQConstants.MQRC_NO_MSG_AVAILABLE -> HttpStatus.NOT_FOUND;
            case MQConstants.MQRC_NOT_AUTHORIZED -> HttpStatus.FORBIDDEN;
            case MQConstants.MQRC_OBJECT_IN_USE, MQConstants.MQRC_GET_INHIBITED, MQConstants.MQRC_PUT_INHIBITED,
                    MQConstants.MQRC_Q_FULL -> HttpStatus.CONFLICT;
            // сообщение больше MAXMSGL очереди/канала/QM — ошибка клиента, не сервиса
            case MQConstants.MQRC_MSG_TOO_BIG_FOR_Q, MQConstants.MQRC_MSG_TOO_BIG_FOR_Q_MGR,
                    MQConstants.MQRC_MSG_TOO_BIG_FOR_CHANNEL -> HttpStatus.forStatus(413);
            // remote-очереди и алиасы: browse/inquire для них невозможны by design;
            // 2142 — пользователь прислал битый заголовок (X-MQ-Format: MQHRF2 с телом без валидного RFH2)
            case MQConstants.MQRC_OBJECT_TYPE_ERROR, MQConstants.MQRC_OPTION_NOT_VALID_FOR_TYPE,
                    MQConstants.MQRC_SELECTOR_NOT_FOR_TYPE, MQConstants.MQRC_HEADER_ERROR -> HttpStatus.BAD_REQUEST;
            // невалидные MQMD-поля в X-MQ-* заголовках: виноват запрос, а не сервис
            case MQConstants.MQRC_MISSING_REPLY_TO_Q, MQConstants.MQRC_PRIORITY_ERROR,
                    MQConstants.MQRC_PERSISTENCE_ERROR, MQConstants.MQRC_FORMAT_ERROR,
                    MQConstants.MQRC_EXPIRY_ERROR, MQConstants.MQRC_MSG_TYPE_ERROR,
                    MQConstants.MQRC_MD_ERROR, MQConstants.MQRC_SOURCE_CCSID_ERROR -> HttpStatus.BAD_REQUEST;
            case MQConstants.MQRC_Q_MGR_NOT_AVAILABLE, MQConstants.MQRC_Q_MGR_NAME_ERROR,
                    MQConstants.MQRC_CONNECTION_BROKEN, MQConstants.MQRC_HOST_NOT_AVAILABLE,
                    MQConstants.MQRC_CHANNEL_NOT_AVAILABLE, MQConstants.MQRC_UNKNOWN_CHANNEL_NAME ->
                    HttpStatus.BAD_GATEWAY;
            default -> HttpStatus.INTERNAL_SERVER_ERROR;
        };
    }

    // ---------- DTO ----------

    static class BadInput extends RuntimeException {
        BadInput(String message) {
            super(message);
        }
    }

    public record HealthResponse(String status, String qmgr, String host, String version) {}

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
            int bodyLength,
            boolean bodyTruncated,
            Map<String, String> properties,
            String bodyPreview,
            boolean bodyPreviewTruncated) {}

    public record PutResponse(String queue, String messageId, String correlationId) {}

    public record PurgeResponse(String queue, int purged, int remaining) {}

    public record QueueInfoResponse(String queue, int depth, int maxDepth, int maxMessageLength,
                                    int openInputCount, int openOutputCount,
                                    boolean getInhibited, boolean putInhibited) {}

    public record ErrorResponse(String error, String details, Integer mqCompletionCode, Integer mqReasonCode,
                                String cause) {}
}
