package me.waldemar;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.ibm.mq.MQException;
import com.ibm.mq.constants.MQConstants;
import io.javalin.Javalin;
import io.javalin.http.Context;
import io.javalin.http.HttpStatus;
import io.javalin.json.JavalinJackson;
import io.javalin.openapi.HttpMethod;
import io.javalin.openapi.OpenApi;
import io.javalin.openapi.OpenApiContent;
import io.javalin.openapi.OpenApiResponse;
import io.javalin.openapi.plugin.OpenApiPlugin;
import io.javalin.openapi.plugin.swagger.SwaggerPlugin;
import io.javalin.security.RouteRole;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Path;

/**
 * Точка входа и HTTP-приложение: конфигурация Javalin и OpenAPI, маршруты, маппинг ошибок на HTTP-статусы.
 * Обработчики — в {@link QueueRoutes} (ручная работа с очередями) и {@link ResponderRoutes} (листенеры).
 */
public class MqApi {

    private static final Logger log = LoggerFactory.getLogger(MqApi.class);

    /** Версия в OpenAPI-спеке и /health — из сборки (gradle.properties или -Pversion в релизе). */
    static final String API_VERSION = buildVersion();

    private static String buildVersion() {
        try (var in = MqApi.class.getResourceAsStream("/mq-workbench.properties")) {
            if (in == null) return "dev";
            java.util.Properties p = new java.util.Properties();
            p.load(in);
            String v = p.getProperty("version", "dev");
            return v.contains("${") ? "dev" : v; // ресурс не прошёл через processResources (запуск из IDE)
        } catch (IOException e) {
            return "dev";
        }
    }

    private static final int RESPONSE_HEADER_SIZE = 32 * 1024;

    private final AppConfig cfg;
    private final MqService mq;
    private final QueueRoutes queues;
    private final ResponderRoutes responders;

    MqApi(AppConfig cfg, MqService mq, ResponderManager responders) {
        this.cfg = cfg;
        this.mq = mq;
        this.queues = new QueueRoutes(mq);
        this.responders = new ResponderRoutes(responders);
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
            // Пул платформенных потоков Jetty, а не виртуальные: /rpc и ожидание сообщения держат поток в
            // MQGET до 300 с, а клиент MQ ждёт внутри synchronized — на JDK 21 это закрепило бы виртуальные
            // потоки за немногими carrier-ами и остановило весь HTTP. Пула (до 250 потоков) с запасом хватает
            config.useVirtualThreads = false;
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
        QueueRoutes q = api.queues;
        app.get("/queues", q::listQueues);
        app.get("/queues/{queue}", q::queueInfo);
        app.get("/queues/{queue}/messages", q::browse);
        app.post("/queues/{queue}/messages", q::put);
        // раньше {messageId}: «next» не hex, и маршрут с параметром не должен его перехватить
        app.get("/queues/{queue}/messages/next", q::peekNext);
        app.delete("/queues/{queue}/messages/next", q::consumeNext);
        app.get("/queues/{queue}/messages/{messageId}", q::getMessage);
        app.delete("/queues/{queue}/messages/{messageId}", q::consumeMessage);
        app.delete("/queues/{queue}/messages", q::purge);
        app.post("/rpc", q::rpc);

        ResponderRoutes r = api.responders;
        app.post("/responders", r::createResponder);
        app.get("/responders", r::listResponders);
        app.put("/responders/{name}", r::putResponder);
        app.get("/responders/{name}", r::getResponder);
        app.delete("/responders/{name}", r::deleteResponder);
        app.get("/responders/{name}/journal", r::responderJournal);
        app.post("/responders/{name}/reset", r::resetResponder);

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

        app.exception(MqService.AdminCommandFailed.class, (e, ctx) -> {
            MQException mq = e.mqException;
            // командный сервер молчит — это сбой на стороне MQ, а не «не найдено»
            ctx.status(mq.reasonCode == MQConstants.MQRC_NO_MSG_AVAILABLE ? HttpStatus.BAD_GATEWAY : statusFor(mq.reasonCode));
            ctx.json(new ErrorResponse("MQ error", MQConstants.lookup(mq.reasonCode, "MQRC_.*|MQRCCF_.*"),
                    mq.completionCode, mq.reasonCode, e.getMessage()));
            log.warn("{} {}: {}", ctx.method(), ctx.path(), e.getMessage());
        });

        // ввод-вывод при разборе/сборке сообщения — сбой сервиса, а не клиента
        app.exception(IOException.class, (e, ctx) -> {
            log.error("I/O error on {} {}", ctx.method(), ctx.path(), e);
            ctx.status(HttpStatus.INTERNAL_SERVER_ERROR);
            ctx.json(new ErrorResponse("I/O error", e.toString(), null, null, null));
        });

        app.exception(Exception.class, (e, ctx) -> {
            log.error("Unhandled error on {} {}", ctx.method(), ctx.path(), e);
            ctx.status(HttpStatus.INTERNAL_SERVER_ERROR);
            ctx.json(new ErrorResponse("Internal error", e.toString(), null, null, null));
        });

        return app;
    }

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

    static HttpStatus statusFor(int reasonCode) {
        return switch (reasonCode) {
            case MQConstants.MQRC_UNKNOWN_OBJECT_NAME, MQConstants.MQRC_NO_MSG_AVAILABLE,
                    MQConstants.MQRC_UNKNOWN_ALIAS_BASE_Q, MQConstants.MQRC_UNKNOWN_REMOTE_Q_MGR -> HttpStatus.NOT_FOUND;
            case MQConstants.MQRC_NOT_AUTHORIZED, MQConstants.MQRC_SECURITY_ERROR -> HttpStatus.FORBIDDEN;
            // недопустимое имя очереди в пути
            case MQConstants.MQRC_OBJECT_NAME_ERROR -> HttpStatus.BAD_REQUEST;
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
                    MQConstants.MQRC_CHANNEL_NOT_AVAILABLE, MQConstants.MQRC_UNKNOWN_CHANNEL_NAME,
                    MQConstants.MQRC_Q_MGR_QUIESCING, MQConstants.MQRC_Q_MGR_STOPPING,
                    MQConstants.MQRC_CONNECTION_QUIESCING -> HttpStatus.BAD_GATEWAY;
            default -> HttpStatus.INTERNAL_SERVER_ERROR;
        };
    }

    // ---------- DTO ----------

    public record HealthResponse(String status, String qmgr, String host, String version) {}

    public record ErrorResponse(String error, String details, Integer mqCompletionCode, Integer mqReasonCode,
                                String cause) {}
}
