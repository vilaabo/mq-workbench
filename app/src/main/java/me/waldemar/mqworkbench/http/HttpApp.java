package me.waldemar.mqworkbench.http;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.ibm.mq.MQException;
import io.javalin.Javalin;
import io.javalin.http.Context;
import io.javalin.json.JavalinJackson;
import io.javalin.openapi.HttpMethod;
import io.javalin.openapi.OpenApi;
import io.javalin.openapi.OpenApiContent;
import io.javalin.openapi.OpenApiDescription;
import io.javalin.openapi.OpenApiResponse;
import io.javalin.openapi.plugin.OpenApiPlugin;
import io.javalin.openapi.plugin.swagger.SwaggerPlugin;
import io.javalin.config.RoutesConfig;
import me.waldemar.mqworkbench.config.AppConfig;
import me.waldemar.mqworkbench.config.BuildInfo;
import me.waldemar.mqworkbench.mq.MqService;
import me.waldemar.mqworkbench.mq.QueueDirectory;
import me.waldemar.mqworkbench.responder.ResponderManager;

import java.io.IOException;
import java.net.BindException;
import java.util.Locale;

/**
 * HTTP-приложение: Javalin, OpenAPI/Swagger, доступ, маршруты, ошибки. Не запускается само —
 * main стартует его на порту из конфига, тесты — на случайном.
 */
public final class HttpApp {

    private static final int RESPONSE_HEADER_SIZE = 32 * 1024;

    private final AppConfig cfg;
    private final MqService mq;
    private final ApiSecurity security;
    private final Javalin javalin;

    /** Порт API занят — почти всегда это уже запущенный mq-workbench. Сообщение — готовая строка для лога. */
    public static final class PortInUse extends RuntimeException {
        public final int port;

        PortInUse(int port, Throwable cause) {
            super("Cannot start: port " + port + " is already in use (another mq-workbench running?). "
                    + "Stop it, or start with --api-port=<port> (API_PORT).", cause);
            this.port = port;
        }
    }

    public HttpApp(AppConfig cfg, MqService mq, QueueDirectory directory, ResponderManager responders) {
        this.cfg = cfg;
        this.mq = mq;
        this.security = new ApiSecurity(cfg.apiToken());
        this.javalin = create(new QueueRoutes(mq, directory), new ResponderRoutes(responders));
    }

    public Javalin javalin() {
        return javalin;
    }

    /**
     * Открывает порт. Занятый порт — {@link PortInUse}; остальные ошибки запуска — как их бросил Javalin.
     * Javalin заворачивает BindException в свои исключения и называет «Port already in use» любую ошибку
     * привязки, даже к несуществующему адресу, поэтому причина ищется по цепочке.
     */
    public Javalin start(int port) {
        try {
            return javalin.start(port);
        } catch (RuntimeException e) {
            if (portInUse(e)) throw new PortInUse(port, e);
            throw e;
        }
    }

    static boolean portInUse(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            // «Address already in use» в Linux и macOS, «Address already in use: bind» в Windows
            if (t instanceof BindException && t.getMessage() != null
                    && t.getMessage().toLowerCase(Locale.ROOT).contains("in use")) {
                return true;
            }
        }
        return false;
    }

    public boolean tokenRequired() {
        return security.tokenRequired();
    }

    /** В Javalin 7 всё — маршруты, обработчики ошибок, плагины — объявляется до запуска, в одном месте. */
    private Javalin create(QueueRoutes q, ResponderRoutes r) {
        boolean tokenRequired = security.tokenRequired();
        return Javalin.create(config -> {
            config.startup.showJavalinBanner = false;
            // Пул платформенных потоков Jetty, а не виртуальные: /rpc и ожидание сообщения держат поток в
            // MQGET до 300 с, а клиент MQ ждёт внутри synchronized — на JDK 21 это закрепило бы виртуальные
            // потоки за немногими carrier-ами и остановило весь HTTP. Пула (до 250 потоков) с запасом хватает
            config.concurrency.useVirtualThreads = false;
            // без этого /queues/{q}/messages/ (пустой messageId) матчится на коллекцию,
            // и DELETE с оборванным id очистил бы всю очередь вместо 404
            config.router.ignoreTrailingSlashes = false;
            // POST на адрес, где есть только GET, — 405 с заголовком Allow, а не 404 «нет такого адреса»
            config.http.prefer405over404 = true;
            config.http.maxRequestSize = 32L * 1024 * 1024;
            config.jetty.modifyHttpConfiguration(http -> http.setResponseHeaderSize(RESPONSE_HEADER_SIZE));
            config.jsonMapper(new JavalinJackson().updateMapper(m -> m
                    .enable(SerializationFeature.INDENT_OUTPUT)
                    // лишние поля в теле (например, скопированный вывод GET /responders) не должны ронять запрос
                    .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)));

            config.registerPlugin(new OpenApiPlugin(openApi -> {
                openApi.withDocumentationPath("/openapi.json")
                        .withRoles(ApiSecurity.Access.PUBLIC)
                        .withDefinitionConfiguration((version, schema) -> {
                            schema.info(info -> info
                                    .title("mq-workbench")
                                    .version(BuildInfo.VERSION)
                                    .description(OpenApiDocs.description(cfg, tokenRequired))
                                    .withLicense(license -> license.name("MIT").url("https://opensource.org/licenses/MIT")));
                            // относительный адрес: «Try it out» идёт туда же, откуда открыт Swagger UI,
                            // а не на localhost машины, где открыт браузер
                            schema.server(server -> server.url("/").description("This mq-workbench instance"));
                            if (tokenRequired) {
                                schema.withBearerAuth(ApiSecurity.SCHEME_NAME).withGlobalSecurity(ApiSecurity.SCHEME_NAME);
                            }
                        });
                openApi.definitionProcessor = spec -> OpenApiDocs.process(spec, cfg, tokenRequired);
            }));
            config.registerPlugin(new SwaggerPlugin(swagger -> swagger
                    .withDocumentationPath("/openapi.json")
                    .withUiPath("/swagger")
                    .withRoles(ApiSecurity.Access.PUBLIC)
                    // в заголовке вкладки — стенд: несколько открытых Swagger UI не перепутать
                    .withTitle("mq-workbench — " + cfg.qmgr() + " at " + cfg.host() + ":" + cfg.port())
                    .withVersion(OpenApiDocs.SWAGGER_UI_VERSION)
                    // разделы в порядке из спецификации (очереди, респондеры, сервис), а не по алфавиту.
                    // Значение вставляется в JS страницы как есть (дефолт — "'alpha'" с кавычками),
                    // поэтому здесь JS-выражение null, а не пустая строка — та ломает страницу
                    .withTagsSorter("null")
                    // устаревшие операции — в конец своего раздела, остальные в порядке спецификации
                    .withOperationsSorter(OpenApiDocs.DEPRECATED_LAST)
                    // иначе браузер отправляет адрес спецификации внутреннего стенда на validator.swagger.io
                    .withValidatorUrl("none")));

            routes(config.routes, q, r);
            ErrorMapping.register(config.routes);
        });
    }

    private void routes(RoutesConfig routes, QueueRoutes q, ResponderRoutes r) {
        routes.beforeMatched(security::check);

        // корень открыт в браузере — показать документацию, а не 404
        routes.get("/", ctx -> ctx.redirect("/swagger"), ApiSecurity.Access.PUBLIC);
        routes.get("/health/live", this::live, ApiSecurity.Access.PUBLIC);
        routes.get("/health/ready", this::ready, ApiSecurity.Access.PUBLIC);
        routes.get("/health", this::legacyHealth, ApiSecurity.Access.PUBLIC);

        routes.get("/queues", q::listQueues);
        routes.get("/queues/{queue}", q::queueInfo);
        routes.get("/queues/{queue}/messages", q::browse);
        routes.post("/queues/{queue}/messages", q::put);
        routes.delete("/queues/{queue}/messages", q::purge);
        routes.get("/queues/{queue}/messages/{messageId}", q::getMessage);
        routes.delete("/queues/{queue}/messages/{messageId}", q::consumeMessage);
        routes.post("/rpc", q::rpc);

        routes.put("/responders/{name}", r::putResponder);
        routes.post("/responders", r::createResponder);
        routes.get("/responders", r::listResponders);
        routes.get("/responders/{name}", r::getResponder);
        routes.delete("/responders/{name}", r::deleteResponder);
        routes.get("/responders/{name}/journal", r::responderJournal);
        routes.post("/responders/{name}/reset", r::resetResponder);
    }

    @OpenApi(
            path = "/health/live",
            methods = HttpMethod.GET,
            operationId = "getLiveness",
            summary = "Check that the service is running",
            description = "Answers without touching MQ, so an outage of the queue manager does not get the service "
                    + "restarted: use it as the liveness probe. Open without the API token.",
            tags = "service",
            responses = @OpenApiResponse(status = "200", description = "The service is up",
                    content = @OpenApiContent(from = LiveResponse.class)))
    private void live(Context ctx) {
        Params.allowOnly(ctx);
        ctx.json(new LiveResponse("ok", cfg.qmgr(), cfg.host() + ":" + cfg.port(), BuildInfo.VERSION));
    }

    @OpenApi(
            path = "/health/ready",
            methods = HttpMethod.GET,
            operationId = "getReadiness",
            summary = "Check the queue manager connection",
            description = "Makes a call to the queue manager: 200 means queue operations can be served, an error "
                    + "says what is wrong with the connection. Use it as the readiness probe. Open without the "
                    + "API token.",
            tags = "service",
            responses = @OpenApiResponse(status = "200", description = "The queue manager answers",
                    content = @OpenApiContent(from = HealthResponse.class)))
    private void ready(Context ctx) throws MQException, IOException {
        Params.allowOnly(ctx);
        mq.ping();
        ctx.json(new HealthResponse("ok", cfg.qmgr(), cfg.host() + ":" + cfg.port(), BuildInfo.VERSION));
    }

    @OpenApi(
            path = "/health",
            methods = HttpMethod.GET,
            operationId = "getHealth",
            deprecated = true,
            summary = "Check the queue manager connection (use /health/ready)",
            description = "Same as GET /health/ready, kept for existing probes and scripts. For a liveness probe "
                    + "use GET /health/live: it does not depend on MQ.",
            tags = "service",
            responses = @OpenApiResponse(status = "200", description = "The queue manager answers",
                    content = @OpenApiContent(from = HealthResponse.class)))
    private void legacyHealth(Context ctx) throws MQException, IOException {
        ctx.header("Deprecation", OpenApiDocs.DEPRECATED_SINCE);
        ctx.header("Link", "</health/ready>; rel=\"successor-version\"");
        ready(ctx);
    }

    public record LiveResponse(
            String status,
            @OpenApiDescription("Queue manager this instance works with — which stand you are on")
            String qmgr,
            @OpenApiDescription("host:port of the queue manager listener")
            String host,
            @OpenApiDescription("Service version")
            String version) {}

    public record HealthResponse(
            String status,
            String qmgr,
            @OpenApiDescription("host:port of the queue manager listener")
            String host,
            @OpenApiDescription("Service version")
            String version) {}
}
