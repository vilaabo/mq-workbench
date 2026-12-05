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

    public HttpApp(AppConfig cfg, MqService mq, QueueDirectory directory, ResponderManager responders) {
        this.cfg = cfg;
        this.mq = mq;
        this.security = new ApiSecurity(cfg.apiToken());
        this.javalin = create(new QueueRoutes(mq, directory), new ResponderRoutes(responders));
    }

    public Javalin javalin() {
        return javalin;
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
                                    .description(OpenApiDocs.description(tokenRequired))
                                    .withLicense(license -> license.name("MIT").url("https://opensource.org/licenses/MIT")));
                            // относительный адрес: «Try it out» идёт туда же, откуда открыт Swagger UI,
                            // а не на localhost машины, где открыт браузер
                            schema.server(server -> server.url("/").description("This mq-workbench instance"));
                            if (tokenRequired) {
                                schema.withBearerAuth(ApiSecurity.SCHEME_NAME).withGlobalSecurity(ApiSecurity.SCHEME_NAME);
                            }
                        });
                openApi.definitionProcessor = spec -> OpenApiDocs.process(spec, tokenRequired);
            }));
            config.registerPlugin(new SwaggerPlugin(swagger -> swagger
                    .withDocumentationPath("/openapi.json")
                    .withUiPath("/swagger")
                    .withRoles(ApiSecurity.Access.PUBLIC)
                    .withTitle("mq-workbench API")
                    .withVersion(OpenApiDocs.SWAGGER_UI_VERSION)
                    // разделы в порядке из спецификации (очереди, респондеры, сервис), а не по алфавиту.
                    // Значение вставляется в JS страницы как есть (дефолт — "'alpha'" с кавычками),
                    // поэтому здесь JS-выражение null, а не пустая строка — та ломает страницу
                    .withTagsSorter("null")
                    // иначе браузер отправляет адрес спецификации внутреннего стенда на validator.swagger.io
                    .withValidatorUrl("none")));

            routes(config.routes, q, r);
            ErrorMapping.register(config.routes);
        });
    }

    private void routes(RoutesConfig routes, QueueRoutes q, ResponderRoutes r) {
        routes.beforeMatched(security::check);

        routes.get("/health", this::health, ApiSecurity.Access.PUBLIC);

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
            path = "/health",
            methods = HttpMethod.GET,
            operationId = "getHealth",
            summary = "Check the queue manager connection",
            description = "Opens a connection to the queue manager and closes it. Open without the API token, "
                    + "so it can serve as a liveness probe.",
            tags = "service",
            responses = @OpenApiResponse(status = "200", description = "Connection established",
                    content = @OpenApiContent(from = HealthResponse.class)))
    private void health(Context ctx) throws MQException, IOException {
        mq.ping();
        ctx.json(new HealthResponse("ok", cfg.qmgr(), cfg.host() + ":" + cfg.port(), BuildInfo.VERSION));
    }

    public record HealthResponse(
            String status,
            String qmgr,
            @OpenApiDescription("host:port of the queue manager listener")
            String host,
            @OpenApiDescription("Service version")
            String version) {}
}
