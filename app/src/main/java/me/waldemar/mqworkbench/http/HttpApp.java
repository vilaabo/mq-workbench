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
import io.javalin.security.RouteRole;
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
        this.javalin = create();
        routes(new QueueRoutes(mq, directory), new ResponderRoutes(responders));
        ErrorMapping.register(javalin);
    }

    public Javalin javalin() {
        return javalin;
    }

    public boolean tokenRequired() {
        return security.tokenRequired();
    }

    private Javalin create() {
        return Javalin.create(config -> {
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
                                    info.setVersion(BuildInfo.VERSION);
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
    }

    private void routes(QueueRoutes q, ResponderRoutes r) {
        Javalin app = javalin;
        app.beforeMatched(security::check);

        app.get("/health", this::health, ApiSecurity.Access.PUBLIC);

        app.get("/queues", q::listQueues);
        app.get("/queues/{queue}", q::queueInfo);
        app.get("/queues/{queue}/messages", q::browse);
        app.post("/queues/{queue}/messages", q::put);
        app.delete("/queues/{queue}/messages", q::purge);
        app.get("/queues/{queue}/messages/{messageId}", q::getMessage);
        app.delete("/queues/{queue}/messages/{messageId}", q::consumeMessage);
        app.post("/rpc", q::rpc);

        app.put("/responders/{name}", r::putResponder);
        app.post("/responders", r::createResponder);
        app.get("/responders", r::listResponders);
        app.get("/responders/{name}", r::getResponder);
        app.delete("/responders/{name}", r::deleteResponder);
        app.get("/responders/{name}/journal", r::responderJournal);
        app.post("/responders/{name}/reset", r::resetResponder);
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
