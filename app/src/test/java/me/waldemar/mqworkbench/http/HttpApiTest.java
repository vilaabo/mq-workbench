package me.waldemar.mqworkbench.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.javalin.Javalin;
import me.waldemar.mqworkbench.config.AppConfig;
import me.waldemar.mqworkbench.config.BuildInfo;
import me.waldemar.mqworkbench.mq.MqConnectionFactory;
import me.waldemar.mqworkbench.mq.MqService;
import me.waldemar.mqworkbench.mq.QueueDirectory;
import me.waldemar.mqworkbench.responder.ResponderManager;
import me.waldemar.mqworkbench.responder.ResponderStore;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.BindException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * HTTP-слой целиком, без брокера: MQ указывает на закрытый порт, поэтому проверяется всё, что
 * решается до обращения к MQ, — доступ, маршруты, спецификация, Swagger UI.
 */
class HttpApiTest {

    private static final String TOKEN = "test-token-123";
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final ObjectMapper JSON = new ObjectMapper();

    static Javalin start(String token) {
        return start(token, null);
    }

    /** wiremockUrl — WIREMOCK_URL сервиса; null — без него. */
    static Javalin start(String token, String wiremockUrl) {
        AppConfig cfg = new AppConfig("127.0.0.1", 1, "DEV.APP.SVRCONN", "QM1", null, null, 0, null, token,
                AppConfig.DEFAULT_CONNECT_TIMEOUT_SECONDS, wiremockUrl);
        MqConnectionFactory factory = new MqConnectionFactory(cfg);
        return new HttpApp(cfg, new MqService(factory), new QueueDirectory(factory),
                new ResponderManager(factory, null, cfg.wiremockUrl())).javalin().start(0);
    }

    static JsonNode responderBodyExample(JsonNode spec, String method, String path) {
        return spec.at("/paths/" + path.replace("/", "~1") + "/" + method
                + "/requestBody/content/application~1json/example");
    }

    static List<String> required(JsonNode spec, String schema) {
        List<String> names = new ArrayList<>();
        spec.at("/components/schemas/" + schema + "/required").forEach(n -> names.add(n.asText()));
        return names;
    }

    static HttpResponse<String> send(Javalin app, String method, String path, String body, String... headers)
            throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://localhost:" + app.port() + path))
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body));
        if (headers.length > 0) b.headers(headers);
        return HTTP.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    static String code(HttpResponse<String> r) throws Exception {
        return JSON.readTree(r.body()).path("code").asText(null);
    }

        static JsonNode spec(Javalin app) throws Exception {
        HttpResponse<String> r = send(app, "GET", "/openapi.json", null);
        assertEquals(200, r.statusCode(), r.body());
        return JSON.readTree(r.body());
    }

    @Test
    void busyPortIsOneClearErrorAndNoResponderStarts(@TempDir Path dir) throws Exception {
        // второй экземпляр на занятом порту: понятное сообщение вместо трассы Jetty, а респондеры из файла
        // не запускаются — иначе они успели бы забрать сообщения у первого
        Path file = Files.writeString(dir.resolve("responders.json"),
                "[{\"name\": \"orders\", \"requestQueue\": \"ORDERS.REQ\", \"wiremockUrl\": \"http://wiremock:8080\"}]");
        AppConfig cfg = new AppConfig("127.0.0.1", 1, "DEV.APP.SVRCONN", "QM1", null, null, 0, null, null);
        MqConnectionFactory factory = new MqConnectionFactory(cfg);
        ResponderManager responders = new ResponderManager(factory, new ResponderStore(file));
        HttpApp http = new HttpApp(cfg, new MqService(factory), new QueueDirectory(factory), responders);
        String before = Files.readString(file);
        try (ServerSocket busy = new ServerSocket(0)) {
            int port = busy.getLocalPort();
            HttpApp.PortInUse e = assertThrows(HttpApp.PortInUse.class,
                    () -> responders.startFromStore(() -> http.start(port)));
            assertEquals("Cannot start: port " + port + " is already in use (another mq-workbench running?). "
                    + "Stop it, or start with --api-port=<port> (API_PORT).", e.getMessage());
            assertTrue(responders.list().isEmpty(), "no responder listens on its queue");
            assertEquals(before, Files.readString(file), "the responders file is not touched");
        } finally {
            responders.stopAll();
        }
    }

    @Test
    void onlyAnAddressInUseCountsAsABusyPort() {
        assertTrue(HttpApp.portInUse(new RuntimeException(new IOException("Failed to bind to 0.0.0.0/0.0.0.0:8080",
                new BindException("Address already in use")))));
        assertTrue(HttpApp.portInUse(new BindException("Address already in use: bind")), "Windows");
        // Javalin и это называет «Port already in use» — но порт тут ни при чём
        assertFalse(HttpApp.portInUse(new RuntimeException(new IOException("Failed to bind to /10.9.9.9:8080",
                new BindException("Cannot assign requested address")))));
        assertFalse(HttpApp.portInUse(new BindException("Permission denied")));
        assertFalse(HttpApp.portInUse(new RuntimeException("Address already in use")), "only a BindException");
    }

    @Nested
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class WithToken {

        Javalin app;

        @BeforeAll
        void start() {
            app = HttpApiTest.start(TOKEN);
        }

        @AfterAll
        void stop() {
            app.stop();
        }

        @Test
        void protectedEndpointNeedsToken() throws Exception {
            HttpResponse<String> none = send(app, "GET", "/responders", null);
            assertEquals(401, none.statusCode());
            assertTrue(none.headers().firstValue("WWW-Authenticate").orElse("").startsWith("Bearer"));
            assertEquals("Unauthorized", JSON.readTree(none.body()).get("error").asText());
            assertEquals("UNAUTHORIZED", code(none));
            assertEquals(404, send(app, "GET", "/nope", null).statusCode(), "no such address — with or without a token");

            assertEquals(401, send(app, "GET", "/responders", null, "Authorization", "Bearer nope").statusCode());

            HttpResponse<String> ok = send(app, "GET", "/responders", null, "Authorization", "Bearer " + TOKEN);
            assertEquals(200, ok.statusCode(), ok.body());
            assertEquals("[ ]", ok.body().trim());
        }

        @Test
        void everyDocumentedOperationIsProtectedUnlessPublic() throws Exception {
            JsonNode paths = spec(app).get("paths");
            List<String> checked = new ArrayList<>();
            for (Iterator<Map.Entry<String, JsonNode>> it = paths.fields(); it.hasNext(); ) {
                Map.Entry<String, JsonNode> p = it.next();
                String concrete = p.getKey().replaceAll("\\{[^}]+}", "X");
                for (Iterator<String> m = p.getValue().fieldNames(); m.hasNext(); ) {
                    String method = m.next().toUpperCase();
                    int status = send(app, method, concrete, method.equals("GET") ? null : "{}").statusCode();
                    if (OpenApiDocs.PUBLIC_PATHS.contains(p.getKey())) {
                        assertNotEquals(401, status, method + " " + p.getKey() + " must be public");
                    } else {
                        assertEquals(401, status, method + " " + p.getKey() + " must require the token");
                    }
                    checked.add(method + " " + p.getKey());
                }
            }
            assertTrue(checked.size() >= 12, "all operations are documented: " + checked);
        }

        @Test
        void docsAndHealthAreOpen() throws Exception {
            HttpResponse<String> ui = send(app, "GET", "/swagger", null);
            assertEquals(200, ui.statusCode());
            String bundle = "/webjars/swagger-ui/" + OpenApiDocs.SWAGGER_UI_VERSION + "/swagger-ui-bundle.js";
            assertTrue(ui.body().contains(bundle), "Swagger UI page references " + bundle);
            // настройки плагина попадают в JS страницы без экранирования — пустое значение ломает скрипт
            assertTrue(ui.body().contains("tagsSorter: null,"), "tags keep the spec order");
            assertTrue(ui.body().contains("operationsSorter: " + OpenApiDocs.DEPRECATED_LAST + ","),
                    "deprecated operations go last");
            assertTrue(ui.body().contains("validatorUrl: \"none\""), "no calls to validator.swagger.io");
            assertTrue(!ui.body().matches("(?s).*:\\s*,.*"), "no empty values in the Swagger UI config script");
            assertEquals(200, send(app, "GET", bundle, null).statusCode(),
                    "webjar version in build.gradle.kts matches OpenApiDocs.SWAGGER_UI_VERSION");

            // MQ недоступен: сервис жив (liveness 200 — перезапуск не поможет), но не готов (502), и не 401
            HttpResponse<String> live = send(app, "GET", "/health/live", null);
            assertEquals(200, live.statusCode());
            JsonNode liveBody = JSON.readTree(live.body());
            assertEquals(BuildInfo.VERSION, liveBody.get("version").asText());
            // на каком я стенде — и без MQ
            assertEquals("QM1", liveBody.get("qmgr").asText());
            assertEquals("127.0.0.1:1", liveBody.get("host").asText());
            assertTrue(ui.body().contains("<title>mq-workbench — QM1 at 127.0.0.1:1</title>"), "the stand in the tab title");
            assertTrue(spec(app).at("/info/description").asText().contains("queue manager `QM1` at `127.0.0.1:1`"));
            HttpResponse<String> ready = send(app, "GET", "/health/ready", null);
            assertEquals(502, ready.statusCode());
            // по-человечески, без внутренностей клиента MQ: что не так и что проверить
            JsonNode error = JSON.readTree(ready.body());
            assertEquals("Queue manager unavailable", error.get("error").asText());
            assertEquals("MQRC_HOST_NOT_AVAILABLE", error.get("details").asText());
            String cause = error.get("cause").asText();
            assertTrue(cause.contains("QM1 at 127.0.0.1:1") && cause.contains("nothing is listening on port 1")
                    && cause.contains("MQ_PORT") && !cause.contains("AMQ"), cause);
            HttpResponse<String> legacy = send(app, "GET", "/health", null);
            assertEquals(502, legacy.statusCode(), "deprecated alias of /health/ready");
            assertEquals(OpenApiDocs.DEPRECATED_SINCE, legacy.headers().firstValue("Deprecation").orElse(""));
            assertEquals("</health/ready>; rel=\"successor-version\"", legacy.headers().firstValue("Link").orElse(""));

            // операции с очередями — тот же ответ, хотя подключение только что не удалось и они его не ждут
            HttpResponse<String> browse = send(app, "GET", "/queues/DEV.QUEUE.1/messages", null,
                    "Authorization", "Bearer " + TOKEN);
            assertEquals(502, browse.statusCode());
            assertEquals(cause, JSON.readTree(browse.body()).get("cause").asText());
        }

        @Test
        void versionComesFromTheBuild() throws Exception {
            String version = spec(app).at("/info/version").asText();
            assertTrue(version.matches("\\d+\\.\\d+\\.\\d+.*"), "version from gradle.properties, got " + version);
            assertEquals(BuildInfo.VERSION, version);
        }

        @Test
        void specAdvertisesBearerAuth() throws Exception {
            JsonNode spec = spec(app);
            assertEquals("http", spec.at("/components/securitySchemes/bearerAuth/type").asText());
            assertEquals("bearer", spec.at("/components/securitySchemes/bearerAuth/scheme").asText());
            assertEquals("/", spec.at("/servers/0/url").asText());

            for (String path : OpenApiDocs.PUBLIC_PATHS) {
                JsonNode op = spec.at("/paths/" + path.replace("/", "~1") + "/get");
                assertTrue(op.isObject(), path + " is documented");
                assertEquals(0, op.get("security").size(), path + " is open");
            }
            JsonNode put = spec.at("/paths/~1queues~1{queue}~1messages/post");
            assertTrue(put.at("/security/0").has("bearerAuth"), put.get("security").toString());
            assertEquals("#/components/schemas/ErrorResponse",
                    put.at("/responses/401/content/application~1json/schema/$ref").asText());
        }

        @Test
        void specIsOpenApi31WithUsableExamples() throws Exception {
            JsonNode spec = spec(app);
            assertTrue(spec.get("openapi").asText().startsWith("3.1"), spec.get("openapi").asText());
            assertEquals("MIT", spec.at("/info/license/name").asText());
            // JSON-примеры — объекты, а не строки с экранированным JSON (их ловит линтер и путает Postman)
            assertTrue(spec.at("/paths/~1queues~1{queue}~1messages/post/requestBody/content/application~1json/example")
                    .isObject());
            assertTrue(spec.at("/paths/~1responders/post/requestBody/content/application~1json/example").isObject());
            assertTrue(spec.at("/paths/~1rpc/post/requestBody/content/application~1json/example").isObject());

            // примеры integer-параметров и полей — числа, а не строки "200" (иначе пример не соответствует схеме)
            List<String> stringly = new ArrayList<>();
            spec.get("paths").forEach(path -> path.forEach(op -> op.path("parameters").forEach(p -> {
                if (p.at("/schema/type").asText().equals("integer") && p.has("example") && !p.get("example").isNumber()) {
                    stringly.add(op.get("operationId").asText() + " " + p.get("name").asText());
                }
            })));
            spec.at("/components/schemas").fields().forEachRemaining(schema ->
                    schema.getValue().path("properties").fields().forEachRemaining(prop -> {
                        JsonNode v = prop.getValue();
                        if (v.path("type").asText().equals("integer") && v.has("example") && !v.get("example").isNumber()) {
                            stringly.add(schema.getKey() + "." + prop.getKey());
                        }
                    }));
            assertTrue(stringly.isEmpty(), "integer examples written as strings: " + stringly);
            // пределы и умолчания — в схеме, а не примером (пример Swagger UI отправил бы как значение)
            JsonNode limit = findParam(spec, "/paths/~1queues~1{queue}~1messages/get", "limit").get("schema");
            assertEquals(200, limit.get("default").asInt());
            assertEquals(1, limit.get("minimum").asInt());
            assertEquals(1000, limit.get("maximum").asInt());
        }

        @Test
        void specConstrainsInputAndPrefillsNothingThatWouldBeSent() throws Exception {
            JsonNode spec = spec(app);
            List<String> prefilled = new ArrayList<>();
            spec.get("paths").fields().forEachRemaining(p -> p.getValue().fields().forEachRemaining(m -> {
                for (JsonNode param : m.getValue().path("parameters")) {
                    boolean header = param.path("in").asText().equals("header");
                    // запись, заголовки сообщения и фильтр списка очередей: пример ушёл бы в запрос
                    if (param.has("example") && (!m.getKey().equals("get") || header
                            || param.path("name").asText().equals("name"))) {
                        prefilled.add(m.getKey() + " " + p.getKey() + " " + param.path("name").asText());
                    }
                }
            }));
            assertTrue(prefilled.isEmpty(), "Swagger UI would send these examples as values: " + prefilled);

            JsonNode wait = findParam(spec, "/paths/~1queues~1{queue}~1messages~1{messageId}/delete", "waitSeconds");
            assertEquals(300, wait.at("/schema/maximum").asInt());
            assertEquals("[\"msgId\",\"corrId\"]",
                    findParam(spec, "/paths/~1rpc/post", "correlation").at("/schema/enum").toString());
            String messageId = findParam(spec, "/paths/~1queues~1{queue}~1messages~1{messageId}/get", "messageId")
                    .at("/schema/pattern").asText();
            assertTrue("next".matches(messageId) && "414D51".matches(messageId) && !"nxt".matches(messageId));

            JsonNode schemas = spec.at("/components/schemas");
            assertEquals("[\"integer\",\"null\"]", schemas.at("/BrowseResponse/properties/depth/type").toString(),
                    "\"null when …\" in the description means the field may be null");
            assertEquals("null", schemas.at("/JournalEntry/properties/stub/anyOf/1/type").asText());
            assertEquals("date-time", schemas.at("/ResponderStatus/properties/startedAt/format").asText());
            List<String> states = new ArrayList<>();
            schemas.at("/ResponderStatus/properties/state/enum").forEach(v -> states.add(v.asText()));
            assertEquals(Arrays.stream(me.waldemar.mqworkbench.responder.Responder.State.values()).map(Enum::name)
                    .toList(), states);
            List<String> configFields = new ArrayList<>();
            schemas.at("/ResponderConfig/properties").fieldNames().forEachRemaining(configFields::add);
            assertEquals(Arrays.stream(me.waldemar.mqworkbench.responder.ResponderConfig.class.getRecordComponents())
                    .map(java.lang.reflect.RecordComponent::getName).toList(), configFields,
                    "only the fields of the config, no helper methods");

            spec.get("paths").fields().forEachRemaining(p -> p.getValue().fields().forEachRemaining(m -> {
                JsonNode op = m.getValue();
                String where = m.getKey() + " " + p.getKey();
                if (op.at("/responses/201").isObject()) {
                    assertTrue(op.at("/responses/201/headers/Location").isObject(), where + ": Location");
                }
                if (op.path("deprecated").asBoolean()) {
                    String ok = op.at("/responses/201").isObject() ? "201" : "200";
                    assertTrue(op.at("/responses/" + ok + "/headers/Deprecation").isObject(), where + ": Deprecation");
                }
                op.path("responses").forEach(r -> r.path("headers").fieldNames().forEachRemaining(h ->
                        assertTrue(!h.contains("{"), where + ": header name with a placeholder: " + h)));
            }));
        }

        private static JsonNode findParam(JsonNode spec, String operation, String name) {
            for (JsonNode p : spec.at(operation + "/parameters")) {
                if (p.path("name").asText().equals(name)) return p;
            }
            throw new AssertionError(name + " not documented at " + operation);
        }

        @Test
        void operationsAreDocumentedConsistently() throws Exception {
            JsonNode spec = spec(app);
            List<String> ids = new ArrayList<>();
            spec.get("paths").forEach(p -> p.forEach(op -> ids.add(op.get("operationId").asText())));
            assertEquals(18, ids.size(), "operations: " + ids);

            // /rpc кладёт сообщение «в точности как POST» — значит, и принимает те же заголовки
            List<String> putHeaders = headerParams(spec.at("/paths/~1queues~1{queue}~1messages/post"));
            List<String> rpcHeaders = headerParams(spec.at("/paths/~1rpc/post"));
            assertTrue(putHeaders.size() >= 13, "put headers documented: " + putHeaders);
            assertTrue(rpcHeaders.containsAll(putHeaders), "rpc lacks " + putHeaders + " vs " + rpcHeaders);

            // каждая операция, отдающая сообщение, описывает его заголовки
            for (String pointer : List.of("/paths/~1queues~1{queue}~1messages~1{messageId}/get",
                    "/paths/~1queues~1{queue}~1messages~1{messageId}/delete", "/paths/~1rpc/post")) {
                JsonNode headers = spec.at(pointer + "/responses/200/headers");
                assertTrue(headers.has("X-MQ-Properties") && headers.has("X-MQ-Correlation-Id"), pointer);
            }

            // любая операция с MQ может получить 403/500/502 — и об этом сказано
            spec.get("paths").fields().forEachRemaining(p -> p.getValue().forEach(op -> {
                String tag = op.at("/tags/0").asText();
                if ((tag.equals("queues") || tag.equals("service")) && !OpenApiDocs.WITHOUT_MQ.contains(p.getKey())) {
                    for (String code : List.of("403", "500", "502")) {
                        // проверки здоровья очередей не открывают — «нет прав на очередь» им не грозит
                        boolean expected = tag.equals("queues") || !code.equals("403");
                        assertEquals(expected, op.at("/responses").has(code), op.get("operationId") + ": " + code);
                    }
                }
                assertTrue(!op.path("description").asText().isBlank(), op.get("operationId") + " has no description");
            }));

            assertTrue(spec.at("/paths/~1responders/post/deprecated").asBoolean(), "POST /responders is deprecated");
            assertTrue(spec.at("/paths/~1health/get/deprecated").asBoolean(), "GET /health is deprecated");
            // liveness не ходит в MQ — и не обещает ошибок MQ
            assertTrue(spec.at("/paths/~1health~1live/get/responses/502").isMissingNode());
            assertTrue(spec.at("/components/schemas/Queue").isObject(), "one Queue schema for list and single");
        }

        private static List<String> headerParams(JsonNode operation) {
            List<String> names = new ArrayList<>();
            operation.path("parameters").forEach(p -> {
                if (p.path("in").asText().equals("header")) names.add(p.get("name").asText());
            });
            return names;
        }

        @Test
        void tagsFollowTheTwoUseCases() throws Exception {
            JsonNode spec = spec(app);
            List<String> tags = new ArrayList<>();
            spec.get("tags").forEach(t -> tags.add(t.get("name").asText()));
            assertEquals(List.of("queues", "responders", "service"), tags);
            spec.get("paths").forEach(p -> p.forEach(op -> {
                String tag = op.at("/tags/0").asText();
                assertTrue(tags.contains(tag), "operation " + op.get("operationId") + " has a declared tag");
            }));
        }
    }

    /** Сервис запущен с WIREMOCK_URL: респондерам свой wiremockUrl не нужен. */
    @Nested
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class WithServiceWiremock {

        // никто не слушает: проверка WireMock отвечает сразу, а не через две секунды
        static final String WIREMOCK = "http://127.0.0.1:1";

        Javalin app;

        @BeforeAll
        void start() {
            app = HttpApiTest.start(null, WIREMOCK);
        }

        @AfterAll
        void stop() {
            app.stop();
        }

        @Test
        void aResponderWithoutWiremockUrlCallsTheServiceOneAndPutOfTheGetOutputRestartsNothing() throws Exception {
            String json = "application/json";
            HttpResponse<String> created = send(app, "PUT", "/responders/stand", "{\"requestQueue\":\"APP.REQ\","
                    + "\"replyQueue\":\"APP.REPLY\"}", "Content-Type", json);
            assertEquals(201, created.statusCode(), created.body());
            JsonNode status = JSON.readTree(created.body());
            assertEquals(WIREMOCK, status.get("wiremockUrl").asText(), "the answer shows the address it calls");
            assertTrue(status.get("warnings").toString().contains("WireMock at " + WIREMOCK + " did not answer"),
                    status.get("warnings").toString());

            String current = send(app, "GET", "/responders/stand", null).body();
            assertEquals(WIREMOCK, JSON.readTree(current).get("wiremockUrl").asText());
            HttpResponse<String> back = send(app, "PUT", "/responders/stand", current, "Content-Type", json);
            assertEquals(200, back.statusCode(), back.body());
            assertEquals(status.get("startedAt"), JSON.readTree(back.body()).get("startedAt"), "not restarted");
            send(app, "DELETE", "/responders/stand", null);
        }

        @Test
        void swaggerExamplesDoNotOverrideTheServiceWiremock() throws Exception {
            JsonNode spec = spec(app);
            assertEquals(List.of("requestQueue"), required(spec, "ResponderConfig"));
            // «Try it out» отправляет пример как есть: с wiremockUrl он привязал бы респондер к адресу из примера
            for (String[] op : new String[][]{{"put", "/responders/{name}"}, {"post", "/responders"}}) {
                JsonNode example = responderBodyExample(spec, op[0], op[1]);
                assertTrue(example.has("requestQueue") && !example.has("wiremockUrl"), op[0] + " " + op[1] + ": "
                        + example);
            }
            JsonNode property = spec.at("/components/schemas/ResponderConfig/properties/wiremockUrl");
            assertFalse(property.has("example"), property.toString());
            assertTrue(property.path("description").asText().contains("WIREMOCK_URL `" + WIREMOCK + "`"),
                    property.toString());
            assertTrue(spec.at("/info/description").asText().contains("call WireMock at `" + WIREMOCK + "`"),
                    spec.at("/info/description").asText());
        }
    }

    @Nested
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class WithoutToken {

        Javalin app;

        @BeforeAll
        void start() {
            app = HttpApiTest.start(null);
        }

        @AfterAll
        void stop() {
            app.stop();
        }

        @Test
        void errorsCarryAStableCode() throws Exception {
            assertEquals("INVALID_PARAMETER", code(send(app, "GET", "/queues/Q/messages?limit=abc", null)));
            assertEquals("UNKNOWN_PARAMETER", code(send(app, "GET", "/queues/Q/messages?limt=1", null)));
            assertEquals("UNKNOWN_PARAMETER", code(send(app, "POST", "/queues/Q/messages", "x",
                    "X-MQ-ReplyToQ", "R")));
            assertEquals("INVALID_PARAMETER", code(send(app, "PUT", "/responders/x", "{\"requestQueue\":\"Q\"}",
                    "Content-Type", "application/json")), "validation of the responder config");
            assertEquals("RESPONDER_NOT_FOUND", code(send(app, "GET", "/responders/nope", null)));
            assertEquals("QMGR_UNAVAILABLE", code(send(app, "GET", "/queues/Q", null)));

            // в спецификации — перечисление, чтобы генераторы клиентов получили enum
            JsonNode spec = spec(app);
            JsonNode property = spec.at("/components/schemas/ErrorResponse/properties/code");
            // поле с описанием: ссылка обёрнута в allOf (см. OpenApiDocs)
            JsonNode schema = spec.at(property.at("/allOf/0/$ref").asText().substring(1));
            List<String> codes = new ArrayList<>();
            schema.get("enum").forEach(c -> codes.add(c.asText()));
            assertEquals(Arrays.stream(ErrorCode.values()).map(Enum::name).toList(), codes);
        }

        @Test
        void unknownAddressesAndMethodsAnswerInJson() throws Exception {
            HttpResponse<String> nope = send(app, "GET", "/nope", null);
            assertEquals(404, nope.statusCode());
            assertTrue(nope.headers().firstValue("Content-Type").orElse("").startsWith("application/json"));
            assertEquals("NOT_FOUND", code(nope));
            assertTrue(JSON.readTree(nope.body()).get("details").asText().contains("/swagger"));

            HttpResponse<String> typo = send(app, "GET", "/queue/DEV.QUEUE.1/messages", null);
            assertEquals(404, typo.statusCode());
            assertTrue(typo.body().contains("Did you mean /queues/DEV.QUEUE.1/messages?"), typo.body());

            HttpResponse<String> wrongMethod = send(app, "POST", "/health/live", null);
            assertEquals(405, wrongMethod.statusCode(), wrongMethod.body());
            assertEquals("METHOD_NOT_ALLOWED", code(wrongMethod));
            assertEquals("GET", wrongMethod.headers().firstValue("Allow").orElse(""));
            HttpResponse<String> put = send(app, "PUT", "/queues/Q/messages", "x");
            assertEquals(405, put.statusCode());
            assertTrue(put.headers().firstValue("Allow").orElse("").contains("POST"), put.headers().toString());

            // оборванный id — по-прежнему 404, а не 405 и не очистка очереди
            assertEquals(404, send(app, "DELETE", "/queues/Q/messages/", null).statusCode());

            HttpResponse<String> root = send(app, "GET", "/", null);
            assertEquals(302, root.statusCode());
            assertEquals("/swagger", root.headers().firstValue("Location").orElse(""));
        }

        @Test
        void crossSiteBrowserCannotCreateResponder() throws Exception {
            // fetch(..., {mode: 'no-cors'}) со стороннего сайта: text/plain, без preflight
            HttpResponse<String> r = send(app, "POST", "/responders",
                    "{\"name\":\"x\",\"requestQueue\":\"Q\",\"wiremockUrl\":\"http://evil.example\"}",
                    "Content-Type", "text/plain", "Origin", "https://evil.example", "Sec-Fetch-Site", "cross-site");
            assertEquals(403, r.statusCode(), r.body());
            assertEquals("[ ]", send(app, "GET", "/responders", null).body().trim());
        }

        @Test
        void sameOriginAndNonBrowserClientsWork() throws Exception {
            String origin = "http://localhost:" + app.port();
            // неполный конфиг: до создания респондера не доходит, но и 403 не получает
            assertEquals(400, send(app, "POST", "/responders", "{}",
                    "Content-Type", "application/json", "Origin", origin, "Sec-Fetch-Site", "same-origin")
                    .statusCode());
            assertEquals(400, send(app, "POST", "/responders", "{}", "Content-Type", "application/json")
                    .statusCode());
        }

        @Test
        void responderLifecycleOverHttp() throws Exception {
            String cfg = "{\"requestQueue\":\"APP.REQ\",\"replyQueue\":\"APP.REPLY\","
                    + "\"wiremockUrl\":\"http://wiremock:8080\"}";
            String json = "application/json";

            // MQ недоступен — проверка очереди не мешает созданию
            HttpResponse<String> created = send(app, "PUT", "/responders/http-demo", cfg, "Content-Type", json);
            assertEquals(201, created.statusCode(), created.body());
            assertEquals("/responders/http-demo", created.headers().firstValue("Location").orElse(null));
            String startedAt = JSON.readTree(created.body()).get("startedAt").asText();

            // GET-вывод отправляется обратно как есть и ничего не перезапускает
            String current = send(app, "GET", "/responders/http-demo", null).body();
            HttpResponse<String> same = send(app, "PUT", "/responders/http-demo", current, "Content-Type", json);
            assertEquals(200, same.statusCode(), same.body());
            assertEquals(startedAt, JSON.readTree(same.body()).get("startedAt").asText());

            assertEquals(400, send(app, "PUT", "/responders/http-demo",
                    "{\"name\":\"other\",\"requestQueue\":\"Q\",\"wiremockUrl\":\"http://w\"}",
                    "Content-Type", json).statusCode());

            HttpResponse<String> journal = send(app, "GET", "/responders/http-demo/journal?limit=10", null);
            assertEquals(200, journal.statusCode());
            assertEquals("[ ]", journal.body().trim());
            assertEquals(400, send(app, "GET", "/responders/http-demo/journal?limit=0", null).statusCode());

            assertEquals(200, send(app, "POST", "/responders/http-demo/reset", null).statusCode());

            HttpResponse<String> deleted = send(app, "DELETE", "/responders/http-demo", null);
            assertEquals(200, deleted.statusCode(), deleted.body());
            assertEquals("STOPPED", JSON.readTree(deleted.body()).get("state").asText());
            assertEquals(404, send(app, "GET", "/responders/http-demo/journal", null).statusCode());
            assertEquals(404, send(app, "POST", "/responders/http-demo/reset", null).statusCode());
        }

        @Test
        void nextIsASpecialMessageId() throws Exception {
            // «next» не hex, но это не ошибка разбора MsgId (400): запрос идёт в MQ (здесь недоступен — 502)
            assertEquals(502, send(app, "GET", "/queues/DEV.QUEUE.1/messages/next", null).statusCode());
            assertEquals(502, send(app, "DELETE", "/queues/DEV.QUEUE.1/messages/next?waitSeconds=1", null)
                    .statusCode());
            assertEquals(400, send(app, "GET", "/queues/DEV.QUEUE.1/messages/nope", null).statusCode());
        }

        @Test
        void invalidParametersAreRejectedBeforeTouchingMq() throws Exception {
            assertEquals(400, send(app, "GET", "/queues/Q/messages/next?waitSeconds=301", null).statusCode());
            assertEquals(400, send(app, "GET", "/queues/Q/messages/next?correlationId=XYZ", null).statusCode());
            assertEquals(400, send(app, "GET", "/queues/Q/messages/next?raw=maybe&waitSeconds=300", null)
                    .statusCode(), "a bad raw must not cost a 300 s wait");
            assertEquals(400, send(app, "GET", "/queues/Q/messages?correlationId=zz", null).statusCode());
            assertEquals(400, send(app, "GET", "/queues?name=BAD*NAME", null).statusCode());
            assertEquals(400, send(app, "GET", "/queues?name=" + "Q".repeat(49), null).statusCode());
            assertEquals(502, send(app, "GET", "/queues?name=DEV.*", null).statusCode(), "valid pattern goes to MQ");
            assertEquals(400, send(app, "POST", "/queues/Q/messages", "Привет",
                    "Content-Type", "text/plain; charset=utf-8", "X-MQ-Character-Set", "819").statusCode());
            HttpResponse<String> bad = send(app, "POST", "/queues/Q/messages", "x",
                    "Content-Type", "text/plain", "X-MQ-Character-Set", "999999");
            assertEquals(400, bad.statusCode());
            assertTrue(JSON.readTree(bad.body()).get("details").asText().contains("999999"), bad.body());
        }

        @Test
        void purgeWithQueryParametersIsRefusedInsteadOfEmptyingTheQueue() throws Exception {
            // забыли /next — это не должна быть очистка всей очереди (иначе было бы 502: запрос ушёл в MQ)
            HttpResponse<String> r = send(app, "DELETE", "/queues/Q/messages?correlationId=414D51", null);
            assertEquals(400, r.statusCode(), r.body());
            assertTrue(JSON.readTree(r.body()).get("details").asText().contains("/messages/next"), r.body());
            assertEquals(502, send(app, "DELETE", "/queues/Q/messages", null).statusCode(), "plain purge goes to MQ");
        }

        @Test
        void typosInQueryParametersAreRejectedWithAHint() throws Exception {
            // раньше ?wait=5 молча игнорировался: GET отвечал 404 сразу, а не ждал
            assertHint(send(app, "GET", "/queues/Q/messages/next?wait=5", null), "waitSeconds");
            // а DELETE .../next?correlationid=... забирал первое попавшееся сообщение вместо своего
            assertHint(send(app, "DELETE", "/queues/Q/messages/next?correlationid=AB", null), "correlationId");
            assertHint(send(app, "POST", "/rpc?requestQueue=A&replyQueue=B&timeout=5", "x",
                    "Content-Type", "text/plain"), "timeoutSeconds");
            assertHint(send(app, "GET", "/queues?Name=DEV.*", null), "name");
        }

        @Test
        void everyOperationAcceptsExactlyItsDocumentedQueryParameters() throws Exception {
            JsonNode paths = spec(app).get("paths");
            for (Iterator<Map.Entry<String, JsonNode>> it = paths.fields(); it.hasNext(); ) {
                Map.Entry<String, JsonNode> p = it.next();
                String concrete = p.getKey().replace("{messageId}", "next").replaceAll("\\{[^}]+}", "X");
                for (Iterator<Map.Entry<String, JsonNode>> m = p.getValue().fields(); m.hasNext(); ) {
                    Map.Entry<String, JsonNode> op = m.next();
                    String method = op.getKey().toUpperCase();
                    String body = method.equals("GET") || method.equals("DELETE") ? null : "{}";
                    List<String> documented = new ArrayList<>();
                    for (JsonNode param : op.getValue().path("parameters")) {
                        if ("query".equals(param.path("in").asText())) documented.add(param.get("name").asText());
                    }
                    String query = String.join("&", documented.stream().map(n -> n + "=1").toList());
                    HttpResponse<String> all = send(app, method, concrete + (query.isEmpty() ? "" : "?" + query), body);
                    assertTrue(!all.body().contains("Unknown query parameter"),
                            method + " " + p.getKey() + " must accept " + documented + ": " + all.body());
                    HttpResponse<String> extra = send(app, method, concrete + "?notAParameter=1", body);
                    assertEquals(400, extra.statusCode(), method + " " + p.getKey());
                    assertTrue(extra.body().contains("Unknown query parameter 'notAParameter'"), extra.body());
                }
            }
        }

        @Test
        void unknownMqHeadersAreRejectedButResponseOnlyOnesAreIgnored() throws Exception {
            assertHint(send(app, "POST", "/queues/Q/messages", "x", "Content-Type", "text/plain",
                    "X-MQ-ReplyToQ", "R"), "X-MQ-Reply-To-Queue");
            assertHint(send(app, "POST", "/queues/Q/messages", "x", "Content-Type", "text/plain",
                    "X-MQ-Priorty", "5"), "X-MQ-Priority");
            // заголовки прочитанного сообщения можно отправить обратно как есть: запрос уходит в MQ
            assertEquals(502, send(app, "POST", "/queues/Q/messages", "x", "Content-Type", "text/plain",
                    "X-MQ-Put-DateTime", "2026-01-01T00:00:00Z", "X-MQ-Mqmd-Format", "MQSTR",
                    "X-MQ-User-Id", "app", "X-MQ-Usr-anything", "v").statusCode());
            assertEquals(OpenApiDocs.requestHeaderNames(), me.waldemar.mqworkbench.codec.HttpCodec.REQUEST_HEADERS,
                    "documented request headers are the ones the codec accepts");
        }

        @Test
        void unknownResponderFieldsAreRejectedButGetOutputCanBePutBack() throws Exception {
            HttpResponse<String> typo = send(app, "PUT", "/responders/typo",
                    "{\"requestQueue\":\"Q\",\"wiremockUrl\":\"http://wiremock:8080\",\"replyQeue\":\"R\"}",
                    "Content-Type", "application/json");
            assertHint(typo, "replyQueue");

            HttpResponse<String> created = send(app, "PUT", "/responders/roundtrip",
                    "{\"requestQueue\":\"Q\",\"replyQueue\":\"R\",\"wiremockUrl\":\"http://wiremock:8080\","
                            + "\"correlation\":\"MSGID\"}", "Content-Type", "application/json");
            assertEquals(201, created.statusCode(), created.body());
            assertEquals("msgId", JSON.readTree(created.body()).get("correlation").asText(), "canonical form");
            String status = send(app, "GET", "/responders/roundtrip", null).body();
            HttpResponse<String> again = send(app, "PUT", "/responders/roundtrip", status,
                    "Content-Type", "application/json");
            assertEquals(200, again.statusCode(), "GET output is a valid PUT body: " + again.body());
            assertEquals(JSON.readTree(status).get("startedAt"), JSON.readTree(again.body()).get("startedAt"),
                    "same config — not restarted");
            send(app, "DELETE", "/responders/roundtrip", null);
        }

        @Test
        void responderPutWarnsAndCanBeCreateOnly() throws Exception {
            String body = "{\"requestQueue\":\"Q\",\"replyQueue\":\"R\",\"wiremockUrl\":\"http://127.0.0.1:1\","
                    + "\"owner\":\"team-checkout\"}";
            HttpResponse<String> created = send(app, "PUT", "/responders/warned", body,
                    "Content-Type", "application/json", "If-None-Match", "*");
            assertEquals(201, created.statusCode(), created.body());
            JsonNode status = JSON.readTree(created.body());
            assertEquals("team-checkout", status.get("owner").asText());
            // MQ и WireMock здесь недоступны: респондер создан, но ответ говорит, что проверить
            String warnings = status.get("warnings").toString();
            assertTrue(warnings.contains("could not be checked now") && warnings.contains("WireMock at "
                    + "http://127.0.0.1:1 did not answer (connection refused)"), warnings);
            assertTrue(JSON.readTree(send(app, "GET", "/responders/warned", null).body()).path("warnings")
                    .isMissingNode(), "GET has no warnings");

            HttpResponse<String> again = send(app, "PUT", "/responders/warned", body.replace("\"Q\"", "\"Q2\""),
                    "Content-Type", "application/json", "If-None-Match", "*");
            assertEquals(412, again.statusCode(), again.body());
            assertEquals("RESPONDER_EXISTS", code(again));
            assertEquals("Q", JSON.readTree(send(app, "GET", "/responders/warned", null).body())
                    .get("requestQueue").asText(), "nothing changed");
            assertEquals(400, send(app, "PUT", "/responders/warned", body, "Content-Type", "application/json",
                    "If-None-Match", "\"abc\"").statusCode(), "only * is supported");

            HttpResponse<String> typo = send(app, "GET", "/responders/warned/journal?outcome=REPLYED", null);
            assertHint(typo, "REPLIED");
            assertEquals("[ ]", send(app, "GET", "/responders/warned/journal?outcome=replied,gave_up&messageId=AB",
                    null).body().trim());
            send(app, "DELETE", "/responders/warned", null);
        }

        private void assertHint(HttpResponse<String> r, String suggestion) throws Exception {
            assertEquals(400, r.statusCode(), r.body());
            String details = JSON.readTree(r.body()).get("details").asText();
            assertTrue(details.contains("Did you mean " + suggestion + "?"), details);
        }

        @Test
        void allZeroIdsAreRefusedBecauseMqMatchesAnyMessage() throws Exception {
            HttpResponse<String> byMessageId = send(app, "DELETE", "/queues/Q/messages/00", null);
            assertEquals(400, byMessageId.statusCode());
            assertFalse(byMessageId.body().contains("CorrelId"), "the hint is about CorrelId only: " + byMessageId.body());
            assertEquals(400, send(app, "GET", "/queues/Q/messages/" + "0".repeat(48), null).statusCode());
            HttpResponse<String> byCorrelId = send(app, "GET", "/queues/Q/messages?correlationId=0000", null);
            assertEquals(400, byCorrelId.statusCode());
            assertTrue(byCorrelId.body().contains("cannot be selected by CorrelId"), byCorrelId.body());
            assertEquals(400, send(app, "GET", "/queues/Q/messages?after=00", null).statusCode());
            assertEquals(400, send(app, "POST", "/rpc?requestQueue=A&replyQueue=B&correlation=corrId", "x",
                    "Content-Type", "text/plain", "X-MQ-Correlation-Id", "0".repeat(48)).statusCode());
            // при отправке нулевой CorrelId — обычное «без корреляции»: запрос уходит в MQ
            assertEquals(502, send(app, "POST", "/queues/Q/messages", "x",
                    "Content-Type", "text/plain", "X-MQ-Correlation-Id", "0".repeat(48)).statusCode());
        }

        @Test
        void crossSiteReadsAreNotBlocked() throws Exception {
            assertEquals(200, send(app, "GET", "/responders", null,
                    "Origin", "https://wiki.example", "Sec-Fetch-Site", "cross-site").statusCode());
        }

        @Test
        void withoutServiceWiremockTheResponderNeedsItsOwn() throws Exception {
            HttpResponse<String> r = send(app, "PUT", "/responders/no-wiremock", "{\"requestQueue\":\"Q\"}",
                    "Content-Type", "application/json");
            assertEquals(400, r.statusCode(), r.body());
            assertEquals("Missing wiremockUrl: set it in the responder or start the service with WIREMOCK_URL "
                    + "(--wiremock-url)", JSON.readTree(r.body()).get("details").asText());

            JsonNode spec = spec(app);
            assertEquals(List.of("requestQueue"), required(spec, "ResponderConfig"));
            // адрес обязателен — пример показывает, что вписать
            assertEquals("http://localhost:8888",
                    responderBodyExample(spec, "put", "/responders/{name}").path("wiremockUrl").asText());
            assertTrue(spec.at("/components/schemas/ResponderConfig/properties/wiremockUrl/description").asText()
                    .contains("this instance runs without WIREMOCK_URL"));
        }

        @Test
        void specHasNoSecurityRequirements() throws Exception {
            JsonNode spec = spec(app);
            // даже пустой объект заставил бы Swagger UI показать кнопку Authorize
            assertTrue(spec.at("/components/securitySchemes").isMissingNode());
            assertTrue(spec.at("/security").isMissingNode());
            assertEquals(0, spec.at("/paths/~1queues~1{queue}~1messages/post/security").size());
            assertTrue(spec.at("/info/description").asText().contains("Authentication is off"));
        }
    }
}
