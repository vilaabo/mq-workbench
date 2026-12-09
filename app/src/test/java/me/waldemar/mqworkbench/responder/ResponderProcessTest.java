package me.waldemar.mqworkbench.responder;

import com.ibm.mq.MQException;
import com.ibm.mq.MQMessage;
import com.ibm.mq.constants.MQConstants;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import me.waldemar.mqworkbench.config.AppConfig;
import me.waldemar.mqworkbench.mq.Messages;
import me.waldemar.mqworkbench.mq.MqConnectionFactory;
import me.waldemar.mqworkbench.mq.PutOptions;
import me.waldemar.mqworkbench.mq.StoredMessage;
import me.waldemar.mqworkbench.responder.JournalEntry.DeliveryOutcome;
import me.waldemar.mqworkbench.responder.Responder.Disposition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Обработка одной доставки респондером — без брокера: WireMock подменён HTTP-сервером из JDK,
 * отправка ответа — сборщиком. Цикл MQ (get/commit/backout) здесь не участвует.
 */
class ResponderProcessTest {

    private static final AppConfig MQ = new AppConfig("127.0.0.1", 1, "CH", "QM1", null, null, 0, null, null);
    private static final byte[] MSG_ID = Messages.padId(Messages.fromHex("A1A2A3"));
    private static final byte[] CORREL_ID = Messages.padId(Messages.fromHex("C1C2C3"));

    /** Что ответить и что запомнить о запросе. */
    interface Stub {
        void handle(HttpExchange exchange) throws IOException;
    }

    private HttpServer wiremock;
    private volatile Stub stub;
    private final List<String> paths = new ArrayList<>();
    private final List<Headers> headers = new ArrayList<>();
    private final List<String> bodies = new ArrayList<>();
    private final List<Object[]> sent = new ArrayList<>();

    @BeforeEach
    void startWiremock() throws IOException {
        wiremock = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        wiremock.setExecutor(Executors.newCachedThreadPool());
        wiremock.createContext("/", exchange -> {
            synchronized (paths) {
                paths.add(exchange.getRequestURI().getRawPath());
                headers.add(exchange.getRequestHeaders());
                bodies.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            }
            stub.handle(exchange);
        });
        wiremock.start();
    }

    @AfterEach
    void stopWiremock() {
        wiremock.stop(0);
    }

    private String wiremockUrl() {
        return "http://127.0.0.1:" + wiremock.getAddress().getPort();
    }

    private Responder responder(String url, String replyQueue, int timeoutSeconds) {
        ResponderConfig cfg = new ResponderConfig("t", "REQ.Q", replyQueue, url, null, null, null,
                timeoutSeconds, null).normalized();
        cfg.validate();
        return new Responder(cfg, new MqConnectionFactory(MQ));
    }

    private Responder responder() {
        return responder(wiremockUrl(), "FALLBACK.REPLY.Q", 2);
    }

    private static MQMessage request(String body, Map<String, String> props, String replyToQueue, int report)
            throws IOException {
        PutOptions opts = new PutOptions(MQConstants.MQMT_REQUEST, null, null, null, MSG_ID, CORREL_ID,
                replyToQueue, null, null, null, null, props);
        MQMessage m = Messages.build(body.getBytes(StandardCharsets.UTF_8), opts);
        m.report = report;
        m.seek(0);
        return m;
    }

    private static MQMessage request() throws IOException {
        return request("{\"orderId\":42}", Map.of("operation", "CreateOrder"), "CLIENT.REPLY.Q", 0);
    }

    private Responder.ReplySender capture() {
        return (reply, queue, queueManager) -> sent.add(new Object[]{reply, queue, queueManager});
    }

    private static Stub respond(int status, String body, String... headerPairs) {
        return exchange -> {
            for (int i = 0; i < headerPairs.length; i += 2) {
                exchange.getResponseHeaders().add(headerPairs[i], headerPairs[i + 1]);
            }
            byte[] bytes = body == null ? new byte[0] : body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            if (bytes.length > 0) exchange.getResponseBody().write(bytes);
            exchange.close();
        };
    }

    private static StoredMessage parsed(MQMessage reply) throws IOException {
        reply.seek(0);
        return Messages.parse(reply, false);
    }

    @Test
    void repliesWithStubBodyPropertiesAndCorrelation() throws Exception {
        stub = respond(200, "{\"result\":\"approved\"}", "Content-Type", "application/json",
                "X-MQ-Properties", "{\"operation\":\"CreateOrderResponse\"}");
        Responder r = responder();

        assertEquals(Disposition.COMMIT, r.process(request(), capture()));

        assertEquals(List.of("/mq/CreateOrder"), paths);
        Headers h = headers.get(0);
        assertEquals("REQ.Q", h.getFirst("X-MQ-Queue"));
        assertEquals("REQUEST", h.getFirst("X-MQ-Message-Type"));
        assertEquals("CLIENT.REPLY.Q", h.getFirst("X-MQ-Reply-To-Queue"));
        assertEquals(Messages.hex(MSG_ID), h.getFirst("X-MQ-Message-Id"));
        assertEquals("{\"orderId\":42}", bodies.get(0));

        assertEquals(1, sent.size());
        assertEquals("CLIENT.REPLY.Q", sent.get(0)[1], "reply goes to the request's ReplyToQ");
        StoredMessage reply = parsed((MQMessage) sent.get(0)[0]);
        assertEquals("{\"result\":\"approved\"}", new String(reply.body(), StandardCharsets.UTF_8));
        assertEquals(MQConstants.MQMT_REPLY, reply.messageType());
        assertArrayEquals(MSG_ID, reply.correlationId(), "standard correlation: CorrelId = request MsgId");
        assertEquals(Map.of("operation", "CreateOrderResponse"), reply.properties());

        ResponderStatus s = r.status();
        assertEquals(1, s.received());
        assertEquals(1, s.replied());
        assertEquals(0, s.errors());
        JournalEntry e = r.journal(10).get(0);
        assertEquals(DeliveryOutcome.REPLIED, e.outcome());
        assertEquals(200, e.stub().status());
        assertEquals("CLIENT.REPLY.Q", e.reply().queue());
        assertEquals("CreateOrder", e.operation());
        assertEquals("{\"orderId\":42}", e.request().bodyPreview());
        // в журнале — и что ушло в ответ: тело и свойства, которые поставил стаб
        assertEquals("{\"result\":\"approved\"}", e.reply().bodyPreview());
        assertEquals(Map.of("operation", "CreateOrderResponse"), e.reply().properties());
        assertEquals("REPLY", e.reply().messageType());
        assertEquals(1, e.seq());
    }

    @Test
    void messageWithAnUnparsableTypedPropertyIsStillAnswered() throws Exception {
        // раньше NumberFormatException из парсера IBM уходил в цикл переподключения: сообщение
        // откатывалось и приходило снова — респондер застревал на нём навсегда
        stub = respond(200, "<ok/>", "Content-Type", "application/xml");
        byte[] folder = "<usr><operation>CreateOrder</operation><n dt='i4'>abc</n></usr>"
                .getBytes(StandardCharsets.UTF_8);
        byte[] padded = Arrays.copyOf(folder, (folder.length + 3) / 4 * 4);
        Arrays.fill(padded, folder.length, padded.length, (byte) ' ');
        MQMessage m = new MQMessage();
        m.format = MQConstants.MQFMT_RF_HEADER_2;
        m.characterSet = 1208;
        m.messageType = MQConstants.MQMT_REQUEST;
        m.messageId = MSG_ID;
        m.replyToQueueName = "CLIENT.REPLY.Q";
        m.writeString(MQConstants.MQRFH_STRUC_ID);
        m.writeInt(MQConstants.MQRFH_VERSION_2);
        m.writeInt(MQConstants.MQRFH_STRUC_LENGTH_FIXED_2 + 4 + padded.length);
        m.writeInt(m.encoding);
        m.writeInt(1208);
        m.writeString(MQConstants.MQFMT_STRING);
        m.writeInt(MQConstants.MQRFH_NONE);
        m.writeInt(1208);
        m.writeInt(padded.length);
        m.write(padded);
        m.write("{}".getBytes(StandardCharsets.UTF_8));
        m.seek(0);

        assertEquals(Disposition.COMMIT, responder().process(m, capture()));
        assertEquals(List.of("/mq/CreateOrder"), paths);
        assertEquals(1, sent.size(), "the reply was sent");
    }

    @Test
    void stubSeesTheMessageLikeGetAndAnswersLikePost() throws Exception {
        stub = respond(200, "<ok/>", "Content-Type", "application/xml",
                "X-MQ-Usr-status", "accepted",
                "X-MQ-Priority", "3",
                "X-MQ-Character-Set", "1251",
                "X-MQ-Correlation-Id", "DEADBEEF");
        Responder r = responder();
        assertEquals(DeliveryOutcome.REPLIED, r.process(request(), capture()) == Disposition.COMMIT
                ? r.journal(1).get(0).outcome() : null);

        // запрос: те же заголовки, что у GET сообщения, плюс операция и очередь
        Headers h = headers.get(0);
        assertEquals("CreateOrder", h.getFirst("X-MQ-Usr-operation"));
        assertEquals("MQHRF2", h.getFirst("X-MQ-Mqmd-Format"));
        assertEquals("CreateOrder", h.getFirst("X-MQ-Operation"));
        assertTrue(h.getFirst("Content-Type").startsWith("application/json"), h.getFirst("Content-Type"));

        // ответ: заголовки стаба по правилам POST — свойства, приоритет, CCSID, а CorrelId перекрывает режим
        StoredMessage reply = parsed((MQMessage) sent.get(0)[0]);
        assertEquals("accepted", reply.properties().get("status"));
        assertEquals(3, reply.priority());
        assertEquals(1251, reply.bodyCharacterSet());
        assertEquals("<ok/>", new String(reply.body(), "windows-1251"));
        assertArrayEquals(Messages.padId(Messages.fromHex("DEADBEEF")), reply.correlationId());
        assertEquals(MQConstants.MQMT_REPLY, reply.messageType(), "REPLY unless the stub says otherwise");
    }

    @Test
    void invalidStubHeadersAreAStubError() throws Exception {
        stub = respond(200, "x", "X-MQ-Priority", "high");
        Responder r = responder();
        assertEquals(Disposition.COMMIT, r.process(request(), capture()));
        assertTrue(sent.isEmpty());
        JournalEntry e = r.journal(1).get(0);
        assertEquals(DeliveryOutcome.STUB_ERROR, e.outcome());
        assertTrue(e.error().contains("X-MQ-Priority"), e.error());
    }

    @Test
    void passCorrelIdReportFlagIsHonored() throws Exception {
        stub = respond(200, "ok");
        Responder r = responder();
        r.process(request("x", Map.of("operation", "Op"), "CLIENT.REPLY.Q", MQConstants.MQRO_PASS_CORREL_ID),
                capture());
        assertArrayEquals(CORREL_ID, parsed((MQMessage) sent.get(0)[0]).correlationId());
    }

    @Test
    void status204MeansSilence() throws Exception {
        stub = respond(204, null);
        Responder r = responder();
        assertEquals(Disposition.COMMIT, r.process(request(), capture()));
        assertTrue(sent.isEmpty());
        assertEquals(1, r.status().silenced());
        assertEquals(DeliveryOutcome.SILENCED, r.journal(1).get(0).outcome());
    }

    /** Настоящий ответ WireMock 3.13, когда ни один стаб не подошёл: ближайший стаб с именем. */
    private static final String NEAR_MISS = """

                                                           Request was not matched
                                                           =======================

            -----------------------------------------------------------------------------------------------------------------------
            | Closest stub                                             | Request                                                  |
            -----------------------------------------------------------------------------------------------------------------------
                                                                       |
            dictionary-service: financial_sources_iabs (фильтр code)   |
                                                                       |
            POST                                                       | POST
            [path] /dictionary-service/service/dictionary/list         | /mq/CreateOrder                                     <<<<< URL does not match
                                                                       |
            $.name [equalTo] financial_sources_iabs                    | {"probe":true}                                      <<<<< Body does not match
                                                                       |
            -----------------------------------------------------------------------------------------------------------------------
            """;

    /** Ближайший стаб без имени: WireMock показывает его метод и URL. */
    private static final String NEAR_MISS_UNNAMED = """

                                                           Request was not matched
                                                           =======================

            -----------------------------------------------------------------------------------------------------------------------
            | Closest stub                                             | Request                                                  |
            -----------------------------------------------------------------------------------------------------------------------
                                                                       |
            POST                                                       | POST
            /mq/CreateOrdr                                             | /mq/CreateOrder                                     <<<<< URL does not match
                                                                       |
            X-MQ-Queue: REQ.Q                                          | X-MQ-Queue: OTHER.Q                                 <<<<< Header does not match
                                                                       |
                                                                       |
            -----------------------------------------------------------------------------------------------------------------------
            """;

    /** Длинное имя и URL WireMock переносит на следующие строки левой колонки. */
    private static final String NEAR_MISS_WRAPPED = """

                                                           Request was not matched
                                                           =======================

            -----------------------------------------------------------------------------------------------------------------------
            | Closest stub                                             | Request                                                  |
            -----------------------------------------------------------------------------------------------------------------------
                                                                       |
            orders | a very long stub name that certainly does not     |
            fit into the left column of the report                     |
                                                                       |
            POST                                                       | POST
            /mq/CreateOrder/with/a/very/long/path/that/also/does/not/  | /mq/CreateOrder                                     <<<<< URL does not match
            fit/into/the/column                                        |
                                                                       |
                                                                       |
            -----------------------------------------------------------------------------------------------------------------------
            """;

    @Test
    void unmatchedStubIsOneShortLineAndTheReportStaysInTheJournal() throws Exception {
        stub = respond(404, NEAR_MISS, "Content-Type", "text/plain;charset=UTF-8");
        Responder r = responder();

        assertEquals(Disposition.COMMIT, r.process(request(), capture()), "a non-2xx is final: message dropped");
        assertTrue(sent.isEmpty());
        assertEquals(1, r.status().errors());
        String expected = "no WireMock stub matched POST /mq/CreateOrder; closest stub: dictionary-service: "
                + "financial_sources_iabs (фильтр code). Full report: GET /responders/t/journal?outcome=STUB_ERROR";
        assertEquals(expected, r.status().lastError());
        JournalEntry e = r.journal(1).get(0);
        assertEquals(DeliveryOutcome.STUB_ERROR, e.outcome());
        assertEquals(expected, e.error());
        assertEquals(404, e.stub().status());
        assertEquals(NEAR_MISS, e.stub().bodyPreview(), "the whole report is in the journal");
    }

    @Test
    void unnamedClosestStubIsShownByMethodAndUrl() throws Exception {
        stub = respond(404, NEAR_MISS_UNNAMED, "Content-Type", "text/plain;charset=UTF-8");
        Responder r = responder();
        r.process(request(), capture());
        assertEquals("no WireMock stub matched POST /mq/CreateOrder; closest stub: POST /mq/CreateOrdr. "
                + "Full report: GET /responders/t/journal?outcome=STUB_ERROR", r.status().lastError());

        assertEquals("orders | a very long stub name that certainly does not fit into the left column of the report",
                NearMissReport.closestStub(NEAR_MISS_WRAPPED));
        // любой метод и шаблон пути — тоже как есть
        assertEquals("ANY [path regex] /mq/Create.*", NearMissReport.closestStub(NEAR_MISS_UNNAMED
                .replace(String.format("%-59s| POST", "POST"), String.format("%-59s| POST", "ANY"))
                .replace(String.format("%-59s|", "/mq/CreateOrdr"),
                        String.format("%-59s|", "[path regex] /mq/Create.*"))));
    }

    @Test
    void wiremockWithoutStubsIsSaidSo() throws Exception {
        // так WireMock 3.13 отвечает, когда в нём нет ни одного маппинга
        stub = respond(404, "No response could be served as there are no stub mappings in this WireMock instance.",
                "Content-Type", "text/plain;charset=UTF-8");
        Responder r = responder();
        r.process(request(), capture());
        assertEquals("no WireMock stub matched POST /mq/CreateOrder: WireMock has no stubs "
                + "(mappings not loaded, or wrong wiremockUrl?)", r.status().lastError());
        assertEquals(DeliveryOutcome.STUB_ERROR, r.journal(1).get(0).outcome());
    }

    @Test
    void unrecognisedNotFoundBodyGetsAGenericLine() throws Exception {
        String body = "Request was not matched\n=======================\nClosest stub: /mq/CreateOrdr";
        stub = respond(404, body, "Content-Type", "text/plain");
        Responder r = responder();
        r.process(request(), capture());
        assertEquals("no WireMock stub matched POST /mq/CreateOrder; see the journal: "
                + "GET /responders/t/journal?outcome=STUB_ERROR", r.status().lastError());
        assertEquals(body, r.journal(1).get(0).stub().bodyPreview());

        // разбор не падает ни на чём
        for (String junk : new String[]{null, "", "| Closest stub", "| Closest stub |\n---\n", "<html>404</html>",
                "| Closest stub   | Request |\n" + "-".repeat(20) + "\n" + "-".repeat(20) + "\n"}) {
            assertNull(NearMissReport.closestStub(junk), String.valueOf(junk));
        }
        assertNotNull(NearMissReport.closestStub(NEAR_MISS.replace("\n", "\r\n")), "CRLF line ends");
    }

    @Test
    void stubThatAnswers404ItselfKeepsStatusAndBody() throws Exception {
        // стаб негативного сценария: WireMock нашёл его и помечает ответ заголовком Matched-Stub-Id
        stub = respond(404, "order not found", "Matched-Stub-Id", "dd187f43-3da1-4568-aa6a-883a453f0549");
        Responder r = responder();
        r.process(request(), capture());
        assertEquals("WireMock returned HTTP 404 for operation=CreateOrder: order not found", r.status().lastError());
    }

    @Test
    void otherStatusesKeepStatusAndBodySnippet() throws Exception {
        stub = respond(500, "boom\n  stack", "Content-Type", "text/plain");
        Responder r = responder();
        r.process(request(), capture());
        assertEquals("WireMock returned HTTP 500 for operation=CreateOrder: boom stack", r.status().lastError());
        assertEquals(DeliveryOutcome.STUB_ERROR, r.journal(1).get(0).outcome());
    }

    @Test
    void noReplyQueueDropsTheMessage() throws Exception {
        stub = respond(200, "ok");
        Responder r = responder(wiremockUrl(), null, 2);
        assertEquals(Disposition.COMMIT, r.process(request("x", Map.of(), null, 0), capture()));
        assertTrue(sent.isEmpty());
        assertEquals(DeliveryOutcome.NO_REPLY_QUEUE, r.journal(1).get(0).outcome());
        assertEquals(1, r.status().errors());
    }

    @Test
    void unreachableWiremockKeepsMessagesInTheQueueWithoutGivingUp() throws Exception {
        int closedPort;
        try (ServerSocket s = new ServerSocket(0)) {
            closedPort = s.getLocalPort();
        }
        Responder r = responder("http://127.0.0.1:" + closedPort, "R.Q", 2);
        for (int i = 0; i < Responder.MAX_ATTEMPTS + 2; i++) {
            assertEquals(Disposition.BACKOUT, r.process(request(), capture()), "attempt " + (i + 1));
        }
        ResponderStatus s = r.status();
        assertEquals("STUB_UNAVAILABLE", s.state());
        assertEquals(1, s.received(), "redeliveries of one message count once");
        assertEquals(Responder.MAX_ATTEMPTS + 2, s.retried());
        assertEquals(0, s.errors());
        assertEquals(DeliveryOutcome.STUB_UNAVAILABLE, r.journal(1).get(0).outcome());
    }

    @Test
    void slowStubIsRetriedThenDropped() throws Exception {
        stub = exchange -> {
            try {
                Thread.sleep(1_500);
            } catch (InterruptedException ignored) {
                // сервер останавливается
            }
            respond(200, "late").handle(exchange);
        };
        Responder r = responder(wiremockUrl(), "R.Q", 1);

        List<Disposition> dispositions = new ArrayList<>();
        for (int i = 0; i < Responder.MAX_ATTEMPTS; i++) dispositions.add(r.process(request(), capture()));

        assertEquals(List.of(Disposition.BACKOUT, Disposition.BACKOUT, Disposition.COMMIT), dispositions);
        List<JournalEntry> journal = r.journal(10);
        assertEquals(DeliveryOutcome.GAVE_UP, journal.get(0).outcome());
        assertEquals(3, journal.get(0).attempt());
        assertEquals(DeliveryOutcome.RETRYING, journal.get(1).outcome());
        assertEquals(1, journal.get(2).attempt());
        ResponderStatus s = r.status();
        assertEquals(1, s.received());
        assertEquals(2, s.retried());
        assertEquals(1, s.errors());
        assertTrue(sent.isEmpty());
    }

    @Test
    void failedReplyPutIsRetried() throws Exception {
        stub = respond(200, "ok");
        Responder r = responder();
        Responder.ReplySender failing = (reply, q, qm) -> {
            throw new MQException(MQConstants.MQCC_FAILED, MQConstants.MQRC_Q_FULL, this);
        };
        assertEquals(Disposition.BACKOUT, r.process(request(), failing));
        JournalEntry e = r.journal(1).get(0);
        assertEquals(DeliveryOutcome.RETRYING, e.outcome());
        assertTrue(e.error().contains("MQRC_Q_FULL"), e.error());
    }

    @Test
    void lostConnectionWhileReplyingIsLeftToTheMqLoop() throws Exception {
        stub = respond(200, "ok");
        Responder r = responder();
        Responder.ReplySender broken = (reply, q, qm) -> {
            throw new MQException(MQConstants.MQCC_FAILED, MQConstants.MQRC_CONNECTION_BROKEN, this);
        };
        assertThrows(MQException.class, () -> r.process(request(), broken));
        assertEquals(DeliveryOutcome.RETURNED_TO_QUEUE, r.journal(1).get(0).outcome());
        assertEquals(0, r.status().errors());
    }

    @Test
    void nonAsciiOperationStillReachesTheStub() throws Exception {
        stub = respond(200, "ok");
        Responder r = responder();
        assertEquals(Disposition.COMMIT,
                r.process(request("x", Map.of("operation", "Создать заказ"), "R.Q", 0), capture()));
        assertEquals("/mq/%D0%A1%D0%BE%D0%B7%D0%B4%D0%B0%D1%82%D1%8C%20%D0%B7%D0%B0%D0%BA%D0%B0%D0%B7",
                paths.get(0));
        assertTrue(headers.get(0).getFirst("X-MQ-Encoded-Headers").contains("X-MQ-Operation"));
        assertEquals(DeliveryOutcome.REPLIED, r.journal(1).get(0).outcome());
    }

    @Test
    void stubResponseHeaderNamesKeepTheirCase() throws Exception {
        // MQ-свойства чувствительны к регистру. JDK HttpServer сам переписывает имена заголовков
        // (X-mq-usr-orderstatus), поэтому этот стаб пишет ответ байтами — как его пишет WireMock
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            Thread.ofVirtual().start(() -> {
                try (Socket s = server.accept()) {
                    readRequest(s.getInputStream());
                    s.getOutputStream().write(("HTTP/1.1 200 OK\r\n"
                            + "Content-Type: application/json\r\n"
                            + "X-MQ-Usr-orderStatus: ACCEPTED\r\n"
                            + "Content-Length: 2\r\n"
                            + "Connection: close\r\n\r\n{}").getBytes(StandardCharsets.US_ASCII));
                } catch (IOException ignored) {
                    // тест увидит, что ответа нет
                }
            });
            Responder r = responder("http://127.0.0.1:" + server.getLocalPort(), "R.Q", 2);

            assertEquals(Disposition.COMMIT, r.process(request(), capture()));

            StoredMessage reply = parsed((MQMessage) sent.get(0)[0]);
            assertEquals(Map.of("orderStatus", "ACCEPTED"), reply.properties());
            assertEquals(Map.of("orderStatus", "ACCEPTED"), r.journal(1).get(0).reply().properties());
        }
    }

    /** Читает HTTP-запрос целиком: заголовки до пустой строки и тело по Content-Length. */
    private static void readRequest(InputStream in) throws IOException {
        StringBuilder head = new StringBuilder();
        while (!head.toString().endsWith("\r\n\r\n")) {
            int b = in.read();
            if (b < 0) return;
            head.append((char) b);
        }
        int length = 0;
        for (String line : head.toString().split("\r\n")) {
            if (line.toLowerCase(java.util.Locale.ROOT).startsWith("content-length:")) {
                length = Integer.parseInt(line.substring("content-length:".length()).trim());
            }
        }
        in.readNBytes(length);
    }

    @Test
    void stoppingResponderReturnsMessageWithoutCallingTheStub() throws Exception {
        stub = respond(200, "ok");
        Responder r = responder();
        r.stop();
        assertEquals(Disposition.BACKOUT, r.process(request(), capture()));
        assertTrue(paths.isEmpty());
        assertEquals(DeliveryOutcome.RETURNED_TO_QUEUE, r.journal(1).get(0).outcome());
    }

    @Test
    void interruptDuringStubCallReturnsMessageAtOnce() throws Exception {
        stub = exchange -> {
            try {
                Thread.sleep(5_000);
            } catch (InterruptedException ignored) {
                // сервер останавливается
            }
            respond(200, "late").handle(exchange);
        };
        Responder r = responder(wiremockUrl(), "R.Q", 10);
        Disposition[] result = new Disposition[1];
        // stop() прерывает поток респондера — здесь его роль играет t
        Thread t = Thread.ofVirtual().start(() -> {
            try {
                result[0] = r.process(request(), capture());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        Thread.sleep(500);
        long started = System.nanoTime();
        t.interrupt();
        t.join(3_000);

        assertTrue((System.nanoTime() - started) / 1_000_000 < 2_000, "does not wait for the slow stub");
        assertEquals(Disposition.BACKOUT, result[0]);
        assertEquals(DeliveryOutcome.RETURNED_TO_QUEUE, r.journal(1).get(0).outcome());
        assertTrue(sent.isEmpty());
    }

    @Test
    void resetZeroesCountersAndJournal() throws Exception {
        stub = respond(404, "no");
        Responder r = responder();
        r.process(request(), capture());
        r.reset();
        ResponderStatus s = r.status();
        assertEquals(0, s.received());
        assertEquals(0, s.errors());
        assertNull(s.lastError());
        assertTrue(r.journal(10).isEmpty());
    }

    @Test
    void journalKeepsNewestEntriesUpToCapacity() throws Exception {
        stub = respond(204, null);
        Responder r = responder();
        for (int i = 0; i < Responder.JOURNAL_CAPACITY + 5; i++) {
            r.process(request("m" + i, Map.of("operation", "Op"), "R.Q", 0), capture());
        }
        List<JournalEntry> journal = r.journal(Responder.JOURNAL_CAPACITY + 50);
        assertEquals(Responder.JOURNAL_CAPACITY, journal.size());
        assertEquals("m" + (Responder.JOURNAL_CAPACITY + 4), journal.get(0).request().bodyPreview());
    }
}
