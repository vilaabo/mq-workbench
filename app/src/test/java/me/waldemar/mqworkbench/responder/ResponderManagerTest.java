package me.waldemar.mqworkbench.responder;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ibm.mq.MQException;
import com.ibm.mq.constants.MQConstants;
import me.waldemar.mqworkbench.config.AppConfig;
import me.waldemar.mqworkbench.mq.MqConnectionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Реестр респондеров и файл респондеров. Респондеры по-настоящему стартуют и пытаются подключиться
 * к закрытому порту — им это не мешает останавливаться; проверка очереди подменена.
 */
class ResponderManagerTest {

    private static final AppConfig MQ = new AppConfig("127.0.0.1", 1, "CH", "QM1", null, null, 0, null, null);
    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir
    Path dir;

    private final List<ResponderManager> managers = new ArrayList<>();

    @AfterEach
    void stopEverything() {
        managers.forEach(ResponderManager::stopAll);
    }

    private ResponderManager manager(Path file, ResponderManager.QueueProbe probe) {
        return manager(file, probe, url -> null);
    }

    private ResponderManager manager(Path file, ResponderManager.QueueProbe probe, ResponderManager.StubProbe stub) {
        return manager(file, probe, stub, null);
    }

    private ResponderManager manager(Path file, ResponderManager.QueueProbe probe, ResponderManager.StubProbe stub,
                                     String defaultWiremockUrl) {
        ResponderManager m = new ResponderManager(new MqConnectionFactory(MQ),
                file == null ? null : new ResponderStore(file), probe, stub, defaultWiremockUrl);
        managers.add(m);
        return m;
    }

    /** Сервис, запущенный с WIREMOCK_URL. */
    private ResponderManager managerWithDefault(Path file, String defaultWiremockUrl) {
        return manager(file, queue -> {}, url -> null, defaultWiremockUrl);
    }

    /** Без wiremockUrl — респондер следует за WireMock сервиса. */
    private static ResponderConfig withoutWiremock(String queue) {
        return new ResponderConfig(null, queue, "REPLY.Q", null, null, null, null, null, null);
    }

    /** Вывод GET /responders/{name} как тело PUT. */
    private static ResponderConfig asBody(ResponderStatus s) {
        return new ResponderConfig(s.name(), s.requestQueue(), s.replyQueue(), s.wiremockUrl(), s.pathTemplate(),
                s.operationProperty(), s.correlation(), s.wiremockTimeoutSeconds(), s.useRequestReplyToQueue(),
                s.description(), s.owner());
    }

    private ResponderManager manager(Path file) {
        return manager(file, queue -> {});
    }

    private static ResponderConfig config(String name, String queue) {
        return new ResponderConfig(name, queue, "REPLY.Q", "http://wiremock:8080", null, null, null, null, null);
    }

    private static JsonNode read(Path file) throws IOException {
        return JSON.readTree(file.toFile());
    }

    @Test
    void changesAreSavedAndRestoredAfterRestart() throws Exception {
        Path file = dir.resolve("responders.json");
        ResponderManager first = manager(file);
        first.create(config("orders", "ORDERS.REQ"));
        first.put("payments", config(null, "PAYMENTS.REQ"));

        JsonNode saved = read(file);
        assertEquals(2, saved.size());
        assertEquals("orders", saved.get(0).get("name").asText());
        assertEquals("/mq/{operation}", saved.get(0).get("pathTemplate").asText(), "defaults are written out");
        assertEquals("payments", saved.get(1).get("name").asText());

        first.stopAll();
        assertEquals(2, read(file).size(), "shutdown does not touch the file");

        ResponderManager second = manager(file);
        second.startFromStore();
        assertEquals(List.of("orders", "payments"), second.list().stream().map(ResponderStatus::name).toList());
        assertEquals("PAYMENTS.REQ", second.status("payments").requestQueue());
    }

    @Test
    void savedRespondersStartOnlyAfterThePortIsOpen() throws Exception {
        Path file = dir.resolve("responders.json");
        manager(file).create(config("orders", "ORDERS.REQ"));

        ResponderManager restarted = manager(file);
        List<String> runningWhileListening = new ArrayList<>();
        restarted.startFromStore(() -> restarted.list().forEach(s -> runningWhileListening.add(s.name())));
        assertEquals(List.of(), runningWhileListening, "nothing listens on a queue before the port is bound");
        assertEquals(List.of("orders"), restarted.list().stream().map(ResponderStatus::name).toList());

        // порт не открылся — исключение наружу, ни один респондер не запущен, файл цел
        ResponderManager failed = manager(file);
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> failed.startFromStore(() -> { throw new IllegalStateException("port busy"); }));
        assertEquals("port busy", e.getMessage());
        assertTrue(failed.list().isEmpty());
        assertEquals(1, read(file).size());
    }

    @Test
    void putWithTheSameConfigKeepsTheRunningInstance() {
        ResponderManager m = manager(null);
        ResponderManager.Upsert created = m.put("orders", config(null, "ORDERS.REQ"));
        assertTrue(created.created());

        ResponderManager.Upsert same = m.put("orders", config("orders", "ORDERS.REQ"));
        assertFalse(same.created());
        assertEquals(created.status().startedAt(), same.status().startedAt(), "not restarted");

        ResponderManager.Upsert changed = m.put("orders", config(null, "ORDERS.V2.REQ"));
        assertFalse(changed.created());
        assertEquals("ORDERS.V2.REQ", m.status("orders").requestQueue());
        assertEquals(1, m.list().size(), "replaced, not added");
    }

    @Test
    void putRejectsANameThatDiffersFromTheUrl() {
        ResponderManager m = manager(null);
        assertThrows(IllegalArgumentException.class, () -> m.put("orders", config("payments", "Q")));
    }

    @Test
    void createRefusesATakenName() {
        ResponderManager m = manager(null);
        m.create(config("orders", "Q"));
        assertThrows(ResponderManager.Conflict.class, () -> m.create(config("orders", "Q2")));
    }

    @Test
    void unknownQueueIsRejectedAndNothingIsSaved() throws Exception {
        Path file = dir.resolve("responders.json");
        ResponderManager m = manager(file, queue -> {
            throw new MQException(MQConstants.MQCC_FAILED, MQConstants.MQRC_UNKNOWN_OBJECT_NAME, this);
        });
        ResponderManager.QueueRejected e = assertThrows(ResponderManager.QueueRejected.class,
                () -> m.create(config("orders", "ORDRES.REQ")));
        assertTrue(e.getMessage().contains("ORDRES.REQ"), e.getMessage());
        assertTrue(m.list().isEmpty());
        assertFalse(Files.exists(file));
    }

    @Test
    void unavailableQueueManagerDoesNotBlockCreation() {
        ResponderManager m = manager(null, queue -> {
            throw new MQException(MQConstants.MQCC_FAILED, MQConstants.MQRC_HOST_NOT_AVAILABLE, this);
        });
        ResponderStatus created = m.create(config("orders", "Q"));
        assertEquals("orders", created.name());
        assertEquals(1, created.warnings().size(), "but the answer says the queue was not checked");
        assertTrue(created.warnings().get(0).contains("could not be checked now"), created.warnings().toString());
        assertTrue(m.status("orders").warnings().isEmpty(), "GET carries no warnings");
    }

    @Test
    void credentialsRejectedAtConnectAreAWarningNotAQueuePermissionError() {
        // 2035 при подключении — учётные данные самого сервиса: очередь тут ни при чём, 403 был бы ложью
        MqConnectionFactory.ConnectFailed rejected = new MqConnectionFactory.ConnectFailed(
                new MQException(MQConstants.MQCC_FAILED, MQConstants.MQRC_NOT_AUTHORIZED, this),
                "Cannot connect to queue manager QM1: the queue manager rejected the credentials of this service.");
        ResponderManager m = manager(null, queue -> {
            throw rejected;
        });
        ResponderStatus created = m.create(config("orders", "Q"));
        assertTrue(created.warnings().get(0).contains("rejected the credentials of this service"),
                created.warnings().toString());
    }

    @Test
    void warningsNameASharedQueueAndAnUnreachableStub() {
        ResponderManager m = manager(null, queue -> {}, url -> url.contains("down") ? "WireMock at " + url + " did "
                + "not answer" : null);
        assertTrue(m.create(config("orders", "ORDERS.REQ")).warnings().isEmpty());

        ResponderManager.Upsert second = m.put("orders-copy", config(null, "ORDERS.REQ"));
        assertEquals(List.of("Responder 'orders' also listens on ORDERS.REQ: the two share its messages, each "
                + "gets only some of them."), second.status().warnings());

        ResponderConfig down = new ResponderConfig(null, "OTHER.REQ", "R", "http://down:8080", null, null, null,
                null, null);
        List<String> warnings = m.put("payments", down).status().warnings();
        assertEquals(1, warnings.size());
        assertTrue(warnings.get(0).startsWith("WireMock at http://down:8080"), warnings.toString());
        assertEquals(warnings, m.put("payments", down).status().warnings(), "an unchanged PUT warns too");
    }

    @Test
    void withoutItsOwnWiremockUrlAResponderCallsTheServiceWiremock() {
        List<String> probed = new ArrayList<>();
        ResponderManager m = manager(null, queue -> {}, url -> {
            probed.add(url);
            return null;
        }, "http://stand-wiremock:8080");
        assertEquals("http://stand-wiremock:8080",
                m.put("orders", withoutWiremock("ORDERS.REQ")).status().wiremockUrl());
        assertEquals("http://stand-wiremock:8080", m.status("orders").wiremockUrl(), "GET shows the address it calls");

        ResponderConfig own = new ResponderConfig(null, "LOCAL.REQ", "R", "http://my-laptop:9999/", null, null, null,
                null, null);
        assertEquals("http://my-laptop:9999", m.put("local", own).status().wiremockUrl(), "its own address wins");
        assertEquals(List.of("http://stand-wiremock:8080", "http://my-laptop:9999"), probed,
                "the reachability check looks at the address that is called");
    }

    @Test
    void withoutAnyWiremockTheErrorSaysWhereToSetIt() {
        ResponderManager m = manager(null);
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> m.put("orders", withoutWiremock("ORDERS.REQ")));
        assertEquals("Missing wiremockUrl: set it in the responder or start the service with WIREMOCK_URL "
                + "(--wiremock-url)", e.getMessage());
        assertThrows(IllegalArgumentException.class, () -> m.put("blank", new ResponderConfig(null, "Q", "R", " ",
                null, null, null, null, null)), "a blank wiremockUrl is no address either");
        assertTrue(m.list().isEmpty());
    }

    @Test
    void theFileKeepsNoWiremockUrlSoANewServiceWiremockApplies() throws Exception {
        Path file = dir.resolve("responders.json");
        ResponderManager first = managerWithDefault(file, "http://old-wiremock:8080");
        first.put("orders", withoutWiremock("ORDERS.REQ"));
        first.put("local", config(null, "LOCAL.REQ"));
        JsonNode saved = read(file);
        assertEquals("local", saved.get(0).get("name").asText());
        assertEquals("http://wiremock:8080", saved.get(0).get("wiremockUrl").asText(), "an own address is kept");
        assertEquals("orders", saved.get(1).get("name").asText());
        assertFalse(saved.get(1).has("wiremockUrl"), "the service's address is never written: " + saved);
        first.stopAll();

        // WIREMOCK_URL поменяли и перезапустили сервис
        ResponderManager second = managerWithDefault(file, "http://new-wiremock:8080");
        second.startFromStore();
        assertEquals("http://new-wiremock:8080", second.status("orders").wiremockUrl());
        assertEquals("http://wiremock:8080", second.status("local").wiremockUrl());
        second.put("payments", withoutWiremock("PAYMENTS.REQ"));
        assertFalse(read(file).get(1).has("wiremockUrl"), "still not written after the next save");
    }

    @Test
    void putOfTheGetOutputOrOfTheSameBodyWithoutWiremockUrlRestartsNothing() throws Exception {
        Path file = dir.resolve("responders.json");
        ResponderManager m = managerWithDefault(file, "http://stand-wiremock:8080");
        ResponderStatus created = m.put("orders", withoutWiremock("ORDERS.REQ")).status();

        // в выводе GET — действующий адрес; отправленный обратно, он ничего не меняет
        ResponderManager.Upsert back = m.put("orders", asBody(m.status("orders")));
        assertFalse(back.created());
        assertEquals(created.startedAt(), back.status().startedAt(), "not restarted");
        assertFalse(read(file).get(0).has("wiremockUrl"), "still follows WIREMOCK_URL");

        assertEquals(created.startedAt(), m.put("orders", withoutWiremock("ORDERS.REQ")).status().startedAt(),
                "the same body again: not restarted");

        ResponderConfig other = new ResponderConfig(null, "ORDERS.REQ", "REPLY.Q", "http://other:8080", null, null,
                null, null, null);
        assertEquals("http://other:8080", m.put("orders", other).status().wiremockUrl(), "another address: replaced");
        assertEquals("http://other:8080", read(file).get(0).get("wiremockUrl").asText());
        assertEquals("http://stand-wiremock:8080", m.put("orders", withoutWiremock("ORDERS.REQ")).status()
                .wiremockUrl(), "and back to the service's WireMock");
        assertFalse(read(file).get(0).has("wiremockUrl"));
    }

    @Test
    void anEntryWithoutWiremockUrlNeedsTheServiceWiremock() throws Exception {
        Path file = Files.writeString(dir.resolve("responders.json"), """
                [ {"name": "orders", "requestQueue": "Q"} ]
                """);
        ResponderManager m = managerWithDefault(file, "http://stand-wiremock:8080");
        m.startFromStore();
        assertEquals("http://stand-wiremock:8080", m.status("orders").wiremockUrl());
        assertTrue(backups().isEmpty(), "a valid entry: no backup");
    }

    @Test
    void withoutTheServiceWiremockSavedRespondersThatNeedItStopTheStartAndKeepTheFile() throws Exception {
        String content = """
                [ {"name": "orders", "requestQueue": "Q"},
                  {"name": "own", "requestQueue": "Q2", "wiremockUrl": "http://own:8080"} ]
                """;
        Path file = Files.writeString(dir.resolve("responders.json"), content);
        ResponderManager m = manager(file); // без WIREMOCK_URL
        boolean[] listened = {false};

        ResponderStore.MissingWiremockUrl e = assertThrows(ResponderStore.MissingWiremockUrl.class,
                () -> m.startFromStore(() -> listened[0] = true));

        assertTrue(e.getMessage().contains("(orders)") && e.getMessage().contains("WIREMOCK_URL"), e.getMessage());
        assertFalse(listened[0], "the port is not opened");
        assertTrue(m.list().isEmpty(), "no responder starts, not even the one with its own wiremockUrl");
        assertEquals(content, Files.readString(file), "the file is left as it was");
        assertTrue(backups().isEmpty(), "nothing is treated as a broken entry");
    }

    @Test
    void unreachableWiremockIsReportedWithinTwoSeconds() {
        long start = System.nanoTime();
        String problem = ResponderManager.checkWiremock("http://127.0.0.1:1");
        assertTrue(problem != null && problem.contains("connection refused"), problem);
        assertTrue(System.nanoTime() - start < 3_000_000_000L);
    }

    @Test
    void createOnlyRefusesATakenNameAndChangesNothing() {
        ResponderManager m = manager(null);
        m.createOnly("orders", config(null, "ORDERS.REQ"));
        ResponderManager.Conflict e = assertThrows(ResponderManager.Conflict.class,
                () -> m.createOnly("orders", config(null, "OTHER.REQ")));
        assertFalse(e.stopping);
        assertEquals("ORDERS.REQ", m.status("orders").requestQueue());
        assertThrows(IllegalArgumentException.class, () -> m.createOnly("x", config("y", "Q")),
                "the name in the body must match the URL");
    }

    @Test
    void descriptionAndOwnerAreKeptAndSaved() throws Exception {
        Path file = dir.resolve("responders.json");
        ResponderManager m = manager(file);
        ResponderConfig cfg = new ResponderConfig(null, "Q", "R", "http://wiremock:8080", null, null, null, null,
                null, "  Order service stub  ", "team-checkout");
        ResponderStatus s = m.put("orders", cfg).status();
        assertEquals("Order service stub", s.description());
        assertEquals("team-checkout", s.owner());
        assertEquals("team-checkout", read(file).get(0).get("owner").asText());
        assertThrows(IllegalArgumentException.class, () -> m.put("long", new ResponderConfig(null, "Q", "R",
                "http://wiremock:8080", null, null, null, null, null, "x".repeat(501), null)));
    }

    @Test
    void deleteStopsAndForgets() throws Exception {
        Path file = dir.resolve("responders.json");
        ResponderManager m = manager(file);
        m.create(config("orders", "Q"));

        ResponderManager.Deletion d = m.delete("orders");
        assertTrue(d.stopped());
        assertEquals("STOPPED", d.status().state());
        assertNull(m.status("orders"));
        assertEquals(0, read(file).size());
        assertNull(m.delete("orders"));

        m.create(config("orders", "Q")); // имя свободно сразу после 200
    }

    @Test
    void malformedFileIsBackedUpBeforeBeingRewritten() throws Exception {
        Path file = Files.writeString(dir.resolve("responders.json"), "[ not json");
        ResponderManager m = manager(file);
        m.startFromStore();
        assertTrue(m.list().isEmpty());
        assertEquals(1, backups().size());

        m.create(config("orders", "Q"));
        assertEquals(1, read(file).size());
        assertEquals("[ not json", Files.readString(backups().get(0)));
    }

    @Test
    void invalidEntriesAreSkippedAndTheOriginalKept() throws Exception {
        Path file = Files.writeString(dir.resolve("responders.json"), """
                [
                  {"name": "good", "requestQueue": "Q", "wiremockUrl": "http://wiremock:8080"},
                  {"name": "bad", "wiremockUrl": "http://wiremock:8080"},
                  {"name": "good", "requestQueue": "Q2", "wiremockUrl": "http://wiremock:8080"}
                ]
                """);
        ResponderManager m = manager(file);
        m.startFromStore();
        assertEquals(List.of("good"), m.list().stream().map(ResponderStatus::name).toList());
        assertEquals("Q", m.status("good").requestQueue(), "the first of duplicate names wins");
        assertEquals(1, backups().size());
    }

    @Test
    void missingFileMeansNoResponders() {
        ResponderManager m = manager(dir.resolve("absent.json"));
        m.startFromStore();
        assertTrue(m.list().isEmpty());
    }

    @Test
    void invalidNameIsRejected() {
        ResponderManager m = manager(null);
        assertThrows(IllegalArgumentException.class, () -> m.create(config("orders stub", "Q")));
        assertThrows(IllegalArgumentException.class, () -> m.create(config("a/b", "Q")));
    }

    @Test
    void brokenPathTemplateIsRejectedUpFront() {
        // раньше такой шаблон принимался (201), а каждое сообщение потом выбрасывалось без ответа
        ResponderManager m = manager(null);
        for (String template : List.of("/mq/{Operation}", "/mq/{op}", "/mq/a b", "/mq/100%")) {
            ResponderConfig cfg = new ResponderConfig("t", "Q", "REPLY.Q", "http://wiremock:8080", template,
                    null, null, null, null);
            assertThrows(IllegalArgumentException.class, () -> m.create(cfg), template);
        }
        m.create(new ResponderConfig("ok", "Q", "REPLY.Q", "http://wiremock:8080", "/stubs/{queue}/{operation}",
                null, null, null, null));
    }

    private List<Path> backups() throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().endsWith(".bak")).toList();
        }
    }
}
