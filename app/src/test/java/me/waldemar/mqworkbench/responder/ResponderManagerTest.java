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
        ResponderManager m = new ResponderManager(new MqConnectionFactory(MQ),
                file == null ? null : new ResponderStore(file), probe);
        managers.add(m);
        return m;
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
        assertEquals("orders", m.create(config("orders", "Q")).name());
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
                  {"name": "bad", "requestQueue": "Q"},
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
