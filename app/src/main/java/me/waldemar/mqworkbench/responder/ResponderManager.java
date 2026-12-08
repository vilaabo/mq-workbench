package me.waldemar.mqworkbench.responder;

import com.ibm.mq.MQException;
import com.ibm.mq.MQQueue;
import com.ibm.mq.constants.MQConstants;
import me.waldemar.mqworkbench.mq.MqConnectionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Реестр респондеров: создание, замена, остановка, статистика. Изменения сериализуются одним замком
 * (чтение — без него); при заданном файле респондеров каждое изменение сразу пишется в файл.
 */
public class ResponderManager {

    private static final Logger log = LoggerFactory.getLogger(ResponderManager.class);

    private static final long STOP_TIMEOUT_MS = 10_000;

    /**
     * Ошибки открытия очереди, которые не пройдут сами: опечатка в имени, нет прав, не та очередь.
     * Всё остальное (MQ недоступен, очередь занята эксклюзивно) — не повод отказывать: респондер
     * стартует и будет переподключаться, а причина видна в lastError.
     */
    private static final Set<Integer> PERMANENT_QUEUE_ERRORS = Set.of(
            MQConstants.MQRC_UNKNOWN_OBJECT_NAME, MQConstants.MQRC_NOT_AUTHORIZED,
            MQConstants.MQRC_OBJECT_TYPE_ERROR, MQConstants.MQRC_OPTION_NOT_VALID_FOR_TYPE,
            MQConstants.MQRC_UNKNOWN_ALIAS_BASE_Q, MQConstants.MQRC_OBJECT_NAME_ERROR);

    public static class Conflict extends RuntimeException {
        /** Прежний респондер с этим именем ещё останавливается: повтор через несколько секунд пройдёт. */
        public final boolean stopping;

        Conflict(String message, boolean stopping) {
            super(message);
            this.stopping = stopping;
        }
    }

    /** requestQueue не годится для чтения — 404/403/400 по коду MQ вместо респондера, вечно висящего в RECONNECTING. */
    public static class QueueRejected extends RuntimeException {
        public final String queue;
        public final MQException mqException;

        QueueRejected(String queue, MQException mqException) {
            super("requestQueue '" + queue + "' cannot be read: "
                    + MQConstants.lookup(mqException.reasonCode, "MQRC_.*"), mqException);
            this.queue = queue;
            this.mqException = mqException;
        }
    }

    /** Проверка, что очередь можно открыть на чтение; в тестах подменяется. */
    interface QueueProbe {
        void check(String queue) throws Exception;
    }

    public record Upsert(ResponderStatus status, boolean created) {}

    public record Deletion(ResponderStatus status, boolean stopped) {}

    private final MqConnectionFactory mqFactory;
    private final ResponderStore store;
    private final QueueProbe probe;
    private final Map<String, Responder> running = new ConcurrentHashMap<>();
    /** Что должно работать (и что пишется в файл); под lock. */
    private final Map<String, ResponderConfig> desired = new LinkedHashMap<>();
    private final ReentrantLock lock = new ReentrantLock();

    /** store == null — респондеры живут только в памяти процесса. */
    public ResponderManager(MqConnectionFactory mqFactory, ResponderStore store) {
        this(mqFactory, store, queue -> mqFactory.withQueueManager(qMgr -> {
            MQQueue q = qMgr.accessQueue(queue,
                    MQConstants.MQOO_INPUT_AS_Q_DEF | MQConstants.MQOO_FAIL_IF_QUIESCING);
            q.close();
            return null;
        }));
    }

    ResponderManager(MqConnectionFactory mqFactory, ResponderStore store, QueueProbe probe) {
        this.mqFactory = mqFactory;
        this.store = store;
        this.probe = probe;
    }

    boolean persistent() {
        return store != null;
    }

    /**
     * Старт сохранённых респондеров. Очереди здесь не проверяются: менеджер очередей может быть ещё
     * недоступен, а запись из файла не должна пропасть из-за этого.
     */
    public void startFromStore() {
        if (store == null) return;
        lock.lock();
        try {
            for (ResponderConfig cfg : store.load()) {
                if (desired.containsKey(cfg.name())) {
                    log.error("Duplicate responder name '{}' in {} — the later entry is skipped",
                            cfg.name(), store.file());
                    continue;
                }
                start(cfg);
                desired.put(cfg.name(), cfg);
                log.info("Responder '{}' restored from {}: {} -> {}", cfg.name(), store.file(),
                        cfg.requestQueue(), cfg.wiremockUrl());
            }
        } finally {
            lock.unlock();
        }
    }

    /** POST: только создание; занятое имя — 409. */
    public ResponderStatus create(ResponderConfig raw) {
        ResponderConfig cfg = prepare(raw);
        lock.lock();
        try {
            Responder existing = running.get(cfg.name());
            if (existing != null && existing.stopping()) {
                throw new Conflict("The previous responder '" + cfg.name() + "' is still stopping; "
                        + "repeat the request in a few seconds", true);
            }
            if (existing != null) {
                throw new Conflict("A responder named '" + cfg.name() + "' already exists; "
                        + "use PUT /responders/" + cfg.name() + " to replace it", false);
            }
            probe(cfg.requestQueue());
            Responder r = start(cfg);
            desired.put(cfg.name(), cfg);
            persist();
            return r.status();
        } finally {
            lock.unlock();
        }
    }

    /**
     * PUT: создать или заменить. Та же конфигурация — ничего не перезапускается (статистика и журнал
     * сохраняются), поэтому PUT можно звать в подготовке каждого теста.
     */
    public Upsert put(String name, ResponderConfig raw) {
        if (raw.name() != null && !raw.name().isBlank() && !raw.name().equals(name)) {
            throw new IllegalArgumentException("Responder name in the body ('" + raw.name()
                    + "') differs from the one in the URL ('" + name + "')");
        }
        ResponderConfig cfg = prepare(raw.withName(name));
        lock.lock();
        try {
            Responder existing = running.get(name);
            if (existing != null && existing.stopping()) {
                throw new Conflict("The previous responder '" + name + "' is still stopping; "
                        + "repeat the request in a few seconds", true);
            }
            if (existing != null && existing.config().equals(cfg)) {
                return new Upsert(existing.status(), false);
            }
            probe(cfg.requestQueue());
            if (existing != null) {
                existing.stop();
                if (!existing.awaitTermination(STOP_TIMEOUT_MS)) {
                    throw new Conflict("The previous responder '" + name + "' did not stop within "
                            + STOP_TIMEOUT_MS / 1000 + " s; repeat the request in a few seconds", true);
                }
            }
            Responder r = start(cfg);
            desired.put(name, cfg);
            persist();
            return new Upsert(r.status(), existing == null);
        } finally {
            lock.unlock();
        }
    }

    public List<ResponderStatus> list() {
        return running.values().stream()
                .map(Responder::status)
                .sorted(Comparator.comparing(ResponderStatus::name))
                .toList();
    }

    /** null, если респондера с таким именем нет. */
    public ResponderStatus status(String name) {
        Responder r = running.get(name);
        return r == null ? null : r.status();
    }

    /** null, если респондера с таким именем нет. */
    public List<JournalEntry> journal(String name, int limit) {
        Responder r = running.get(name);
        return r == null ? null : r.journal(limit);
    }

    /** Обнуляет статистику и журнал; null, если респондера нет. */
    public ResponderStatus reset(String name) {
        Responder r = running.get(name);
        if (r == null) return null;
        r.reset();
        return r.status();
    }

    /**
     * Останавливает респондера и ждёт выхода потока (до 10 с). stopped=true — очередь свободна, и
     * «DELETE, затем POST» не оставит двух слушателей. stopped=false — респондер виден в списке как
     * STOPPING, пока не завершится, и занимает имя. null — такого респондера нет.
     */
    public Deletion delete(String name) {
        lock.lock();
        try {
            Responder r = running.get(name);
            if (r == null) return null;
            if (desired.remove(name) != null) persist();
            r.stop();
            boolean stopped = r.awaitTermination(STOP_TIMEOUT_MS);
            return new Deletion(r.status(), stopped);
        } finally {
            lock.unlock();
        }
    }

    /** Shutdown hook: остановить всех, не трогая файл — после рестарта они поднимутся снова. */
    public void stopAll() {
        List<Responder> all = List.copyOf(running.values());
        all.forEach(Responder::stop);
        all.forEach(r -> r.awaitTermination(6_000));
    }

    private static ResponderConfig prepare(ResponderConfig raw) {
        ResponderConfig cfg = raw.normalized();
        cfg.validate();
        return cfg;
    }

    private Responder start(ResponderConfig cfg) {
        Responder r = new Responder(cfg, mqFactory);
        // поток сам убирает себя из реестра — и после DELETE, и если остановка затянулась
        r.onExit(() -> running.remove(cfg.name(), r));
        running.put(cfg.name(), r);
        r.start();
        return r;
    }

    private void probe(String queue) {
        try {
            probe.check(queue);
        } catch (MQException e) {
            // 2035 при подключении — учётные данные сервиса, а не права на очередь: очередь не проверить
            if (!(e instanceof MqConnectionFactory.ConnectFailed) && PERMANENT_QUEUE_ERRORS.contains(e.reasonCode)) {
                throw new QueueRejected(queue, e);
            }
            log.warn("Cannot check requestQueue {} now ({}); the responder starts anyway and keeps retrying",
                    queue, MQConstants.lookup(e.reasonCode, "MQRC_.*"));
        } catch (Exception e) {
            log.warn("Cannot check requestQueue {} now ({}); the responder starts anyway and keeps retrying",
                    queue, e.toString());
        }
    }

    private void persist() {
        if (store != null) store.save(desired.values());
    }
}
