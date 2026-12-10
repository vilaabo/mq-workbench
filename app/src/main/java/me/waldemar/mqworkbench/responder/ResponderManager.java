package me.waldemar.mqworkbench.responder;

import com.ibm.mq.MQException;
import com.ibm.mq.MQQueue;
import com.ibm.mq.constants.MQConstants;
import me.waldemar.mqworkbench.mq.MqConnectionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;

/**
 * Реестр респондеров: создание, замена, остановка, статистика. Изменения сериализуются одним замком
 * (чтение — без него); при заданном файле респондеров каждое изменение сразу пишется в файл.
 *
 * <p>Респондер без своего wiremockUrl следует за WireMock сервиса (WIREMOCK_URL). Конфигурация живёт в двух
 * видах: заданная (в {@code desired} и в файле — без wiremockUrl, если его не задали) и действующая (у
 * работающего {@link Responder}, в GET и в вызовах стаба — с адресом, который реально вызывается).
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

    /** Отвечает ли WireMock: null — да, иначе что не так. В тестах подменяется. */
    interface StubProbe {
        String problem(String wiremockUrl);
    }

    /** Сколько ждать ответа WireMock при создании респондера. */
    static final Duration STUB_CHECK_TIMEOUT = Duration.ofSeconds(2);
    private static final HttpClient STUB_CHECK = HttpClient.newBuilder().connectTimeout(STUB_CHECK_TIMEOUT).build();

    public record Upsert(ResponderStatus status, boolean created) {}

    public record Deletion(ResponderStatus status, boolean stopped) {}

    private final MqConnectionFactory mqFactory;
    private final ResponderStore store;
    private final QueueProbe probe;
    private final StubProbe stubProbe;
    /** WireMock сервиса для респондеров без своего wiremockUrl; null — его нет, и wiremockUrl обязателен. */
    private final String defaultWiremockUrl;
    /** Работающие респондеры; у каждого — действующая конфигурация. */
    private final Map<String, Responder> running = new ConcurrentHashMap<>();
    /** Что должно работать (и что пишется в файл) — в заданном виде; под lock. */
    private final Map<String, ResponderConfig> desired = new LinkedHashMap<>();
    private final ReentrantLock lock = new ReentrantLock();

    /** store == null — респондеры живут только в памяти процесса. Без WireMock сервиса. */
    public ResponderManager(MqConnectionFactory mqFactory, ResponderStore store) {
        this(mqFactory, store, (String) null);
    }

    /** defaultWiremockUrl — WIREMOCK_URL: его вызывают респондеры без своего wiremockUrl; null — его нет. */
    public ResponderManager(MqConnectionFactory mqFactory, ResponderStore store, String defaultWiremockUrl) {
        this(mqFactory, store, queue -> mqFactory.withQueueManager(qMgr -> {
            MQQueue q = qMgr.accessQueue(queue,
                    MQConstants.MQOO_INPUT_AS_Q_DEF | MQConstants.MQOO_FAIL_IF_QUIESCING);
            q.close();
            return null;
        }), ResponderManager::checkWiremock, defaultWiremockUrl);
    }

    /** Для тестов: WireMock не проверяется. */
    ResponderManager(MqConnectionFactory mqFactory, ResponderStore store, QueueProbe probe) {
        this(mqFactory, store, probe, url -> null);
    }

    ResponderManager(MqConnectionFactory mqFactory, ResponderStore store, QueueProbe probe, StubProbe stubProbe) {
        this(mqFactory, store, probe, stubProbe, null);
    }

    ResponderManager(MqConnectionFactory mqFactory, ResponderStore store, QueueProbe probe, StubProbe stubProbe,
                     String defaultWiremockUrl) {
        this.mqFactory = mqFactory;
        this.store = store;
        this.probe = probe;
        this.stubProbe = stubProbe;
        this.defaultWiremockUrl = defaultWiremockUrl;
    }

    boolean persistent() {
        return store != null;
    }

    /** Старт сохранённых респондеров без HTTP — для тестов. */
    void startFromStore() {
        startFromStore(() -> {});
    }

    /**
     * Старт сохранённых респондеров вокруг открытия HTTP-порта {@code listen}, всё под замком:
     * файл читается до порта — PUT, успевший раньше загрузки, записал бы в файл только себя и стёр бы
     * остальные; потоки стартуют после — второй экземпляр с занятым портом не должен забрать ни одного
     * сообщения у первого. Исключение из listen выходит наружу: потоки не запущены, файл не тронут.
     * Изменения через API, пришедшие сразу после открытия порта, ждут замка, пока потоки не запущены.
     *
     * Очереди здесь не проверяются: менеджер очередей может быть ещё недоступен, а запись из файла
     * не должна пропасть из-за этого.
     */
    public void startFromStore(Runnable listen) {
        lock.lock();
        try {
            List<ResponderConfig> saved = new ArrayList<>();
            if (store != null) {
                for (ResponderConfig cfg : store.load(defaultWiremockUrl)) {
                    if (desired.containsKey(cfg.name())) {
                        log.error("Duplicate responder name '{}' in {} — the later entry is skipped",
                                cfg.name(), store.file());
                        continue;
                    }
                    desired.put(cfg.name(), cfg);
                    saved.add(cfg);
                }
            }
            listen.run();
            for (ResponderConfig cfg : saved) {
                // в файле — как задано: без wiremockUrl респондер зовёт WireMock сервиса, каким он стал сейчас
                Responder r = start(effective(cfg));
                log.info("Responder '{}' restored from {}: {} -> {}{}", cfg.name(), store.file(),
                        cfg.requestQueue(), r.config().wiremockUrl(), cfg.wiremockUrl() == null ? " (WIREMOCK_URL)" : "");
            }
        } finally {
            lock.unlock();
        }
    }

    /** POST и PUT с If-None-Match: *: только создание; занятое имя — {@link Conflict}. */
    public ResponderStatus create(ResponderConfig raw) {
        ResponderConfig cfg = prepare(raw);
        ResponderConfig effective = effective(cfg);
        List<String> warnings = new ArrayList<>();
        // до замка: WireMock может думать до двух секунд, другие изменения ждать этого не должны
        String stub = stubProbe.problem(effective.wiremockUrl());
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
            addIfPresent(warnings, probe(cfg.requestQueue()));
            addIfPresent(warnings, sharedQueue(cfg));
            addIfPresent(warnings, stub);
            Responder r = start(effective);
            desired.put(cfg.name(), cfg);
            persist();
            return r.status().withWarnings(warnings);
        } finally {
            lock.unlock();
        }
    }

    /** PUT с If-None-Match: * — создать, только если такого ещё нет. */
    public ResponderStatus createOnly(String name, ResponderConfig raw) {
        requireSameName(name, raw);
        return create(raw.withName(name));
    }

    /**
     * PUT: создать или заменить. Та же конфигурация — ничего не перезапускается (статистика и журнал
     * сохраняются), поэтому PUT можно звать в подготовке каждого теста.
     *
     * <p>«Та же» — по действующим значениям: обе конфигурации с WireMock сервиса, если своего адреса нет.
     * Поэтому вывод GET (в нём wiremockUrl — действующий адрес) и повтор тела без wiremockUrl ничего не
     * перезапускают. При совпадении остаётся то, что уже хранится: PUT с явным wiremockUrl, равным
     * WIREMOCK_URL, у респондера, который хранится без адреса, считается неизменным, и респондер по-прежнему
     * следует за WIREMOCK_URL — иначе отправленный обратно вывод GET молча привязал бы его к нынешнему адресу,
     * и следующая смена WIREMOCK_URL его бы не коснулась.
     */
    public Upsert put(String name, ResponderConfig raw) {
        requireSameName(name, raw);
        ResponderConfig cfg = prepare(raw.withName(name));
        ResponderConfig effective = effective(cfg);
        List<String> warnings = new ArrayList<>();
        String stub = stubProbe.problem(effective.wiremockUrl());
        lock.lock();
        try {
            Responder existing = running.get(name);
            if (existing != null && existing.stopping()) {
                throw new Conflict("The previous responder '" + name + "' is still stopping; "
                        + "repeat the request in a few seconds", true);
            }
            if (existing != null && existing.config().equals(effective)) {
                // уже работает: очередь не перепроверяем (её состояние видно в state), остальное — да;
                // desired и файл не трогаем — см. выше
                addIfPresent(warnings, sharedQueue(cfg));
                addIfPresent(warnings, stub);
                return new Upsert(existing.status().withWarnings(warnings), false);
            }
            addIfPresent(warnings, probe(cfg.requestQueue()));
            addIfPresent(warnings, sharedQueue(cfg));
            addIfPresent(warnings, stub);
            if (existing != null) {
                existing.stop();
                if (!existing.awaitTermination(STOP_TIMEOUT_MS)) {
                    throw new Conflict("The previous responder '" + name + "' did not stop within "
                            + STOP_TIMEOUT_MS / 1000 + " s; repeat the request in a few seconds", true);
                }
            }
            Responder r = start(effective);
            desired.put(name, cfg);
            persist();
            return new Upsert(r.status().withWarnings(warnings), existing == null);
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
        return journal(name, limit, e -> true);
    }

    /** Подходящие записи, новые первыми; null, если респондера с таким именем нет. */
    public List<JournalEntry> journal(String name, int limit, Predicate<JournalEntry> filter) {
        Responder r = running.get(name);
        return r == null ? null : r.journal(limit, filter);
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

    /** Заданная конфигурация (WireMock сервиса не подставлен), проверенная в действующем виде. */
    private ResponderConfig prepare(ResponderConfig raw) {
        ResponderConfig cfg = raw.normalized();
        effective(cfg).validate();
        return cfg;
    }

    private ResponderConfig effective(ResponderConfig cfg) {
        return cfg.withDefaultWiremockUrl(defaultWiremockUrl);
    }

    /** cfg — действующая конфигурация: с адресом WireMock, который будет вызываться. */
    private Responder start(ResponderConfig cfg) {
        Responder r = new Responder(cfg, mqFactory);
        // поток сам убирает себя из реестра — и после DELETE, и если остановка затянулась
        r.onExit(() -> running.remove(cfg.name(), r));
        running.put(cfg.name(), r);
        r.start();
        return r;
    }

    /** null — очередь открывается; предупреждение — проверить сейчас нельзя; QueueRejected — не годится. */
    private String probe(String queue) {
        String why;
        try {
            probe.check(queue);
            return null;
        } catch (MqConnectionFactory.ConnectFailed e) {
            // 2035 при подключении — учётные данные сервиса, а не права на очередь: очередь не проверить
            why = e.explanation();
        } catch (MQException e) {
            if (PERMANENT_QUEUE_ERRORS.contains(e.reasonCode)) throw new QueueRejected(queue, e);
            why = MQConstants.lookup(e.reasonCode, "MQRC_.*");
        } catch (Exception e) {
            why = e.toString();
        }
        log.warn("Cannot check requestQueue {} now ({}); the responder starts anyway and keeps retrying", queue, why);
        return "requestQueue " + queue + " could not be checked now: " + why + " The responder is saved and "
                + "keeps trying; see its state and lastError.";
    }

    /** Под lock. Два слушателя одной очереди делят сообщения — почти всегда это ошибка в имени очереди. */
    private String sharedQueue(ResponderConfig cfg) {
        for (ResponderConfig other : desired.values()) {
            if (!other.name().equals(cfg.name()) && other.requestQueue().equals(cfg.requestQueue())) {
                return "Responder '" + other.name() + "' also listens on " + cfg.requestQueue()
                        + ": the two share its messages, each gets only some of them.";
            }
        }
        return null;
    }

    /** Предупреждение для ответа PUT/POST, если WireMock не ответил; null — ответил. */
    static String checkWiremock(String wiremockUrl) {
        String why = wiremockProblem(wiremockUrl);
        if (why == null) return null;
        return "WireMock at " + wiremockUrl + " did not answer (" + why + "). The responder is saved; requests "
                + "wait in the queue (state STUB_UNAVAILABLE) until WireMock answers.";
    }

    /**
     * GET {wiremockUrl}/__admin/health не дольше двух секунд: null — ответил, иначе почему нет. Любой
     * HTTP-ответ, хоть 404 у старого WireMock или 401 у admin API под паролем, значит, что адрес верный.
     * Той же проверкой сервис при старте смотрит WIREMOCK_URL.
     */
    public static String wiremockProblem(String wiremockUrl) {
        HttpRequest request = HttpRequest.newBuilder(URI.create(wiremockUrl + "/__admin/health"))
                .timeout(STUB_CHECK_TIMEOUT).GET().build();
        try {
            STUB_CHECK.sendAsync(request, HttpResponse.BodyHandlers.discarding())
                    .get(STUB_CHECK_TIMEOUT.toMillis() + 500, TimeUnit.MILLISECONDS);
            return null;
        } catch (TimeoutException e) {
            return "no answer within " + STUB_CHECK_TIMEOUT.toSeconds() + " s";
        } catch (ExecutionException e) {
            return describeNetworkError(e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /** HttpClient заворачивает причину в ConnectException: сначала ищем конкретную, потом общую. */
    private static String describeNetworkError(Throwable e) {
        boolean connect = false;
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof java.net.http.HttpTimeoutException) {
                return "no answer within " + STUB_CHECK_TIMEOUT.toSeconds() + " s";
            }
            if (t instanceof java.nio.channels.UnresolvedAddressException
                    || t instanceof java.net.UnknownHostException) {
                return "the host name does not resolve";
            }
            connect |= t instanceof java.net.ConnectException;
        }
        if (connect) return "connection refused";
        return e == null ? "unknown error" : e.toString();
    }

    private static void addIfPresent(List<String> list, String warning) {
        if (warning != null) list.add(warning);
    }

    private static void requireSameName(String name, ResponderConfig raw) {
        if (raw.name() != null && !raw.name().isBlank() && !raw.name().equals(name)) {
            throw new IllegalArgumentException("Responder name in the body ('" + raw.name()
                    + "') differs from the one in the URL ('" + name + "')");
        }
    }

    private void persist() {
        if (store != null) store.save(desired.values());
    }
}
