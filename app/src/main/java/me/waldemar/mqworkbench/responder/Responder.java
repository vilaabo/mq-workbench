package me.waldemar.mqworkbench.responder;

import com.ibm.mq.MQException;
import com.ibm.mq.MQGetMessageOptions;
import com.ibm.mq.MQMessage;
import com.ibm.mq.MQPutMessageOptions;
import com.ibm.mq.MQQueue;
import com.ibm.mq.MQQueueManager;
import com.ibm.mq.constants.MQConstants;
import me.waldemar.mqworkbench.codec.HttpCodec;
import me.waldemar.mqworkbench.mq.Messages;
import me.waldemar.mqworkbench.mq.MqConnectionFactory;
import me.waldemar.mqworkbench.mq.PutOptions;
import me.waldemar.mqworkbench.mq.StoredMessage;
import me.waldemar.mqworkbench.responder.JournalEntry.DeliveryOutcome;
import me.waldemar.mqworkbench.responder.JournalEntry.JournalReply;
import me.waldemar.mqworkbench.responder.JournalEntry.JournalRequest;
import me.waldemar.mqworkbench.responder.JournalEntry.JournalStubCall;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Фоновый слушатель очереди запросов: превращает WireMock в заглушку MQ-интеграции.
 *
 * Каждое сообщение из requestQueue уходит в WireMock как POST {wiremockUrl}{pathTemplate}
 * (плейсхолдеры {operation} — значение свойства operationProperty, {queue} — имя очереди), тело — как есть,
 * метаданные — заголовками X-MQ-*. Тело ответа стаба кладётся в очередь ответов с корреляцией;
 * стаб может управлять метаданными ответа через свои HTTP-заголовки (X-MQ-Properties, X-MQ-Format,
 * X-MQ-Character-Set, X-MQ-Message-Type, X-MQ-Expiry). HTTP 204 от стаба = «промолчать».
 *
 * Сообщение забирается под syncpoint и коммитится только вместе с ответом: остановка респондера,
 * обрыв MQ или недоступный WireMock возвращают его в очередь, а не теряют. Окончательные исходы
 * (ответ, молчание, не-2xx от стаба, некуда отвечать, исчерпаны попытки) коммитят get.
 *
 * Держит собственное соединение с MQ и переподключается с экспоненциальным бэкоффом.
 */
public class Responder implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(Responder.class);

    private static final int WAIT_INTERVAL_MS = 5_000;
    private static final long MIN_BACKOFF_MS = 1_000;
    private static final long MAX_BACKOFF_MS = 30_000;
    /** Сколько раз сообщение может пройти через временный сбой, прежде чем его выбросят. */
    public static final int MAX_ATTEMPTS = 3;
    public static final int JOURNAL_CAPACITY = 200;
    private static final int PREVIEW_CHARS = 2_000;
    private static final int ERROR_SNIPPET_CHARS = 300;
    /** Столько MsgId помнится для подсчёта попыток; хватает с запасом — сообщение повторяется сразу. */
    private static final int TRACKED_MESSAGES = 1_000;

    public enum State { STARTING, RUNNING, STUB_UNAVAILABLE, RECONNECTING, STOPPING, STOPPED }

    /** Что сделать с единицей работы MQ, в которой забрано сообщение. */
    enum Disposition { COMMIT, BACKOUT }

    /** Отправка ответа. В цикле — put под syncpoint того же соединения; в тестах — подмена. */
    interface ReplySender {
        void send(MQMessage reply, String queue, String queueManager) throws MQException;
    }

    private final ResponderConfig cfg;
    private final MqConnectionFactory mqFactory;
    private final StubClient stubClient;
    private final Thread thread;
    private final String startedAt = Instant.now().toString();
    private volatile Runnable onExit = () -> {};

    private final AtomicLong received = new AtomicLong();
    private final AtomicLong replied = new AtomicLong();
    private final AtomicLong silenced = new AtomicLong();
    private final AtomicLong retried = new AtomicLong();
    private final AtomicLong errors = new AtomicLong();
    private final Deque<JournalEntry> journal = new ArrayDeque<>();
    private final AtomicLong journalSeq = new AtomicLong();

    /** MsgId -> число неудачных попыток. Трогает только поток респондера. */
    private final Map<String, Integer> failedAttempts = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Integer> eldest) {
            return size() > TRACKED_MESSAGES;
        }
    };

    private volatile boolean stopRequested;
    private volatile State state = State.STARTING;
    private volatile String lastError;
    private volatile String lastActivityAt;

    Responder(ResponderConfig cfg, MqConnectionFactory mqFactory) {
        this.cfg = cfg;
        this.mqFactory = mqFactory;
        this.stubClient = new StubClient(cfg.wiremockTimeoutSeconds(), "responder-" + cfg.name() + "-stub");
        // платформенный поток, а не виртуальный: клиент MQ ждёт внутри synchronized, а на JDK 21 это
        // закрепило бы виртуальный поток за carrier-ом. Респондеров единицы — поток на каждого не стоит ничего
        this.thread = Thread.ofPlatform().name("responder-" + cfg.name()).daemon(true).unstarted(this);
    }

    ResponderConfig config() {
        return cfg;
    }

    /** Вызывается из потока респондера после остановки — менеджер убирает его из реестра. */
    void onExit(Runnable callback) {
        this.onExit = callback;
    }

    void start() {
        thread.start();
    }

    /**
     * Останавливает цикл. Interrupt обрывает вызов WireMock и паузы; забранное, но не закоммиченное
     * сообщение откатывается и остаётся в очереди.
     */
    void stop() {
        stopRequested = true;
        if (state != State.STOPPED) state = State.STOPPING;
        thread.interrupt();
    }

    boolean stopping() {
        return stopRequested;
    }

    /** true, если поток завершился за отведённое время. */
    boolean awaitTermination(long millis) {
        try {
            thread.join(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return !thread.isAlive();
    }

    public ResponderStatus status() {
        return new ResponderStatus(cfg.name(), cfg.requestQueue(), cfg.replyQueue(), cfg.wiremockUrl(),
                cfg.pathTemplate(), cfg.operationProperty(), cfg.correlation(), cfg.wiremockTimeoutSeconds(),
                cfg.useRequestReplyToQueue(), cfg.description(), cfg.owner(), state.name(), received.get(),
                replied.get(), silenced.get(), retried.get(), errors.get(), lastError, lastActivityAt, startedAt,
                List.of());
    }

    /** Последние доставки, новые первыми. */
    List<JournalEntry> journal(int limit) {
        return journal(limit, e -> true);
    }

    /** Последние подходящие доставки, новые первыми; limit — после фильтра. */
    List<JournalEntry> journal(int limit, java.util.function.Predicate<JournalEntry> filter) {
        synchronized (journal) {
            return journal.stream().filter(filter).limit(limit).toList();
        }
    }

    /** Обнуляет счётчики и журнал — удобно в начале теста. */
    void reset() {
        received.set(0);
        replied.set(0);
        silenced.set(0);
        retried.set(0);
        errors.set(0);
        lastError = null;
        synchronized (journal) {
            journal.clear();
        }
    }

    @Override
    public void run() {
        long reconnectBackoff = MIN_BACKOFF_MS;
        long retryPause = MIN_BACKOFF_MS;
        try {
            while (!stopRequested) {
                MQQueueManager qMgr = null;
                MQQueue in = null;
                try {
                    qMgr = mqFactory.connect();
                    in = qMgr.accessQueue(cfg.requestQueue(),
                            MQConstants.MQOO_INPUT_AS_Q_DEF | MQConstants.MQOO_FAIL_IF_QUIESCING);
                    setState(State.RUNNING);
                    reconnectBackoff = MIN_BACKOFF_MS;
                    log.info("[{}] listening on {} -> {}", cfg.name(), cfg.requestQueue(), cfg.wiremockUrl());

                    MQQueueManager connection = qMgr;
                    ReplySender sender = (reply, queue, queueManager) ->
                            putReply(connection, reply, queue, queueManager);
                    while (!stopRequested) {
                        MQGetMessageOptions gmo = new MQGetMessageOptions();
                        gmo.options = MQConstants.MQGMO_WAIT
                                | MQConstants.MQGMO_SYNCPOINT
                                | MQConstants.MQGMO_PROPERTIES_FORCE_MQRFH2
                                | MQConstants.MQGMO_FAIL_IF_QUIESCING;
                        gmo.waitInterval = WAIT_INTERVAL_MS;
                        MQMessage msg = new MQMessage();
                        try {
                            in.get(msg, gmo);
                        } catch (MQException e) {
                            if (e.reasonCode == MQConstants.MQRC_NO_MSG_AVAILABLE) continue;
                            throw e;
                        }
                        if (process(msg, sender) == Disposition.COMMIT) {
                            qMgr.commit();
                            retryPause = MIN_BACKOFF_MS;
                        } else {
                            qMgr.backout();
                            // сообщение вернулось в голову очереди — без паузы оно придёт снова мгновенно
                            if (!stopRequested) sleepQuietly(retryPause);
                            retryPause = Math.min(retryPause * 2, MAX_BACKOFF_MS);
                        }
                    }
                } catch (Exception e) {
                    if (!stopRequested) {
                        lastError = describe(e) + " (queue " + cfg.requestQueue() + ")";
                        setState(State.RECONNECTING);
                        log.warn("[{}] {}; retrying in {} ms", cfg.name(), lastError, reconnectBackoff);
                        sleepQuietly(reconnectBackoff);
                        reconnectBackoff = Math.min(reconnectBackoff * 2, MAX_BACKOFF_MS);
                    }
                } finally {
                    // явный откат до disconnect: MQDISC закоммитил бы незавершённую единицу работы
                    backoutQuietly(qMgr);
                    closeQuietly(in);
                    disconnectQuietly(qMgr);
                }
            }
        } finally {
            state = State.STOPPED;
            log.info("[{}] stopped", cfg.name());
            onExit.run();
        }
    }

    /**
     * Обработка одной доставки. Возвращает, коммитить ли get; MQException наружу — только когда
     * соединение больше не годится (ответ не ушёл, сообщение откатит менеджер очередей).
     */
    Disposition process(MQMessage raw, ReplySender sender) throws MQException {
        lastActivityAt = Instant.now().toString();
        StoredMessage request;
        try {
            request = Messages.parse(raw, false);
        } catch (IOException | RuntimeException e) {
            // не пропустить ни одно исключение разбора: иначе оно уходит в цикл переподключения,
            // сообщение откатывается и приходит снова — респондер застревает на нём навсегда
            errors.incrementAndGet();
            lastError = "Unreadable message msgId=" + Messages.hex(raw.messageId) + ": " + e;
            record(DeliveryOutcome.GAVE_UP, 1, null, null, null, null, lastError);
            return Disposition.COMMIT;
        }
        String id = Messages.hex(request.messageId());
        Integer prior = failedAttempts.get(id);
        if (prior == null) received.incrementAndGet(); // повторная доставка того же сообщения — не новое
        int failures = prior == null ? 0 : prior;
        Delivery d = new Delivery(id, failures + 1,
                request.properties().getOrDefault(cfg.operationProperty(), "unknown"), summarize(request));

        if (stopRequested) {
            failedAttempts.put(id, failures);
            record(DeliveryOutcome.RETURNED_TO_QUEUE, d, null, null, "Responder is stopping");
            return Disposition.BACKOUT;
        }

        String url = stubUrl(d.operation);
        long started = System.nanoTime();
        StubClient.Response resp;
        try {
            resp = callWiremock(url, request, d.operation);
        } catch (InterruptedException e) {
            failedAttempts.put(id, failures);
            record(DeliveryOutcome.RETURNED_TO_QUEUE, d, stubCall(url, null, started, null), null,
                    "Responder is stopping");
            return Disposition.BACKOUT;
        } catch (StubClient.Unreachable e) {
            // WireMock лежит: это не вина сообщения — оно ждёт в очереди без счёта попыток
            failedAttempts.put(id, failures);
            setState(State.STUB_UNAVAILABLE);
            retried.incrementAndGet();
            lastError = "WireMock unreachable at " + url + ": " + e.getMessage();
            record(DeliveryOutcome.STUB_UNAVAILABLE, d, stubCall(url, null, started, null), null, lastError);
            log.warn("[{}] {}; message stays in the queue", cfg.name(), lastError);
            return Disposition.BACKOUT;
        } catch (IOException | RuntimeException e) {
            return transientFailure(d, stubCall(url, null, started, null), "WireMock call failed: " + e);
        }
        if (state == State.STUB_UNAVAILABLE) setState(State.RUNNING);
        JournalStubCall call = stubCall(url, resp.status(), started, preview(resp));

        if (resp.status() == 204) {
            failedAttempts.remove(id);
            silenced.incrementAndGet();
            record(DeliveryOutcome.SILENCED, d, call, null, null);
            log.info("[{}] operation={}: stub answered 204, staying silent", cfg.name(), d.operation);
            return Disposition.COMMIT;
        }
        if (resp.status() < 200 || resp.status() >= 300) {
            return dropped(DeliveryOutcome.STUB_ERROR, d, call, stubError(url, d.operation, resp, call.bodyPreview()));
        }

        String replyQueue;
        String replyQueueManager = "";
        if (cfg.useRequestReplyToQueue() && !request.replyToQueue().isEmpty()) {
            replyQueue = request.replyToQueue();
            // запрос мог прийти с другого QM — ответ уходит на пару (ReplyToQ, ReplyToQMgr),
            // маршрутизацию через transmission queue выполнит сам queue manager
            replyQueueManager = request.replyToQueueManager();
        } else {
            replyQueue = cfg.replyQueue();
        }
        if (replyQueue == null || replyQueue.isBlank()) {
            return dropped(DeliveryOutcome.NO_REPLY_QUEUE, d, call,
                    "Nowhere to reply: the request has no MQMD ReplyToQ and the responder has no replyQueue");
        }

        BuiltReply built;
        try {
            built = buildReply(request, resp);
        } catch (IOException | RuntimeException e) {
            return dropped(DeliveryOutcome.STUB_ERROR, d, call, "Unusable stub response for operation=" + d.operation
                    + ": " + e.getMessage());
        }

        MQMessage reply = built.message();
        try {
            sender.send(reply, replyQueue, replyQueueManager);
        } catch (MQException e) {
            if (MqConnectionFactory.isConnectionFailure(e.reasonCode)) {
                failedAttempts.put(id, failures);
                record(DeliveryOutcome.RETURNED_TO_QUEUE, d, call, null,
                        "MQ connection lost while replying: " + describe(e));
                throw e;
            }
            return transientFailure(d, call, "Reply to " + replyQueue + " failed: " + describe(e));
        }
        failedAttempts.remove(id);
        replied.incrementAndGet();
        record(DeliveryOutcome.REPLIED, d, call, new JournalReply(replyQueue, emptyToNull(replyQueueManager),
                Messages.hex(reply.messageId), Messages.hex(reply.correlationId),
                Messages.messageTypeName(reply.messageType),
                built.properties().isEmpty() ? null : built.properties(), built.bodyLength(),
                truncate(built.bodyText())), null);
        log.info("[{}] operation={}: replied {} -> {} (corrId={})", cfg.name(), d.operation,
                cfg.requestQueue(), replyQueue, Messages.hex(reply.correlationId));
        return Disposition.COMMIT;
    }

    /** Доставка в обработке: то, что нужно для записи в журнал. */
    private record Delivery(String messageId, int attempt, String operation, JournalRequest request) {}

    /** Временный сбой: вернуть в очередь, а после MAX_ATTEMPTS попыток — выбросить. */
    private Disposition transientFailure(Delivery d, JournalStubCall call, String error) {
        if (d.attempt >= MAX_ATTEMPTS) {
            failedAttempts.remove(d.messageId);
            return dropped(DeliveryOutcome.GAVE_UP, d, call, error + " — dropped after " + d.attempt + " attempts");
        }
        failedAttempts.put(d.messageId, d.attempt);
        retried.incrementAndGet();
        lastError = error;
        record(DeliveryOutcome.RETRYING, d, call, null, error);
        log.warn("[{}] attempt {} of {} failed, message returned to the queue: {}",
                cfg.name(), d.attempt, MAX_ATTEMPTS, error);
        return Disposition.BACKOUT;
    }

    /** Окончательный исход без ответа: сообщение забирается из очереди. */
    private Disposition dropped(DeliveryOutcome outcome, Delivery d, JournalStubCall call, String error) {
        failedAttempts.remove(d.messageId);
        errors.incrementAndGet();
        lastError = error;
        record(outcome, d, call, null, error);
        log.warn("[{}] message msgId={} dropped ({}): {}", cfg.name(), d.messageId, outcome, error);
        return Disposition.COMMIT;
    }

    private void record(DeliveryOutcome outcome, Delivery d, JournalStubCall call, JournalReply reply, String error) {
        record(outcome, d.attempt, d.operation, d.request, call, reply, error);
    }

    private void record(DeliveryOutcome outcome, int attempt, String operation, JournalRequest request,
                        JournalStubCall call, JournalReply reply, String error) {
        JournalEntry entry = new JournalEntry(journalSeq.incrementAndGet(), Instant.now().toString(), outcome,
                attempt, operation, request, call, reply, error);
        synchronized (journal) {
            journal.addFirst(entry);
            while (journal.size() > JOURNAL_CAPACITY) journal.removeLast();
        }
    }

    private String stubUrl(String operation) {
        return cfg.wiremockUrl() + cfg.pathTemplate()
                .replace("{operation}", pathSegment(operation))
                .replace("{queue}", pathSegment(cfg.requestQueue()));
    }

    private static String pathSegment(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20");
    }

    /**
     * Запрос в WireMock: сообщение в том же виде, в каком его отдаёт GET /queues/{q}/messages/{id} —
     * тело (текст в UTF-8, чтобы матчеры по телу работали для любого CCSID) и заголовки X-MQ-*, —
     * плюс X-MQ-Operation и X-MQ-Queue.
     */
    private StubClient.Response callWiremock(String url, StoredMessage request, String operation)
            throws IOException, InterruptedException {
        HttpCodec.HttpBody body = HttpCodec.httpBody(request, false);
        Map<String, String> extra = new LinkedHashMap<>();
        extra.put("X-MQ-Operation", operation);
        extra.put("X-MQ-Queue", cfg.requestQueue());
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Content-Type", body.contentType());
        headers.putAll(HttpCodec.messageHeaders(request, extra));
        return stubClient.post(url, headers, body.bytes());
    }

    /**
     * Ответное сообщение: ответ стаба читается по правилам POST /queues/{q}/messages — тело и все заголовки
     * X-MQ-* (свойства, формат, CCSID, приоритет, ...). Корреляцию задаёт режим респондера (auto уважает
     * MQMD Report-флаги запроса, как MQReply в IIB/ACE); X-MQ-Correlation-Id/X-MQ-Message-Id от стаба её
     * перекрывают — для негативных сценариев. Тип по умолчанию — REPLY.
     */
    /** Ответ и то, что о нём нужно журналу: MQMessage после сборки обратно не разбирается. */
    private record BuiltReply(MQMessage message, Map<String, String> properties, int bodyLength, String bodyText) {}

    private BuiltReply buildReply(StoredMessage request, StubClient.Response resp) throws IOException {
        // имена заголовков — как их прислал стаб: X-MQ-Usr-orderStatus задаёт свойство orderStatus
        PutOptions stub = HttpCodec.parsePutOptions(HttpCodec.caseInsensitive(resp.headers()));
        byte[] body = HttpCodec.requestBody(resp.body(), resp.header("Content-Type"), stub);

        String mode = cfg.correlation().toLowerCase(Locale.ROOT);
        boolean auto = ResponderConfig.CORRELATION_AUTO.equalsIgnoreCase(mode);
        byte[] correlId = switch (mode) {
            case "corrid" -> request.correlationId();
            case "msgid" -> request.messageId();
            default -> (request.report() & MQConstants.MQRO_PASS_CORREL_ID) != 0
                    ? request.correlationId()
                    : request.messageId();
        };
        byte[] messageId = auto && (request.report() & MQConstants.MQRO_PASS_MSG_ID) != 0
                ? request.messageId()
                : null;

        PutOptions opts = new PutOptions(
                stub.messageType() != null ? stub.messageType() : MQConstants.MQMT_REPLY,
                stub.bodyFormat(), stub.characterSet(), stub.encoding(),
                stub.messageId() != null ? stub.messageId() : messageId,
                stub.correlationId() != null ? stub.correlationId() : correlId,
                stub.replyToQueue(), stub.replyToQueueManager(), stub.priority(), stub.persistence(),
                stub.expiry(), stub.usrProperties());
        MQMessage message = Messages.build(body, opts);
        // при RFH2 в MQMD — кодировка заголовка, а не тела: берём ту, с которой тело собрано
        boolean binary = "NONE".equalsIgnoreCase(opts.bodyFormat() == null ? "" : opts.bodyFormat().trim());
        String text = binary ? null : Messages.tryDecodeText(body,
                opts.characterSet() != null ? opts.characterSet() : 1208, message.encoding);
        Map<String, String> properties = opts.usrProperties() == null ? Map.of()
                : new LinkedHashMap<>(opts.usrProperties());
        return new BuiltReply(message, properties, body.length, text);
    }

    private static void putReply(MQQueueManager qMgr, MQMessage reply, String queue, String queueManager)
            throws MQException {
        int openOptions = MQConstants.MQOO_OUTPUT | MQConstants.MQOO_FAIL_IF_QUIESCING;
        MQQueue out = queueManager == null || queueManager.isEmpty()
                ? qMgr.accessQueue(queue, openOptions)
                : qMgr.accessQueue(queue, openOptions, queueManager, null, null);
        try {
            MQPutMessageOptions pmo = new MQPutMessageOptions();
            // в той же единице работы, что и get запроса: коммит забирает запрос и отдаёт ответ разом
            pmo.options = MQConstants.MQPMO_SYNCPOINT | MQConstants.MQPMO_FAIL_IF_QUIESCING;
            out.put(reply, pmo);
        } finally {
            closeQuietly(out);
        }
    }

    private static JournalRequest summarize(StoredMessage m) {
        String text = Messages.tryDecodeText(m.body(), m.bodyCharacterSet(), m.bodyEncoding());
        return new JournalRequest(
                Messages.hex(m.messageId()),
                Messages.hex(m.correlationId()),
                Messages.messageTypeName(m.messageType()),
                emptyToNull(m.replyToQueue()),
                emptyToNull(m.replyToQueueManager()),
                m.properties().isEmpty() ? null : new LinkedHashMap<>(m.properties()),
                m.bodyLength(),
                truncate(text));
    }

    private static JournalStubCall stubCall(String url, Integer status, long startedNanos, String preview) {
        return new JournalStubCall(url, status, (System.nanoTime() - startedNanos) / 1_000_000, preview);
    }

    private static String preview(StubClient.Response resp) {
        byte[] body = resp.body();
        return body == null || body.length == 0 ? null : truncate(new String(body, responseCharset(resp)));
    }

    /**
     * Текст ошибки для не-2xx: статус и начало тела. Кроме 404 «ни один стаб не подошёл» — его WireMock
     * отвечает таблицей на десятки строк, а в лог и lastError идёт одна строка с ближайшим стабом; сам отчёт
     * остаётся в stub.bodyPreview журнала. Стаб, который отвечает 404 сам, WireMock помечает заголовком
     * Matched-Stub-Id — такой ответ не промах.
     */
    private String stubError(String url, String operation, StubClient.Response resp, String preview) {
        if (resp.status() != 404 || resp.header("Matched-Stub-Id") != null) {
            return "WireMock returned HTTP " + resp.status() + " for operation=" + operation + snippet(preview);
        }
        String report = resp.body() == null ? "" : new String(resp.body(), responseCharset(resp));
        String unmatched = "no WireMock stub matched POST " + requestPath(url);
        String journal = "GET /responders/" + cfg.name() + "/journal?outcome=STUB_ERROR";
        if (NearMissReport.noStubs(report)) {
            return unmatched + ": WireMock has no stubs (mappings not loaded, or wrong wiremockUrl?)";
        }
        String closest = NearMissReport.closestStub(report);
        return closest == null
                ? unmatched + "; see the journal: " + journal
                : unmatched + "; closest stub: " + closest + ". Full report: " + journal;
    }

    /** Путь запроса, как его видит WireMock: без схемы и хоста. */
    private static String requestPath(String url) {
        try {
            URI uri = URI.create(url);
            return uri.getRawQuery() == null ? uri.getRawPath() : uri.getRawPath() + "?" + uri.getRawQuery();
        } catch (IllegalArgumentException e) {
            return url;
        }
    }

    private static String snippet(String preview) {
        if (preview == null || preview.isBlank()) return "";
        String s = preview.strip().replaceAll("\\s+", " ");
        return ": " + (s.length() > ERROR_SNIPPET_CHARS ? s.substring(0, ERROR_SNIPPET_CHARS) + "…" : s);
    }

    private static String truncate(String s) {
        return s == null || s.length() <= PREVIEW_CHARS ? s : s.substring(0, PREVIEW_CHARS);
    }

    private static String emptyToNull(String s) {
        return s == null || s.isEmpty() ? null : s;
    }

    private static String describe(Exception e) {
        if (e instanceof MqConnectionFactory.ConnectFailed cf) return cf.explanation();
        if (e instanceof MQException mq) {
            String name = MQConstants.lookup(mq.reasonCode, "MQRC_.*");
            return (name != null ? name : "MQ error") + " (RC=" + mq.reasonCode + ")";
        }
        return e.toString();
    }

    /** После stop() состояние меняет только сам выход из цикла. */
    private void setState(State s) {
        if (!stopRequested) state = s;
    }

    private static Charset responseCharset(StubClient.Response resp) {
        return HttpCodec.contentTypeCharset(resp.header("Content-Type"), false);
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void backoutQuietly(MQQueueManager qMgr) {
        if (qMgr == null) return;
        try {
            qMgr.backout();
        } catch (MQException ignored) {
            // соединение уже потеряно — незакоммиченное откатит сам менеджер очередей
        }
    }

    private static void closeQuietly(MQQueue q) {
        if (q == null) return;
        try {
            q.close();
        } catch (MQException ignored) {
            // соединение закрывается целиком
        }
    }

    private static void disconnectQuietly(MQQueueManager qMgr) {
        if (qMgr == null) return;
        try {
            qMgr.disconnect();
        } catch (MQException ignored) {
            // уже не критично
        }
    }
}
