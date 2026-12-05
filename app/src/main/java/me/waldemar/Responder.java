package me.waldemar;

import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.ibm.mq.MQException;
import com.ibm.mq.MQGetMessageOptions;
import com.ibm.mq.MQMessage;
import com.ibm.mq.MQPutMessageOptions;
import com.ibm.mq.MQQueue;
import com.ibm.mq.MQQueueManager;
import com.ibm.mq.constants.MQConstants;
import me.waldemar.JournalEntry.JournalReply;
import me.waldemar.JournalEntry.JournalRequest;
import me.waldemar.JournalEntry.JournalStubCall;
import me.waldemar.JournalEntry.Outcome;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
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

    private static final ObjectMapper HEADER_JSON =
            JsonMapper.builder().enable(JsonWriteFeature.ESCAPE_NON_ASCII).build();

    private static final int WAIT_INTERVAL_MS = 5_000;
    private static final long MIN_BACKOFF_MS = 1_000;
    private static final long MAX_BACKOFF_MS = 30_000;
    /** Сколько раз сообщение может пройти через временный сбой, прежде чем его выбросят. */
    static final int MAX_ATTEMPTS = 3;
    static final int JOURNAL_CAPACITY = 200;
    private static final int PREVIEW_CHARS = 2_000;
    private static final int ERROR_SNIPPET_CHARS = 300;
    /** Столько MsgId помнится для подсчёта попыток; хватает с запасом — сообщение повторяется сразу. */
    private static final int TRACKED_MESSAGES = 1_000;

    /** Коды, после которых соединение с MQ уже не годится: незакоммиченный get откатит сам менеджер. */
    private static final Set<Integer> CONNECTION_FAILURES = Set.of(
            MQConstants.MQRC_CONNECTION_BROKEN, MQConstants.MQRC_HCONN_ERROR,
            MQConstants.MQRC_Q_MGR_NOT_AVAILABLE, MQConstants.MQRC_Q_MGR_QUIESCING,
            MQConstants.MQRC_Q_MGR_STOPPING, MQConstants.MQRC_CONNECTION_QUIESCING);

    public enum State { STARTING, RUNNING, STUB_UNAVAILABLE, RECONNECTING, STOPPING, STOPPED }

    /** Что сделать с единицей работы MQ, в которой забрано сообщение. */
    enum Disposition { COMMIT, BACKOUT }

    /** Отправка ответа. В цикле — put под syncpoint того же соединения; в тестах — подмена. */
    interface ReplySender {
        void send(MQMessage reply, String queue, String queueManager) throws MQException;
    }

    private final ResponderConfig cfg;
    private final MqConnectionFactory mqFactory;
    private final HttpClient http;
    private final Thread thread;
    private final String startedAt = Instant.now().toString();
    private volatile Runnable onExit = () -> {};

    private final AtomicLong received = new AtomicLong();
    private final AtomicLong replied = new AtomicLong();
    private final AtomicLong silenced = new AtomicLong();
    private final AtomicLong retried = new AtomicLong();
    private final AtomicLong errors = new AtomicLong();
    private final Deque<JournalEntry> journal = new ArrayDeque<>();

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
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(cfg.wiremockTimeoutSeconds()))
                .build();
        this.thread = Thread.ofVirtual().name("responder-" + cfg.name()).unstarted(this);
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
                cfg.useRequestReplyToQueue(), state.name(), received.get(), replied.get(), silenced.get(),
                retried.get(), errors.get(), lastError, lastActivityAt, startedAt);
    }

    /** Последние доставки, новые первыми. */
    List<JournalEntry> journal(int limit) {
        synchronized (journal) {
            return journal.stream().limit(limit).toList();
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
            http.close();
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
        } catch (IOException e) {
            errors.incrementAndGet();
            lastError = "Unreadable message msgId=" + Messages.hex(raw.messageId) + ": " + e;
            record(Outcome.GAVE_UP, 1, null, null, null, null, lastError);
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
            record(Outcome.RETURNED_TO_QUEUE, d, null, null, "Responder is stopping");
            return Disposition.BACKOUT;
        }

        String url = stubUrl(d.operation);
        long started = System.nanoTime();
        HttpResponse<byte[]> resp;
        try {
            resp = callWiremock(url, request, d.operation);
        } catch (InterruptedException e) {
            failedAttempts.put(id, failures);
            record(Outcome.RETURNED_TO_QUEUE, d, stubCall(url, null, started, null), null,
                    "Responder is stopping");
            return Disposition.BACKOUT;
        } catch (ConnectException | HttpConnectTimeoutException e) {
            // WireMock лежит: это не вина сообщения — оно ждёт в очереди без счёта попыток
            failedAttempts.put(id, failures);
            setState(State.STUB_UNAVAILABLE);
            retried.incrementAndGet();
            lastError = "WireMock unreachable at " + url + ": " + e;
            record(Outcome.STUB_UNAVAILABLE, d, stubCall(url, null, started, null), null, lastError);
            log.warn("[{}] {}; message stays in the queue", cfg.name(), lastError);
            return Disposition.BACKOUT;
        } catch (IOException | RuntimeException e) {
            return transientFailure(d, stubCall(url, null, started, null), "WireMock call failed: " + e);
        }
        if (state == State.STUB_UNAVAILABLE) setState(State.RUNNING);
        JournalStubCall call = stubCall(url, resp.statusCode(), started, preview(resp));

        if (resp.statusCode() == 204) {
            failedAttempts.remove(id);
            silenced.incrementAndGet();
            record(Outcome.SILENCED, d, call, null, null);
            log.info("[{}] operation={}: stub answered 204, staying silent", cfg.name(), d.operation);
            return Disposition.COMMIT;
        }
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            return dropped(Outcome.STUB_ERROR, d, call, "WireMock returned HTTP " + resp.statusCode()
                    + " for operation=" + d.operation + snippet(call.bodyPreview()));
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
            return dropped(Outcome.NO_REPLY_QUEUE, d, call,
                    "Nowhere to reply: the request has no MQMD ReplyToQ and the responder has no replyQueue");
        }

        MQMessage reply;
        try {
            reply = buildReply(request, resp);
        } catch (IOException | RuntimeException e) {
            return dropped(Outcome.STUB_ERROR, d, call, "Unusable stub response for operation=" + d.operation
                    + ": " + e.getMessage());
        }

        try {
            sender.send(reply, replyQueue, replyQueueManager);
        } catch (MQException e) {
            if (CONNECTION_FAILURES.contains(e.reasonCode)) {
                failedAttempts.put(id, failures);
                record(Outcome.RETURNED_TO_QUEUE, d, call, null,
                        "MQ connection lost while replying: " + describe(e));
                throw e;
            }
            return transientFailure(d, call, "Reply to " + replyQueue + " failed: " + describe(e));
        }
        failedAttempts.remove(id);
        replied.incrementAndGet();
        record(Outcome.REPLIED, d, call, new JournalReply(replyQueue, emptyToNull(replyQueueManager),
                Messages.hex(reply.messageId), Messages.hex(reply.correlationId)), null);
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
            return dropped(Outcome.GAVE_UP, d, call, error + " — dropped after " + d.attempt + " attempts");
        }
        failedAttempts.put(d.messageId, d.attempt);
        retried.incrementAndGet();
        lastError = error;
        record(Outcome.RETRYING, d, call, null, error);
        log.warn("[{}] attempt {} of {} failed, message returned to the queue: {}",
                cfg.name(), d.attempt, MAX_ATTEMPTS, error);
        return Disposition.BACKOUT;
    }

    /** Окончательный исход без ответа: сообщение забирается из очереди. */
    private Disposition dropped(Outcome outcome, Delivery d, JournalStubCall call, String error) {
        failedAttempts.remove(d.messageId);
        errors.incrementAndGet();
        lastError = error;
        record(outcome, d, call, null, error);
        log.warn("[{}] message msgId={} dropped ({}): {}", cfg.name(), d.messageId, outcome, error);
        return Disposition.COMMIT;
    }

    private void record(Outcome outcome, Delivery d, JournalStubCall call, JournalReply reply, String error) {
        record(outcome, d.attempt, d.operation, d.request, call, reply, error);
    }

    private void record(Outcome outcome, int attempt, String operation, JournalRequest request,
                        JournalStubCall call, JournalReply reply, String error) {
        JournalEntry entry = new JournalEntry(Instant.now().toString(), outcome, attempt, operation,
                request, call, reply, error);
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

    private HttpResponse<byte[]> callWiremock(String url, StoredMessage request, String operation)
            throws IOException, InterruptedException {
        // текстовые тела уходят в стаб перекодированными в UTF-8 — матчинг по телу (matchesJsonPath и т.п.)
        // работает одинаково для сообщений в любом CCSID (1251, EBCDIC, UTF-16)
        String text = Messages.tryDecodeText(request.body(), request.bodyCharacterSet(), request.bodyEncoding());
        byte[] body = text != null ? text.getBytes(StandardCharsets.UTF_8) : request.body();
        String contentType = text != null
                ? sniffTextContentType(text) + "; charset=utf-8"
                : "application/octet-stream";

        HttpRequest.Builder rb = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(cfg.wiremockTimeoutSeconds()))
                .header("Content-Type", contentType);
        List<String> encoded = new ArrayList<>();
        header(rb, encoded, "X-MQ-Operation", operation);
        header(rb, encoded, "X-MQ-Queue", cfg.requestQueue());
        header(rb, encoded, "X-MQ-Message-Id", Messages.hex(request.messageId()));
        header(rb, encoded, "X-MQ-Correlation-Id", Messages.hex(request.correlationId()));
        header(rb, encoded, "X-MQ-Message-Type", Messages.messageTypeName(request.messageType()));
        header(rb, encoded, "X-MQ-Format", request.bodyFormat());
        header(rb, encoded, "X-MQ-Character-Set", String.valueOf(request.bodyCharacterSet()));
        header(rb, encoded, "X-MQ-Reply-To-Queue", request.replyToQueue());
        header(rb, encoded, "X-MQ-Reply-To-Queue-Manager", request.replyToQueueManager());
        header(rb, encoded, "X-MQ-Priority", String.valueOf(request.priority()));
        header(rb, encoded, "X-MQ-Persistence", String.valueOf(request.persistence()));
        header(rb, encoded, "X-MQ-Put-Appl-Name", request.putApplicationName());
        header(rb, encoded, "X-MQ-User-Id", request.userId());
        if (!request.properties().isEmpty()) {
            header(rb, encoded, "X-MQ-Properties", HEADER_JSON.writeValueAsString(request.properties()));
        }
        if (!encoded.isEmpty()) rb.header("X-MQ-Encoded-Headers", String.join(",", encoded));
        return http.send(rb.POST(HttpRequest.BodyPublishers.ofByteArray(body)).build(),
                HttpResponse.BodyHandlers.ofByteArray());
    }

    /**
     * Заголовок для WireMock. HttpClient отвергает не-ASCII в значениях — такое сообщение не дошло бы
     * до стаба вовсе, поэтому значение URL-кодируется и попадает в X-MQ-Encoded-Headers, как в API.
     */
    private static void header(HttpRequest.Builder rb, List<String> encoded, String name, String value) {
        if (value == null || value.isEmpty()) return;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c > 0x7E) {
                rb.header(name, URLEncoder.encode(value, StandardCharsets.UTF_8));
                encoded.add(name);
                return;
            }
        }
        rb.header(name, value);
    }

    private static String sniffTextContentType(String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (Character.isWhitespace(c)) continue;
            if (c == '{' || c == '[') return "application/json";
            if (c == '<') return "application/xml";
            break;
        }
        return "text/plain";
    }

    /**
     * Собирает ответное сообщение: тело — из ответа стаба, метаданные — из его X-MQ-* заголовков,
     * корреляция — по режиму респондера (auto уважает MQMD Report-флаги запроса, как MQReply в IIB/ACE).
     */
    private MQMessage buildReply(StoredMessage request, HttpResponse<byte[]> resp) throws IOException {
        Map<String, String> usr = new LinkedHashMap<>();
        String propsJson = resp.headers().firstValue("X-MQ-Properties").orElse(null);
        if (propsJson != null && !propsJson.isBlank()) {
            JsonNode node = HEADER_JSON.readTree(propsJson);
            if (node.isObject()) {
                node.fields().forEachRemaining(f -> usr.put(f.getKey(),
                        f.getValue().isValueNode() ? f.getValue().asText() : f.getValue().toString()));
            }
        }
        Integer ccsid = headerInt(resp, "X-MQ-Character-Set");
        Integer expiry = headerInt(resp, "X-MQ-Expiry");
        Integer messageType = resp.headers().firstValue("X-MQ-Message-Type")
                .map(MqApi::parseMessageType).orElse(MQConstants.MQMT_REPLY);
        String format = resp.headers().firstValue("X-MQ-Format").orElse(null);

        byte[] body = resp.body();
        boolean binary = resp.headers().firstValue("Content-Type")
                .map(ct -> ct.toLowerCase(Locale.ROOT).startsWith("application/octet-stream"))
                .orElse(false);
        if (!binary && body.length > 0) {
            // тело стаба приходит в кодировке его Content-Type (дефолт UTF-8); в сообщение оно должно лечь
            // в целевом CCSID (X-MQ-Character-Set стаба, иначе 1208) — иначе метаданные MQMD будут врать
            Charset from = responseCharset(resp);
            Charset to = ccsid != null
                    ? Messages.charsetFor(ccsid, MQConstants.MQENC_NATIVE)
                    : StandardCharsets.UTF_8;
            if (!from.equals(to)) body = new String(body, from).getBytes(to);
        }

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

        PutOptions opts = new PutOptions(messageType, format, ccsid, null,
                messageId, correlId, null, null, null, null, expiry, usr);
        return Messages.build(body, opts);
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

    private static String preview(HttpResponse<byte[]> resp) {
        byte[] body = resp.body();
        return body == null || body.length == 0 ? null : truncate(new String(body, responseCharset(resp)));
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

    private static Charset responseCharset(HttpResponse<byte[]> resp) {
        String ct = resp.headers().firstValue("Content-Type").orElse("");
        int i = ct.toLowerCase(Locale.ROOT).indexOf("charset=");
        if (i >= 0) {
            String cs = ct.substring(i + "charset=".length()).trim();
            int semi = cs.indexOf(';');
            if (semi >= 0) cs = cs.substring(0, semi);
            try {
                return Charset.forName(cs.replace("\"", "").trim());
            } catch (Exception ignored) {
                // нераспознанный charset — считаем UTF-8
            }
        }
        return StandardCharsets.UTF_8;
    }

    private static Integer headerInt(HttpResponse<byte[]> resp, String name) {
        return resp.headers().firstValue(name).map(s -> {
            try {
                return Integer.parseInt(s.trim());
            } catch (NumberFormatException e) {
                return null;
            }
        }).orElse(null);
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
