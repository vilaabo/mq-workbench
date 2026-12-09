package me.waldemar.mqworkbench.mq;

import com.ibm.mq.MQException;
import com.ibm.mq.MQGetMessageOptions;
import com.ibm.mq.MQMessage;
import com.ibm.mq.MQPutMessageOptions;
import com.ibm.mq.MQQueue;
import com.ibm.mq.constants.MQConstants;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Операции над сообщениями: browse, get, next, put, purge, request-reply. Каждая — на собственном соединении
 * (см. MqConnectionFactory). Очереди как объекты (список, атрибуты) — в {@link QueueDirectory}.
 */
public class MqService {

    /**
     * Сколько байт сообщения читает browse. Список отдаёт только превью (2000 символов) и свойства —
     * тянуть ради них мегабайты по сети незачем; полное тело отдаёт чтение одного сообщения.
     * С запасом на RFH2 перед телом и на 4 байта на символ.
     */
    static final int BROWSE_BODY_CAP = 32 * 1024;

    /** Суммарный бюджет одного browse: дальше отдаём moreAvailable=true, а не копим память. */
    static final long BROWSE_TOTAL_CAP = 16L * 1024 * 1024;

    /** Сколько сообщений максимум забирает purge через алиас, где глубина заранее неизвестна. */
    static final int PURGE_BOUND_WITHOUT_DEPTH = 100_000;

    private final MqConnectionFactory mq;

    public MqService(MqConnectionFactory mq) {
        this.mq = mq;
    }

    /** depth == null — очередь открыта через алиас, у которого глубины нет. */
    public record BrowseResult(Integer depth, List<StoredMessage> messages, boolean moreAvailable) {}
    /** Сообщение, на которое просили спозиционировать курсор (after), в очереди не найдено. */
    public static class CursorNotFound extends RuntimeException {
        CursorNotFound(String message) {
            super(message);
        }
    }
    public record PutResult(byte[] messageId, byte[] correlationId) {}
    /** remaining == null — очистка через алиас, глубина неизвестна. */
    public record PurgeResult(int purged, Integer remaining) {}
    /** reply == null означает таймаут ожидания ответа. */
    public record RpcResult(byte[] requestMessageId, byte[] correlationUsed, StoredMessage reply) {}

    /**
     * Обращение к брокеру: соединение из пула могло бы «ответить» и без него, а /health/ready должен знать
     * правду. Подключается, даже если подключение только что не удалось, — и, удавшись, снимает быстрый отказ.
     */
    public void ping() throws MQException, IOException {
        mq.withQueueManager(true, qMgr -> qMgr.getCommandLevel());
    }

    /**
     * Просмотр без удаления. Свойства сообщений принудительно материализуются как RFH2 и разбираются сами.
     * after != null — продолжить обход после сообщения с этим MsgId (постраничность): курсор
     * ставится на него по MQMO_MATCH_MSG_ID, само оно в выдачу не попадает.
     */
    public BrowseResult browse(String queueName, int limit, byte[] after, byte[] correlationId)
            throws MQException, IOException {
        return mq.withQueueManager(qMgr -> {
            MQQueue q = qMgr.accessQueue(queueName,
                    MQConstants.MQOO_BROWSE | MQConstants.MQOO_INQUIRE | MQConstants.MQOO_FAIL_IF_QUIESCING);
            try {
                Integer depth = depthOrNull(q);
                List<StoredMessage> messages = new ArrayList<>();
                boolean first = true;
                boolean exhausted = false;
                long totalBytes = 0;

                if (after != null) {
                    MQGetMessageOptions position = new MQGetMessageOptions();
                    position.options = MQConstants.MQGMO_BROWSE_FIRST
                            | MQConstants.MQGMO_NO_WAIT
                            | MQConstants.MQGMO_ACCEPT_TRUNCATED_MSG
                            | MQConstants.MQGMO_FAIL_IF_QUIESCING;
                    position.matchOptions = MQConstants.MQMO_MATCH_MSG_ID;
                    MQMessage cursor = new MQMessage();
                    cursor.messageId = after;
                    try {
                        q.get(cursor, position, 0);
                    } catch (MQException e) {
                        if (e.reasonCode == MQConstants.MQRC_NO_MSG_AVAILABLE) {
                            throw new CursorNotFound("Message " + Messages.hex(after) + " is no longer in "
                                    + queueName + " — it was consumed or expired; restart paging without 'after'");
                        }
                        if (e.reasonCode != MQConstants.MQRC_TRUNCATED_MSG_ACCEPTED) throw e;
                    }
                    first = false; // курсор уже стоит на сообщении after — дальше только BROWSE_NEXT
                }

                while (messages.size() < limit && totalBytes < BROWSE_TOTAL_CAP) {
                    MQGetMessageOptions gmo = new MQGetMessageOptions();
                    gmo.options = (first ? MQConstants.MQGMO_BROWSE_FIRST : MQConstants.MQGMO_BROWSE_NEXT)
                            | MQConstants.MQGMO_NO_WAIT
                            | MQConstants.MQGMO_ACCEPT_TRUNCATED_MSG
                            | MQConstants.MQGMO_PROPERTIES_FORCE_MQRFH2
                            | MQConstants.MQGMO_FAIL_IF_QUIESCING;
                    first = false;
                    MQMessage msg = new MQMessage();
                    if (correlationId != null) {
                        // фильтр делает сам менеджер очередей — по сети идут только подходящие сообщения
                        gmo.matchOptions = MQConstants.MQMO_MATCH_CORREL_ID;
                        msg.correlationId = correlationId;
                    } else {
                        gmo.matchOptions = MQConstants.MQMO_NONE;
                    }
                    boolean truncated = false;
                    try {
                        q.get(msg, gmo, BROWSE_BODY_CAP);
                    } catch (MQException e) {
                        if (e.reasonCode == MQConstants.MQRC_NO_MSG_AVAILABLE) {
                            exhausted = true;
                            break;
                        }
                        if (e.completionCode == MQConstants.MQCC_WARNING
                                && e.reasonCode == MQConstants.MQRC_TRUNCATED_MSG_ACCEPTED) {
                            truncated = true;
                        } else {
                            throw e;
                        }
                    }
                    StoredMessage parsed = Messages.parse(msg, truncated);
                    messages.add(parsed);
                    totalBytes += parsed.body().length;
                }
                // вышли не по «сообщения кончились» — значит остаток есть (см. nextAfter в ответе API)
                return new BrowseResult(depth, messages, !exhausted);
            } finally {
                closeQuietly(q);
            }
        });
    }

    /**
     * Одно сообщение: с этим MsgId или первое в очереди (messageId == null), при заданном correlationId —
     * только с ним. Ждёт до waitSeconds. destructive=false — browse, true — сообщение забирается.
     * Ничего не нашлось — MQException с MQRC_NO_MSG_AVAILABLE.
     */
    public StoredMessage get(String queueName, byte[] messageId, byte[] correlationId, int waitSeconds,
                             boolean destructive) throws MQException, IOException {
        return mq.withQueueManager(qMgr -> {
            int openOptions = (destructive ? MQConstants.MQOO_INPUT_AS_Q_DEF : MQConstants.MQOO_BROWSE)
                    | MQConstants.MQOO_FAIL_IF_QUIESCING;
            MQQueue q = qMgr.accessQueue(queueName, openOptions);
            try {
                MQGetMessageOptions gmo = new MQGetMessageOptions();
                gmo.options = (destructive ? 0 : MQConstants.MQGMO_BROWSE_FIRST)
                        | (waitSeconds > 0 ? MQConstants.MQGMO_WAIT : MQConstants.MQGMO_NO_WAIT)
                        | MQConstants.MQGMO_NO_SYNCPOINT
                        | MQConstants.MQGMO_PROPERTIES_FORCE_MQRFH2
                        | MQConstants.MQGMO_FAIL_IF_QUIESCING;
                gmo.waitInterval = waitSeconds * 1000;
                gmo.matchOptions = MQConstants.MQMO_NONE;
                MQMessage msg = new MQMessage();
                if (messageId != null) {
                    gmo.matchOptions |= MQConstants.MQMO_MATCH_MSG_ID;
                    msg.messageId = messageId;
                }
                if (correlationId != null) {
                    gmo.matchOptions |= MQConstants.MQMO_MATCH_CORREL_ID;
                    msg.correlationId = correlationId;
                }
                q.get(msg, gmo);
                return Messages.parse(msg, false);
            } finally {
                closeQuietly(q);
            }
        });
    }

    public PutResult put(String queueName, MQMessage msg) throws MQException, IOException {
        return mq.withQueueManager(qMgr -> {
            MQQueue q = qMgr.accessQueue(queueName, MQConstants.MQOO_OUTPUT | MQConstants.MQOO_FAIL_IF_QUIESCING);
            try {
                MQPutMessageOptions pmo = new MQPutMessageOptions();
                pmo.options = MQConstants.MQPMO_NO_SYNCPOINT | MQConstants.MQPMO_FAIL_IF_QUIESCING;
                q.put(msg, pmo);
                return new PutResult(msg.messageId, msg.correlationId);
            } finally {
                closeQuietly(q);
            }
        });
    }

    /**
     * Очистка очереди truncated get-ами с нулевым буфером — тела сообщений не передаются по сети.
     * Число итераций ограничено глубиной очереди на момент старта: сообщения, положенные во время
     * очистки, не задерживают ответ (их видно по полю remaining).
     */
    public PurgeResult purge(String queueName) throws MQException, IOException {
        return mq.withQueueManager(qMgr -> {
            MQQueue q = qMgr.accessQueue(queueName,
                    MQConstants.MQOO_INPUT_AS_Q_DEF | MQConstants.MQOO_INQUIRE | MQConstants.MQOO_FAIL_IF_QUIESCING);
            try {
                Integer depth = depthOrNull(q);
                // через алиас глубина неизвестна — чистим до опустошения, но не бесконечно при живом продюсере
                int bound = depth != null ? depth : PURGE_BOUND_WITHOUT_DEPTH;
                MQGetMessageOptions gmo = new MQGetMessageOptions();
                gmo.options = MQConstants.MQGMO_NO_WAIT
                        | MQConstants.MQGMO_NO_SYNCPOINT
                        | MQConstants.MQGMO_ACCEPT_TRUNCATED_MSG
                        | MQConstants.MQGMO_FAIL_IF_QUIESCING;
                int purged = 0;
                for (int i = 0; i < bound; i++) {
                    MQMessage msg = new MQMessage();
                    try {
                        q.get(msg, gmo, 0);
                        purged++;
                    } catch (MQException e) {
                        if (e.reasonCode == MQConstants.MQRC_TRUNCATED_MSG_ACCEPTED) {
                            purged++;
                        } else if (e.reasonCode == MQConstants.MQRC_NO_MSG_AVAILABLE) {
                            break;
                        } else {
                            throw e;
                        }
                    }
                }
                return new PurgeResult(purged, depthOrNull(q));
            } finally {
                closeQuietly(q);
            }
        });
    }

    /**
     * Запрос-ответ: put в requestQueue, затем get с ожиданием из replyQueue по CorrelId.
     * correlateByCorrelId=false — стандартная схема (CorrelId ответа = MsgId запроса),
     * true — passthrough (CorrelId ответа = CorrelId запроса).
     */
    public RpcResult rpc(String requestQueue, String replyQueue, MQMessage request,
                         boolean correlateByCorrelId, int timeoutSeconds) throws MQException, IOException {
        return mq.withQueueManager(qMgr -> {
            // просим report-honoring респондеров (MQReply в IIB/ACE и т.п.) вернуть CorrelId запроса,
            // а не MsgId — иначе passthrough-режим никогда не сматчит ответ
            if (correlateByCorrelId) {
                request.report |= MQConstants.MQRO_PASS_CORREL_ID;
            }
            // очередь ответов открывается ДО отправки запроса: опечатка в её имени или нехватка прав
            // дают ошибку, пока запрос ещё не ушёл в интеграцию, а не осиротевший запрос
            MQQueue replyQ = qMgr.accessQueue(replyQueue,
                    MQConstants.MQOO_INPUT_AS_Q_DEF | MQConstants.MQOO_FAIL_IF_QUIESCING);
            try {
                MQQueue rq = qMgr.accessQueue(requestQueue, MQConstants.MQOO_OUTPUT | MQConstants.MQOO_FAIL_IF_QUIESCING);
                try {
                    MQPutMessageOptions pmo = new MQPutMessageOptions();
                    pmo.options = MQConstants.MQPMO_NO_SYNCPOINT | MQConstants.MQPMO_FAIL_IF_QUIESCING;
                    rq.put(request, pmo);
                } finally {
                    closeQuietly(rq);
                }

                byte[] match = correlateByCorrelId ? request.correlationId : request.messageId;
                MQGetMessageOptions gmo = new MQGetMessageOptions();
                gmo.options = MQConstants.MQGMO_WAIT
                        | MQConstants.MQGMO_NO_SYNCPOINT
                        | MQConstants.MQGMO_PROPERTIES_FORCE_MQRFH2
                        | MQConstants.MQGMO_FAIL_IF_QUIESCING;
                gmo.waitInterval = timeoutSeconds * 1000;
                gmo.matchOptions = MQConstants.MQMO_MATCH_CORREL_ID;
                MQMessage reply = new MQMessage();
                reply.correlationId = match;
                try {
                    replyQ.get(reply, gmo);
                } catch (MQException e) {
                    if (e.reasonCode == MQConstants.MQRC_NO_MSG_AVAILABLE) {
                        return new RpcResult(request.messageId, match, null);
                    }
                    throw e;
                }
                return new RpcResult(request.messageId, match, Messages.parse(reply, false));
            } finally {
                closeQuietly(replyQ);
            }
        });
    }

    /** Текущая глубина; null, если очередь открыта через алиас — у алиаса этого атрибута нет. */
    private static Integer depthOrNull(MQQueue q) throws MQException {
        try {
            return q.getCurrentDepth();
        } catch (MQException e) {
            if (e.reasonCode == MQConstants.MQRC_SELECTOR_NOT_FOR_TYPE) return null;
            throw e;
        }
    }

    static void closeQuietly(MQQueue q) {
        try {
            q.close();
        } catch (MQException ignored) {
            // соединение всё равно закрывается целиком после операции
        }
    }
}
