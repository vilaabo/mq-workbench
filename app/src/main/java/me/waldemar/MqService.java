package me.waldemar;

import com.ibm.mq.MQException;
import com.ibm.mq.MQGetMessageOptions;
import com.ibm.mq.MQMessage;
import com.ibm.mq.MQPutMessageOptions;
import com.ibm.mq.MQQueue;
import com.ibm.mq.constants.MQConstants;
import com.ibm.mq.headers.MQDataException;
import com.ibm.mq.headers.pcf.PCFException;
import com.ibm.mq.headers.pcf.PCFMessage;
import com.ibm.mq.headers.pcf.PCFMessageAgent;
import com.ibm.mq.headers.pcf.PCFParameter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** Операции над очередями. Каждая операция выполняется на собственном соединении (см. MqConnectionFactory). */
public class MqService {

    /**
     * Сколько байт сообщения читает browse. Список отдаёт только превью (2000 символов) и свойства —
     * тянуть ради них мегабайты по сети незачем; полное тело отдаёт чтение одного сообщения.
     * С запасом на RFH2 перед телом и на 4 байта на символ.
     */
    static final int BROWSE_BODY_CAP = 32 * 1024;

    /** Суммарный бюджет одного browse: дальше отдаём moreAvailable=true, а не копим память. */
    static final long BROWSE_TOTAL_CAP = 16L * 1024 * 1024;

    /** Ожидание ответа командного сервера на PCF-запрос. */
    private static final int PCF_WAIT_SECONDS = 10;

    private final MqConnectionFactory mq;

    public MqService(MqConnectionFactory mq) {
        this.mq = mq;
    }

    public record BrowseResult(int depth, List<StoredMessage> messages, boolean moreAvailable) {}
    /** Сообщение, на которое просили спозиционировать курсор (after), в очереди не найдено. */
    public static class CursorNotFound extends RuntimeException {
        CursorNotFound(String message) {
            super(message);
        }
    }
    public record PutResult(byte[] messageId, byte[] correlationId) {}
    public record PurgeResult(int purged, int remaining) {}
    public record QueueInfo(int depth, int maxDepth, int maxMessageLength,
                            int openInputCount, int openOutputCount,
                            boolean getInhibited, boolean putInhibited) {}
    /** reply == null означает таймаут ожидания ответа. */
    public record RpcResult(byte[] requestMessageId, byte[] correlationUsed, StoredMessage reply) {}

    /** Очередь из списка; поля, не применимые к типу (глубина у алиаса), — null. */
    public record QueueSummary(String name, String type, Integer depth, Integer maxDepth,
                               Integer openInputCount, Integer openOutputCount,
                               Boolean getInhibited, Boolean putInhibited,
                               String target, String description) {}

    /** Командный сервер не ответил или PCF отвергнут не по коду MQRC — HTTP-слой отдаёт 502 с этим текстом. */
    public static class AdminCommandFailed extends RuntimeException {
        final MQException mqException;

        AdminCommandFailed(String message, MQException mqException) {
            super(message);
            this.mqException = mqException;
        }
    }

    public void ping() throws MQException, IOException {
        mq.withQueueManager(qMgr -> Boolean.TRUE);
    }

    /**
     * Список очередей командой PCF MQCMD_INQUIRE_Q. Нужны права, которых у прикладного пользователя может
     * не быть (проверено на icr.io/ibm-messaging/mq): dsp на менеджер очередей, put и inq в
     * SYSTEM.ADMIN.COMMAND.QUEUE, get и dsp в SYSTEM.DEFAULT.MODEL.QUEUE, dsp на очереди. Очереди без dsp
     * командный сервер молча не показывает — действует самый конкретный профиль (DEV.** перекрывает **).
     */
    public List<QueueSummary> listQueues(String genericName) throws MQException, IOException {
        return mq.withQueueManager(qMgr -> {
            PCFMessageAgent agent;
            try {
                agent = new PCFMessageAgent(qMgr);
            } catch (MQDataException e) {
                throw adminFailure(e, "Cannot open the command queues for PCF");
            }
            try {
                agent.setWaitInterval(PCF_WAIT_SECONDS);
                PCFMessage request = new PCFMessage(MQConstants.MQCMD_INQUIRE_Q);
                request.addParameter(MQConstants.MQCA_Q_NAME, genericName);
                request.addParameter(MQConstants.MQIA_Q_TYPE, MQConstants.MQQT_ALL);
                request.addParameter(MQConstants.MQIACF_Q_ATTRS, new int[]{
                        MQConstants.MQCA_Q_NAME, MQConstants.MQIA_Q_TYPE, MQConstants.MQIA_CURRENT_Q_DEPTH,
                        MQConstants.MQIA_MAX_Q_DEPTH, MQConstants.MQIA_OPEN_INPUT_COUNT,
                        MQConstants.MQIA_OPEN_OUTPUT_COUNT, MQConstants.MQIA_INHIBIT_GET,
                        MQConstants.MQIA_INHIBIT_PUT, MQConstants.MQCA_BASE_Q_NAME,
                        MQConstants.MQCA_REMOTE_Q_NAME, MQConstants.MQCA_Q_DESC});
                PCFMessage[] responses;
                try {
                    responses = agent.send(request);
                } catch (PCFException e) {
                    // по шаблону ничего не нашлось — это пустой список, а не ошибка
                    if (e.reasonCode == MQConstants.MQRC_UNKNOWN_OBJECT_NAME
                            || e.reasonCode == MQConstants.MQRCCF_NONE_FOUND) {
                        return List.of();
                    }
                    throw adminFailure(e, "The command server rejected MQCMD_INQUIRE_Q");
                } catch (MQDataException e) {
                    throw adminFailure(e, "PCF request failed");
                }
                return queueSummaries(responses);
            } finally {
                try {
                    agent.disconnect(); // закрывает очереди агента; соединение закроет withQueueManager
                } catch (MQDataException ignored) {
                    // соединение всё равно закрывается целиком
                }
            }
        });
    }

    /** Ответы PCF -> список, по имени. Отдельно от транспорта — проверяется без менеджера очередей. */
    static List<QueueSummary> queueSummaries(PCFMessage[] responses) {
        List<QueueSummary> out = new ArrayList<>();
        for (PCFMessage r : responses) {
            String name = pcfString(r, MQConstants.MQCA_Q_NAME);
            if (name == null) continue;
            Integer type = pcfInt(r, MQConstants.MQIA_Q_TYPE);
            Integer getInhibit = pcfInt(r, MQConstants.MQIA_INHIBIT_GET);
            Integer putInhibit = pcfInt(r, MQConstants.MQIA_INHIBIT_PUT);
            String target = type != null && type == MQConstants.MQQT_ALIAS
                    ? pcfString(r, MQConstants.MQCA_BASE_Q_NAME)
                    : type != null && type == MQConstants.MQQT_REMOTE ? pcfString(r, MQConstants.MQCA_REMOTE_Q_NAME) : null;
            out.add(new QueueSummary(
                    name,
                    queueTypeName(type),
                    pcfInt(r, MQConstants.MQIA_CURRENT_Q_DEPTH),
                    pcfInt(r, MQConstants.MQIA_MAX_Q_DEPTH),
                    pcfInt(r, MQConstants.MQIA_OPEN_INPUT_COUNT),
                    pcfInt(r, MQConstants.MQIA_OPEN_OUTPUT_COUNT),
                    getInhibit == null ? null : getInhibit == MQConstants.MQQA_GET_INHIBITED,
                    putInhibit == null ? null : putInhibit == MQConstants.MQQA_PUT_INHIBITED,
                    target,
                    pcfString(r, MQConstants.MQCA_Q_DESC)));
        }
        out.sort(Comparator.comparing(QueueSummary::name));
        return out;
    }

    private static String queueTypeName(Integer type) {
        if (type == null) return null;
        return switch (type) {
            case MQConstants.MQQT_LOCAL -> "LOCAL";
            case MQConstants.MQQT_ALIAS -> "ALIAS";
            case MQConstants.MQQT_REMOTE -> "REMOTE";
            case MQConstants.MQQT_MODEL -> "MODEL";
            case MQConstants.MQQT_CLUSTER -> "CLUSTER";
            default -> String.valueOf(type);
        };
    }

    private static String pcfString(PCFMessage r, int id) {
        PCFParameter p = r.getParameter(id);
        if (p == null || p.getValue() == null) return null;
        String s = p.getValue().toString().trim();
        return s.isEmpty() ? null : s;
    }

    private static Integer pcfInt(PCFMessage r, int id) {
        PCFParameter p = r.getParameter(id);
        return p != null && p.getValue() instanceof Integer i ? i : null;
    }

    private static RuntimeException adminFailure(MQDataException e, String what) {
        MQException mq = new MQException(e.completionCode, e.reasonCode, e);
        if (e.reasonCode == MQConstants.MQRC_NOT_AUTHORIZED) {
            return new AdminCommandFailed("Listing queues uses PCF commands; the MQ user needs dsp on the queue "
                    + "manager, put and inq on SYSTEM.ADMIN.COMMAND.QUEUE, get and dsp on SYSTEM.DEFAULT.MODEL.QUEUE, "
                    + "and dsp on the queues to list", mq);
        }
        if (e.reasonCode == MQConstants.MQRC_NO_MSG_AVAILABLE) {
            return new AdminCommandFailed("The command server did not answer within " + PCF_WAIT_SECONDS
                    + " s — is it running (DISPLAY QMSTATUS CMDSERV)?", mq);
        }
        return new AdminCommandFailed(what + ": " + e.getMessage(), mq);
    }

    public QueueInfo queueInfo(String queueName) throws MQException, IOException {
        return mq.withQueueManager(qMgr -> {
            MQQueue q = qMgr.accessQueue(queueName, MQConstants.MQOO_INQUIRE | MQConstants.MQOO_FAIL_IF_QUIESCING);
            try {
                return new QueueInfo(
                        q.getCurrentDepth(),
                        q.getMaximumDepth(),
                        q.getMaximumMessageLength(),
                        q.getOpenInputCount(),
                        q.getOpenOutputCount(),
                        q.getInhibitGet() == MQConstants.MQQA_GET_INHIBITED,
                        q.getInhibitPut() == MQConstants.MQQA_PUT_INHIBITED);
            } finally {
                closeQuietly(q);
            }
        });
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
                int depth = q.getCurrentDepth();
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

    /** Одно сообщение по MsgId: browse (destructive=false) или destructive get (destructive=true). */
    public StoredMessage getByMessageId(String queueName, byte[] messageId, boolean destructive)
            throws MQException, IOException {
        return mq.withQueueManager(qMgr -> {
            int openOptions = (destructive ? MQConstants.MQOO_INPUT_AS_Q_DEF : MQConstants.MQOO_BROWSE)
                    | MQConstants.MQOO_FAIL_IF_QUIESCING;
            MQQueue q = qMgr.accessQueue(queueName, openOptions);
            try {
                MQGetMessageOptions gmo = new MQGetMessageOptions();
                gmo.options = (destructive ? 0 : MQConstants.MQGMO_BROWSE_FIRST)
                        | MQConstants.MQGMO_NO_WAIT
                        | MQConstants.MQGMO_NO_SYNCPOINT
                        | MQConstants.MQGMO_PROPERTIES_FORCE_MQRFH2
                        | MQConstants.MQGMO_FAIL_IF_QUIESCING;
                gmo.matchOptions = MQConstants.MQMO_MATCH_MSG_ID;
                MQMessage msg = new MQMessage();
                msg.messageId = messageId;
                q.get(msg, gmo);
                return Messages.parse(msg, false);
            } finally {
                closeQuietly(q);
            }
        });
    }

    /**
     * Первое сообщение очереди (или первое с заданным CorrelId), с ожиданием до waitSeconds:
     * browse (destructive=false) или destructive get. Ничего не пришло — MQRC_NO_MSG_AVAILABLE.
     */
    public StoredMessage next(String queueName, byte[] correlationId, int waitSeconds, boolean destructive)
            throws MQException, IOException {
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
                MQMessage msg = new MQMessage();
                if (correlationId != null) {
                    gmo.matchOptions = MQConstants.MQMO_MATCH_CORREL_ID;
                    msg.correlationId = correlationId;
                } else {
                    gmo.matchOptions = MQConstants.MQMO_NONE;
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
                int depth = q.getCurrentDepth();
                MQGetMessageOptions gmo = new MQGetMessageOptions();
                gmo.options = MQConstants.MQGMO_NO_WAIT
                        | MQConstants.MQGMO_NO_SYNCPOINT
                        | MQConstants.MQGMO_ACCEPT_TRUNCATED_MSG
                        | MQConstants.MQGMO_FAIL_IF_QUIESCING;
                int purged = 0;
                for (int i = 0; i < depth; i++) {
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
                return new PurgeResult(purged, q.getCurrentDepth());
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

    private static void closeQuietly(MQQueue q) {
        try {
            q.close();
        } catch (MQException ignored) {
            // соединение всё равно закрывается целиком после операции
        }
    }
}
