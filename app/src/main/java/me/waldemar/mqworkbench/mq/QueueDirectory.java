package me.waldemar.mqworkbench.mq;

import com.ibm.mq.MQException;
import com.ibm.mq.MQQueue;
import com.ibm.mq.constants.MQConstants;
import com.ibm.mq.headers.MQDataException;
import com.ibm.mq.headers.pcf.PCFException;
import com.ibm.mq.headers.pcf.PCFMessage;
import com.ibm.mq.headers.pcf.PCFMessageAgent;
import com.ibm.mq.headers.pcf.PCFParameter;
import io.javalin.openapi.OpenApiDescription;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Очереди как объекты: список (PCF) и атрибуты одной очереди (MQINQ). Сообщения — в {@link MqService}.
 * Обе операции отдают одну и ту же модель {@link Queue}; поля, не применимые к типу очереди, — null.
 */
public final class QueueDirectory {

    /** Ожидание ответа командного сервера на PCF-запрос. */
    private static final int PCF_WAIT_SECONDS = 10;

    private final MqConnectionFactory mq;

    public QueueDirectory(MqConnectionFactory mq) {
        this.mq = mq;
    }

    public record Queue(
            String queue,
            @OpenApiDescription("LOCAL, ALIAS, REMOTE or MODEL")
            String type,
            String description,
            @OpenApiDescription("Current depth; local queues only")
            Integer depth,
            Integer maxDepth,
            @OpenApiDescription("MAXMSGL in bytes")
            Integer maxMessageLength,
            Integer openInputCount,
            Integer openOutputCount,
            Boolean getInhibited,
            Boolean putInhibited,
            @OpenApiDescription("Alias: the queue it resolves to. Remote: the queue name on the remote queue manager")
            String target,
            @OpenApiDescription("Remote queues: the remote queue manager")
            String targetQueueManager) {}

    /** Командный сервер не ответил или PCF отвергнут — HTTP-слой отдаёт ошибку с этим текстом. */
    public static class AdminCommandFailed extends RuntimeException {
        public final MQException mqException;

        AdminCommandFailed(String message, MQException mqException) {
            super(message);
            this.mqException = mqException;
        }
    }

    /**
     * Атрибуты одной очереди обычным MQINQ — без PCF и его прав. Алиас и удалённая очередь показывают,
     * куда ведут; глубина есть только у локальной.
     */
    public Queue describe(String queueName) throws MQException, IOException {
        return mq.withQueueManager(qMgr -> {
            MQQueue q = qMgr.accessQueue(queueName, MQConstants.MQOO_INQUIRE | MQConstants.MQOO_FAIL_IF_QUIESCING);
            try {
                int type = q.getQueueType();
                String description = blankToNull(q.getDescription());
                return switch (type) {
                    case MQConstants.MQQT_ALIAS -> new Queue(queueName, "ALIAS", description, null, null, null,
                            null, null, inhibited(q, true), inhibited(q, false),
                            attribute(q, MQConstants.MQCA_BASE_OBJECT_NAME, MQConstants.MQ_Q_NAME_LENGTH), null);
                    case MQConstants.MQQT_REMOTE -> new Queue(queueName, "REMOTE", description, null, null, null,
                            null, null, null, inhibited(q, false),
                            attribute(q, MQConstants.MQCA_REMOTE_Q_NAME, MQConstants.MQ_Q_NAME_LENGTH),
                            attribute(q, MQConstants.MQCA_REMOTE_Q_MGR_NAME, MQConstants.MQ_Q_MGR_NAME_LENGTH));
                    default -> new Queue(queueName, queueTypeName(type), description, q.getCurrentDepth(),
                            q.getMaximumDepth(), q.getMaximumMessageLength(), q.getOpenInputCount(),
                            q.getOpenOutputCount(), inhibited(q, true), inhibited(q, false), null, null);
                };
            } finally {
                MqService.closeQuietly(q);
            }
        });
    }

    /**
     * Список очередей командой PCF MQCMD_INQUIRE_Q. Нужны права, которых у прикладного пользователя может
     * не быть (проверено на icr.io/ibm-messaging/mq): dsp на менеджер очередей, put и inq в
     * SYSTEM.ADMIN.COMMAND.QUEUE, get и dsp в SYSTEM.DEFAULT.MODEL.QUEUE, dsp на очереди. Очереди без dsp
     * командный сервер молча не показывает — действует самый конкретный профиль (DEV.** перекрывает **).
     */
    public List<Queue> list(String genericName) throws MQException, IOException {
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
                        MQConstants.MQCA_Q_NAME, MQConstants.MQIA_Q_TYPE, MQConstants.MQCA_Q_DESC,
                        MQConstants.MQIA_CURRENT_Q_DEPTH, MQConstants.MQIA_MAX_Q_DEPTH, MQConstants.MQIA_MAX_MSG_LENGTH,
                        MQConstants.MQIA_OPEN_INPUT_COUNT, MQConstants.MQIA_OPEN_OUTPUT_COUNT,
                        MQConstants.MQIA_INHIBIT_GET, MQConstants.MQIA_INHIBIT_PUT, MQConstants.MQCA_BASE_Q_NAME,
                        MQConstants.MQCA_REMOTE_Q_NAME, MQConstants.MQCA_REMOTE_Q_MGR_NAME});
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
                return fromPcf(responses);
            } finally {
                try {
                    agent.disconnect(); // закрывает очереди агента; соединение закроет withQueueManager
                } catch (MQDataException ignored) {
                    // соединение всё равно закрывается целиком
                }
            }
        });
    }

    /** Ответы PCF -> список по имени. Отдельно от транспорта — проверяется без менеджера очередей. */
    static List<Queue> fromPcf(PCFMessage[] responses) {
        List<Queue> out = new ArrayList<>();
        for (PCFMessage r : responses) {
            String name = pcfString(r, MQConstants.MQCA_Q_NAME);
            if (name == null) continue;
            Integer type = pcfInt(r, MQConstants.MQIA_Q_TYPE);
            Integer getInhibit = pcfInt(r, MQConstants.MQIA_INHIBIT_GET);
            Integer putInhibit = pcfInt(r, MQConstants.MQIA_INHIBIT_PUT);
            boolean alias = type != null && type == MQConstants.MQQT_ALIAS;
            boolean remote = type != null && type == MQConstants.MQQT_REMOTE;
            out.add(new Queue(
                    name,
                    type == null ? null : queueTypeName(type),
                    pcfString(r, MQConstants.MQCA_Q_DESC),
                    pcfInt(r, MQConstants.MQIA_CURRENT_Q_DEPTH),
                    pcfInt(r, MQConstants.MQIA_MAX_Q_DEPTH),
                    pcfInt(r, MQConstants.MQIA_MAX_MSG_LENGTH),
                    pcfInt(r, MQConstants.MQIA_OPEN_INPUT_COUNT),
                    pcfInt(r, MQConstants.MQIA_OPEN_OUTPUT_COUNT),
                    getInhibit == null ? null : getInhibit == MQConstants.MQQA_GET_INHIBITED,
                    putInhibit == null ? null : putInhibit == MQConstants.MQQA_PUT_INHIBITED,
                    alias ? pcfString(r, MQConstants.MQCA_BASE_Q_NAME)
                            : remote ? pcfString(r, MQConstants.MQCA_REMOTE_Q_NAME) : null,
                    remote ? pcfString(r, MQConstants.MQCA_REMOTE_Q_MGR_NAME) : null));
        }
        out.sort(Comparator.comparing(Queue::queue));
        return out;
    }

    static String queueTypeName(int type) {
        return switch (type) {
            case MQConstants.MQQT_LOCAL -> "LOCAL";
            case MQConstants.MQQT_ALIAS -> "ALIAS";
            case MQConstants.MQQT_REMOTE -> "REMOTE";
            case MQConstants.MQQT_MODEL -> "MODEL";
            case MQConstants.MQQT_CLUSTER -> "CLUSTER";
            default -> String.valueOf(type);
        };
    }

    /** INHIBIT_GET/INHIBIT_PUT; null, если для этого типа очереди атрибута нет. */
    private static Boolean inhibited(MQQueue q, boolean get) throws MQException {
        try {
            return get ? q.getInhibitGet() == MQConstants.MQQA_GET_INHIBITED
                    : q.getInhibitPut() == MQConstants.MQQA_PUT_INHIBITED;
        } catch (MQException e) {
            if (e.reasonCode == MQConstants.MQRC_SELECTOR_NOT_FOR_TYPE) return null;
            throw e;
        }
    }

    private static String attribute(MQQueue q, int selector, int length) throws MQException {
        try {
            return blankToNull(q.getAttributeString(selector, length));
        } catch (MQException e) {
            if (e.reasonCode == MQConstants.MQRC_SELECTOR_NOT_FOR_TYPE) return null;
            throw e;
        }
    }

    private static String pcfString(PCFMessage r, int id) {
        PCFParameter p = r.getParameter(id);
        return p == null || p.getValue() == null ? null : blankToNull(p.getValue().toString());
    }

    private static Integer pcfInt(PCFMessage r, int id) {
        PCFParameter p = r.getParameter(id);
        return p != null && p.getValue() instanceof Integer i ? i : null;
    }

    private static String blankToNull(String s) {
        if (s == null) return null;
        String t = s.trim();
        return t.isEmpty() ? null : t;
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
}
