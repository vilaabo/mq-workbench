package me.waldemar.mqworkbench.http;

import com.ibm.mq.MQException;
import com.ibm.mq.constants.MQConstants;
import io.javalin.config.RoutesConfig;
import io.javalin.http.Context;
import io.javalin.http.HttpStatus;
import me.waldemar.mqworkbench.codec.BadInput;
import me.waldemar.mqworkbench.mq.MqConnectionFactory;
import me.waldemar.mqworkbench.mq.MqService;
import me.waldemar.mqworkbench.mq.QueueDirectory;
import me.waldemar.mqworkbench.responder.ResponderManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/** Исключения → HTTP-статус и {@link ErrorResponse}. Единственное место, где решается, чей виноват сбой. */
final class ErrorMapping {

    private static final Logger log = LoggerFactory.getLogger(ErrorMapping.class);

    private ErrorMapping() {}

    static void register(RoutesConfig app) {
        app.exception(BadInput.class, (e, ctx) -> json(ctx, HttpStatus.BAD_REQUEST, ErrorResponse.of("Bad request", e.getMessage())));
        app.exception(IllegalArgumentException.class, (e, ctx) ->
                json(ctx, HttpStatus.BAD_REQUEST, ErrorResponse.of("Bad request", e.getMessage())));

        app.exception(ApiSecurity.Unauthorized.class, (e, ctx) -> {
            ctx.header("WWW-Authenticate", "Bearer realm=\"mq-workbench\"");
            json(ctx, HttpStatus.UNAUTHORIZED, ErrorResponse.of("Unauthorized", e.getMessage()));
        });
        app.exception(ApiSecurity.CrossOriginRejected.class, (e, ctx) ->
                json(ctx, HttpStatus.FORBIDDEN, ErrorResponse.of("Forbidden", e.getMessage())));

        app.exception(ResponderManager.Conflict.class, (e, ctx) ->
                json(ctx, HttpStatus.CONFLICT, ErrorResponse.of("Conflict", e.getMessage())));
        app.exception(MqService.CursorNotFound.class, (e, ctx) ->
                json(ctx, HttpStatus.NOT_FOUND, ErrorResponse.of("Not found", e.getMessage())));

        // раньше MQException: Javalin берёт обработчик ближайшего класса. Сырой текст клиента MQ уже в логе
        app.exception(MqConnectionFactory.ConnectFailed.class, (e, ctx) -> json(ctx, HttpStatus.BAD_GATEWAY,
                new ErrorResponse("Queue manager unavailable", reasonName(e.reasonCode), e.completionCode,
                        e.reasonCode, e.explanation())));
        app.exception(MQException.class, (e, ctx) -> {
            mqError(ctx, e, statusFor(e.reasonCode), e.getCause() == null ? null : e.getCause().getMessage());
            log.warn("{} {}: {} (CC={} RC={})", ctx.method(), ctx.path(), reasonName(e.reasonCode),
                    e.completionCode, e.reasonCode);
        });
        app.exception(ResponderManager.QueueRejected.class, (e, ctx) ->
                mqError(ctx, e.mqException, statusFor(e.mqException.reasonCode), e.getMessage()));
        app.exception(QueueDirectory.AdminCommandFailed.class, (e, ctx) -> {
            // командный сервер молчит — это сбой на стороне MQ, а не «не найдено»
            int rc = e.mqException.reasonCode;
            mqError(ctx, e.mqException, rc == MQConstants.MQRC_NO_MSG_AVAILABLE ? HttpStatus.BAD_GATEWAY : statusFor(rc),
                    e.getMessage());
            log.warn("{} {}: {}", ctx.method(), ctx.path(), e.getMessage());
        });

        // ввод-вывод при разборе/сборке сообщения — сбой сервиса, а не клиента
        app.exception(IOException.class, (e, ctx) -> {
            log.error("I/O error on {} {}", ctx.method(), ctx.path(), e);
            json(ctx, HttpStatus.INTERNAL_SERVER_ERROR, ErrorResponse.of("I/O error", e.toString()));
        });
        app.exception(Exception.class, (e, ctx) -> {
            log.error("Unhandled error on {} {}", ctx.method(), ctx.path(), e);
            json(ctx, HttpStatus.INTERNAL_SERVER_ERROR, ErrorResponse.of("Internal error", e.toString()));
        });
    }

    /**
     * Код MQ → HTTP: виноват запрос (400/404/409/413), права (403) или менеджер очередей (502);
     * остальное — 500.
     */
    static HttpStatus statusFor(int reasonCode) {
        return switch (reasonCode) {
            case MQConstants.MQRC_UNKNOWN_OBJECT_NAME, MQConstants.MQRC_NO_MSG_AVAILABLE,
                    MQConstants.MQRC_UNKNOWN_ALIAS_BASE_Q, MQConstants.MQRC_UNKNOWN_REMOTE_Q_MGR -> HttpStatus.NOT_FOUND;
            case MQConstants.MQRC_NOT_AUTHORIZED, MQConstants.MQRC_SECURITY_ERROR -> HttpStatus.FORBIDDEN;
            case MQConstants.MQRC_OBJECT_IN_USE, MQConstants.MQRC_GET_INHIBITED, MQConstants.MQRC_PUT_INHIBITED,
                    MQConstants.MQRC_Q_FULL -> HttpStatus.CONFLICT;
            // сообщение больше MAXMSGL очереди/канала/QM — ошибка клиента, не сервиса
            case MQConstants.MQRC_MSG_TOO_BIG_FOR_Q, MQConstants.MQRC_MSG_TOO_BIG_FOR_Q_MGR,
                    MQConstants.MQRC_MSG_TOO_BIG_FOR_CHANNEL -> HttpStatus.forStatus(413);
            // операция, невозможная для этого типа очереди (browse удалённой), недопустимое имя,
            // битый заголовок от клиента (X-MQ-Format: MQHRF2 с телом без RFH2)
            case MQConstants.MQRC_OBJECT_TYPE_ERROR, MQConstants.MQRC_OPTION_NOT_VALID_FOR_TYPE,
                    MQConstants.MQRC_SELECTOR_NOT_FOR_TYPE, MQConstants.MQRC_OBJECT_NAME_ERROR,
                    MQConstants.MQRC_HEADER_ERROR -> HttpStatus.BAD_REQUEST;
            // невалидные MQMD-поля в X-MQ-* заголовках: виноват запрос, а не сервис
            case MQConstants.MQRC_MISSING_REPLY_TO_Q, MQConstants.MQRC_PRIORITY_ERROR,
                    MQConstants.MQRC_PERSISTENCE_ERROR, MQConstants.MQRC_FORMAT_ERROR,
                    MQConstants.MQRC_EXPIRY_ERROR, MQConstants.MQRC_MSG_TYPE_ERROR,
                    MQConstants.MQRC_MD_ERROR, MQConstants.MQRC_SOURCE_CCSID_ERROR -> HttpStatus.BAD_REQUEST;
            case MQConstants.MQRC_Q_MGR_NOT_AVAILABLE, MQConstants.MQRC_Q_MGR_NAME_ERROR,
                    MQConstants.MQRC_CONNECTION_BROKEN, MQConstants.MQRC_HOST_NOT_AVAILABLE,
                    MQConstants.MQRC_CHANNEL_NOT_AVAILABLE, MQConstants.MQRC_UNKNOWN_CHANNEL_NAME,
                    MQConstants.MQRC_Q_MGR_QUIESCING, MQConstants.MQRC_Q_MGR_STOPPING,
                    MQConstants.MQRC_CONNECTION_QUIESCING -> HttpStatus.BAD_GATEWAY;
            default -> HttpStatus.INTERNAL_SERVER_ERROR;
        };
    }

    static String reasonName(int reasonCode) {
        return MQConstants.lookup(reasonCode, "MQRC_.*|MQRCCF_.*");
    }

    private static void mqError(Context ctx, MQException e, HttpStatus status, String cause) {
        json(ctx, status, new ErrorResponse("MQ error", reasonName(e.reasonCode), e.completionCode, e.reasonCode, cause));
    }

    private static void json(Context ctx, HttpStatus status, ErrorResponse body) {
        ctx.status(status);
        ctx.json(body);
    }
}
