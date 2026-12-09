package me.waldemar.mqworkbench.http;

import com.ibm.mq.MQException;
import com.ibm.mq.constants.MQConstants;
import io.javalin.config.RoutesConfig;
import io.javalin.http.Context;
import io.javalin.http.HttpResponseException;
import io.javalin.http.HttpStatus;
import io.javalin.http.MethodNotAllowedResponse;
import me.waldemar.mqworkbench.codec.BadInput;
import me.waldemar.mqworkbench.codec.DidYouMean;
import me.waldemar.mqworkbench.mq.MqConnectionFactory;
import me.waldemar.mqworkbench.mq.MqService;
import me.waldemar.mqworkbench.mq.QueueDirectory;
import me.waldemar.mqworkbench.responder.ResponderManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;

/** Исключения → HTTP-статус и {@link ErrorResponse}. Единственное место, где решается, чей виноват сбой. */
final class ErrorMapping {

    private static final Logger log = LoggerFactory.getLogger(ErrorMapping.class);

    /** Первые сегменты путей API — для подсказки при опечатке в адресе. */
    private static final List<String> TOP_LEVEL = List.of("queues", "responders", "rpc", "health", "swagger",
            "openapi.json");

    private ErrorMapping() {}

    static void register(RoutesConfig app) {
        app.exception(BadInput.class, (e, ctx) -> json(ctx, HttpStatus.BAD_REQUEST, ErrorResponse.of("Bad request",
                e.kind() == BadInput.Kind.UNKNOWN_NAME ? ErrorCode.UNKNOWN_PARAMETER : ErrorCode.INVALID_PARAMETER,
                e.getMessage())));
        app.exception(IllegalArgumentException.class, (e, ctx) ->
                json(ctx, HttpStatus.BAD_REQUEST, ErrorResponse.of("Bad request", ErrorCode.INVALID_PARAMETER, e.getMessage())));

        app.exception(ApiSecurity.Unauthorized.class, (e, ctx) -> {
            ctx.header("WWW-Authenticate", "Bearer realm=\"mq-workbench\"");
            json(ctx, HttpStatus.UNAUTHORIZED, ErrorResponse.of("Unauthorized", ErrorCode.UNAUTHORIZED, e.getMessage()));
        });
        app.exception(ApiSecurity.CrossOriginRejected.class, (e, ctx) -> json(ctx, HttpStatus.FORBIDDEN,
                ErrorResponse.of("Forbidden", ErrorCode.CROSS_ORIGIN_REJECTED, e.getMessage())));

        app.exception(ResponderManager.Conflict.class, (e, ctx) -> json(ctx, HttpStatus.CONFLICT,
                ErrorResponse.of("Conflict", e.stopping ? ErrorCode.RESPONDER_STOPPING : ErrorCode.RESPONDER_EXISTS,
                        e.getMessage())));
        app.exception(MqService.CursorNotFound.class, (e, ctx) -> json(ctx, HttpStatus.NOT_FOUND,
                ErrorResponse.of("Not found", ErrorCode.CURSOR_NOT_FOUND, e.getMessage())));

        // раньше MQException: Javalin берёт обработчик ближайшего класса. Сырой текст клиента MQ уже в логе
        app.exception(MqConnectionFactory.ConnectFailed.class, (e, ctx) -> json(ctx, HttpStatus.BAD_GATEWAY,
                new ErrorResponse("Queue manager unavailable", ErrorCode.QMGR_UNAVAILABLE, reasonName(e.reasonCode),
                        e.completionCode, e.reasonCode, e.explanation())));
        app.exception(MQException.class, (e, ctx) -> {
            mqError(ctx, e, statusFor(e.reasonCode), codeFor(e.reasonCode),
                    e.getCause() == null ? null : e.getCause().getMessage());
            log.warn("{} {}: {} (CC={} RC={})", ctx.method(), ctx.path(), reasonName(e.reasonCode),
                    e.completionCode, e.reasonCode);
        });
        app.exception(ResponderManager.QueueRejected.class, (e, ctx) -> mqError(ctx, e.mqException,
                statusFor(e.mqException.reasonCode), codeFor(e.mqException.reasonCode), e.getMessage()));
        app.exception(QueueDirectory.AdminCommandFailed.class, (e, ctx) -> {
            // командный сервер молчит — это сбой на стороне MQ, а не «не найдено»
            int rc = e.mqException.reasonCode;
            if (rc == MQConstants.MQRC_NO_MSG_AVAILABLE) {
                mqError(ctx, e.mqException, HttpStatus.BAD_GATEWAY, ErrorCode.COMMAND_SERVER_UNAVAILABLE, e.getMessage());
            } else {
                mqError(ctx, e.mqException, statusFor(rc), codeFor(rc), e.getMessage());
            }
            log.warn("{} {}: {}", ctx.method(), ctx.path(), e.getMessage());
        });

        // ответы самого Javalin: нет такого адреса, не тот метод, слишком большое тело — тоже JSON, как всё API
        app.exception(HttpResponseException.class, (e, ctx) -> {
            int status = e.getStatus();
            if (e instanceof MethodNotAllowedResponse) {
                String allowed = e.getDetails().getOrDefault("availableMethods",
                        e.getDetails().getOrDefault("Available methods", ""));
                if (!allowed.isEmpty()) ctx.header("Allow", allowed);
                json(ctx, HttpStatus.METHOD_NOT_ALLOWED, ErrorResponse.of("Method not allowed",
                        ErrorCode.METHOD_NOT_ALLOWED, ctx.method() + " is not supported on " + ctx.path()
                                + (allowed.isEmpty() ? "" : "; allowed: " + allowed)));
            } else if (status == 404) {
                json(ctx, HttpStatus.NOT_FOUND, ErrorResponse.of("Not found", ErrorCode.NOT_FOUND,
                        "No endpoint " + ctx.method() + " " + ctx.path() + "." + pathHint(ctx.path())
                                + " The operations are listed in /swagger and /openapi.json."));
            } else {
                ErrorCode code = status == 413 ? ErrorCode.MESSAGE_TOO_BIG
                        : status >= 500 ? ErrorCode.INTERNAL : ErrorCode.INVALID_PARAMETER;
                json(ctx, HttpStatus.forStatus(status), ErrorResponse.of(HttpStatus.forStatus(status).getMessage(),
                        code, e.getMessage()));
            }
        });

        // ввод-вывод при разборе/сборке сообщения — сбой сервиса, а не клиента
        app.exception(IOException.class, (e, ctx) -> {
            log.error("I/O error on {} {}", ctx.method(), ctx.path(), e);
            json(ctx, HttpStatus.INTERNAL_SERVER_ERROR, ErrorResponse.of("I/O error", ErrorCode.INTERNAL, e.toString()));
        });
        app.exception(Exception.class, (e, ctx) -> {
            log.error("Unhandled error on {} {}", ctx.method(), ctx.path(), e);
            json(ctx, HttpStatus.INTERNAL_SERVER_ERROR, ErrorResponse.of("Internal error", ErrorCode.INTERNAL, e.toString()));
        });
    }

    /** Первый сегмент пути с опечаткой (/queue/Q, /responder) — подсказка верного. */
    private static String pathHint(String path) {
        String[] parts = path.split("/", 3);
        if (parts.length < 2 || parts[1].isEmpty() || TOP_LEVEL.contains(parts[1])) return "";
        String closest = DidYouMean.closest(parts[1], TOP_LEVEL);
        return closest == null ? "" : " Did you mean /" + closest + (parts.length > 2 ? "/" + parts[2] : "") + "?";
    }

    /** Код MQ → машинный код ошибки; рядом с {@link #statusFor}, чтобы они не разошлись. */
    static ErrorCode codeFor(int reasonCode) {
        return switch (reasonCode) {
            case MQConstants.MQRC_UNKNOWN_OBJECT_NAME, MQConstants.MQRC_UNKNOWN_ALIAS_BASE_Q,
                    MQConstants.MQRC_UNKNOWN_REMOTE_Q_MGR -> ErrorCode.QUEUE_NOT_FOUND;
            case MQConstants.MQRC_NO_MSG_AVAILABLE -> ErrorCode.NO_MESSAGE;
            case MQConstants.MQRC_NOT_AUTHORIZED, MQConstants.MQRC_SECURITY_ERROR -> ErrorCode.MQ_NOT_AUTHORIZED;
            case MQConstants.MQRC_OBJECT_IN_USE, MQConstants.MQRC_GET_INHIBITED,
                    MQConstants.MQRC_PUT_INHIBITED -> ErrorCode.QUEUE_UNAVAILABLE;
            case MQConstants.MQRC_Q_FULL -> ErrorCode.QUEUE_FULL;
            default -> switch (statusFor(reasonCode).getCode()) {
                case 400 -> ErrorCode.MQ_REJECTED;
                case 413 -> ErrorCode.MESSAGE_TOO_BIG;
                case 502 -> ErrorCode.QMGR_UNAVAILABLE;
                default -> ErrorCode.MQ_ERROR;
            };
        };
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

    private static void mqError(Context ctx, MQException e, HttpStatus status, ErrorCode code, String cause) {
        json(ctx, status, new ErrorResponse("MQ error", code, reasonName(e.reasonCode), e.completionCode, e.reasonCode,
                cause));
    }

    private static void json(Context ctx, HttpStatus status, ErrorResponse body) {
        ctx.status(status);
        ctx.json(body);
    }
}
