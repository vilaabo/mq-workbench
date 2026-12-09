package me.waldemar.mqworkbench.http;

import io.javalin.openapi.OpenApiDescription;

/** Тело любой ошибки API. */
public record ErrorResponse(
        @OpenApiDescription("Category for people: Bad request, Unauthorized, Forbidden, Not found, Method not "
                + "allowed, Conflict, MQ error, Queue manager unavailable, RPC timeout, Internal error")
        String error,

        @OpenApiDescription("Stable code for scripts — check it instead of the text. INVALID_PARAMETER, "
                + "UNKNOWN_PARAMETER (a query parameter, X-MQ header or body field the operation does not know; "
                + "the text suggests the right name), MQ_REJECTED (MQ refused the request for this object or "
                + "message: see mqReasonCode), UNAUTHORIZED, CROSS_ORIGIN_REJECTED, MQ_NOT_AUTHORIZED (the "
                + "service's MQ user lacks authority), NOT_FOUND (no such endpoint), QUEUE_NOT_FOUND, NO_MESSAGE, "
                + "CURSOR_NOT_FOUND (the 'after' message is gone: browse again from the start), "
                + "RESPONDER_NOT_FOUND, METHOD_NOT_ALLOWED (see the Allow header), RESPONDER_EXISTS (409, or 412 for "
                + "If-None-Match: *), "
                + "RESPONDER_STOPPING (repeat in a few seconds), QUEUE_UNAVAILABLE (open exclusively, or get/put "
                + "inhibited), QUEUE_FULL, MESSAGE_TOO_BIG, MQ_ERROR, INTERNAL, QMGR_UNAVAILABLE, "
                + "COMMAND_SERVER_UNAVAILABLE, RPC_TIMEOUT. New codes may be added.")
        ErrorCode code,

        @OpenApiDescription("For MQ errors — the symbolic reason name (MQRC_UNKNOWN_OBJECT_NAME); "
                + "otherwise a human-readable explanation")
        String details,

        @OpenApiDescription("MQ completion code; null for errors that did not come from MQ")
        Integer mqCompletionCode,

        @OpenApiDescription("MQ reason code (2085 …); null for errors that did not come from MQ")
        Integer mqReasonCode,

        @OpenApiDescription("What it means here and what to do, when the service knows")
        String cause
) {

    static ErrorResponse of(String error, ErrorCode code, String details) {
        return new ErrorResponse(error, code, details, null, null, null);
    }
}
