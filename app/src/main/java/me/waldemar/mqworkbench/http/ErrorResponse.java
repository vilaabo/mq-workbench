package me.waldemar.mqworkbench.http;

import io.javalin.openapi.OpenApiDescription;

/** Тело любой ошибки API. */
public record ErrorResponse(
        @OpenApiDescription("Category: Bad request, Unauthorized, Forbidden, Not found, Conflict, MQ error, "
                + "RPC timeout, Internal error")
        String error,

        @OpenApiDescription("For MQ errors — the symbolic reason name (MQRC_UNKNOWN_OBJECT_NAME); "
                + "otherwise a human-readable explanation")
        String details,

        @OpenApiDescription("MQ completion code; null for errors that did not come from MQ")
        Integer mqCompletionCode,

        @OpenApiDescription("MQ reason code (2085 …); null for errors that did not come from MQ")
        Integer mqReasonCode,

        @OpenApiDescription("For MQ errors — what it means here and what to do, when the service knows")
        String cause
) {

    static ErrorResponse of(String error, String details) {
        return new ErrorResponse(error, details, null, null, null);
    }
}
