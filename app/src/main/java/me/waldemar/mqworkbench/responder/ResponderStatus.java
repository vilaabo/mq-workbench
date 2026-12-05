package me.waldemar.mqworkbench.responder;

import me.waldemar.mqworkbench.mq.Messages;

import io.javalin.openapi.OpenApiDescription;

/**
 * Конфигурация респондера плюс живая статистика: то, что отдают эндпоинты /responders.
 * Поля конфигурации совпадают с ResponderConfig, поэтому статус можно отправить обратно в PUT как есть.
 */
public record ResponderStatus(
        String name,
        String requestQueue,
        String replyQueue,
        String wiremockUrl,
        String pathTemplate,
        String operationProperty,
        String correlation,
        int wiremockTimeoutSeconds,
        boolean useRequestReplyToQueue,

        @OpenApiDescription("STARTING → RUNNING. STUB_UNAVAILABLE — WireMock is unreachable, messages wait in the "
                + "queue. RECONNECTING — the MQ connection is down or the queue cannot be opened (see lastError). "
                + "STOPPING → STOPPED after DELETE")
        String state,

        @OpenApiDescription("Messages taken from the queue; a message retried after a failure counts once")
        long received,

        @OpenApiDescription("Replies put")
        long replied,

        @OpenApiDescription("Messages the stub chose not to answer (HTTP 204)")
        long silenced,

        @OpenApiDescription("Deliveries returned to the queue for another attempt (transient failure or "
                + "WireMock unreachable)")
        long retried,

        @OpenApiDescription("Messages dropped without a reply: stub non-2xx, no reply queue, or too many failed "
                + "attempts. Details are in the journal")
        long errors,

        String lastError,
        String lastActivityAt,
        String startedAt
) {}
