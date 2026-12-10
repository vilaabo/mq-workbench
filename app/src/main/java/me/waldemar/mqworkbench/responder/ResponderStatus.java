package me.waldemar.mqworkbench.responder;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.javalin.openapi.OpenApiDescription;
import io.javalin.openapi.OpenApiIgnore;
import me.waldemar.mqworkbench.mq.Messages;

import java.util.List;

/**
 * Конфигурация респондера плюс живая статистика: то, что отдают эндпоинты /responders.
 * Поля конфигурации совпадают с ResponderConfig, поэтому статус можно отправить обратно в PUT как есть.
 */
public record ResponderStatus(
        String name,
        String requestQueue,
        String replyQueue,

        @OpenApiDescription("The WireMock this responder calls: its own wiremockUrl, or the service's "
                + "WIREMOCK_URL when it has none")
        String wiremockUrl,
        String pathTemplate,
        String operationProperty,
        String correlation,
        int wiremockTimeoutSeconds,
        boolean useRequestReplyToQueue,
        String description,
        String owner,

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

        @OpenApiDescription("The last problem, in words; null when there was none")
        String lastError,

        @OpenApiDescription("When the last message arrived; null until the first one")
        String lastActivityAt,

        @OpenApiDescription("When this responder started")
        String startedAt,

        @OpenApiDescription("Only in the answer to PUT and POST, when there is something to check: the "
                + "queue could not be checked now, another responder listens on the same requestQueue, "
                + "WireMock did not answer. The responder is saved and started anyway")
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        List<String> warnings
) {

    /** Тот же статус с предупреждениями — для ответа на PUT/POST. */
    @OpenApiIgnore // метод, а не поле — в схему не входит
    public ResponderStatus withWarnings(List<String> newWarnings) {
        return new ResponderStatus(name, requestQueue, replyQueue, wiremockUrl, pathTemplate, operationProperty,
                correlation, wiremockTimeoutSeconds, useRequestReplyToQueue, description, owner, state, received,
                replied, silenced, retried, errors, lastError, lastActivityAt, startedAt, List.copyOf(newWarnings));
    }
}
