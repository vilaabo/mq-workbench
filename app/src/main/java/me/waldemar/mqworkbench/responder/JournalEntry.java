package me.waldemar.mqworkbench.responder;

import io.javalin.openapi.OpenApiDescription;

import java.util.Map;

/** Одна доставка сообщения респондеру: что пришло, что ответил стаб, куда ушёл ответ и чем всё кончилось. */
public record JournalEntry(
        @OpenApiDescription("Number of the entry, growing over the responder's life: a gap means older "
                + "entries left the journal (it keeps the last 200) or were cleared by reset")
        long seq,

        @OpenApiDescription("When the delivery was processed")
        String at,

        @OpenApiDescription("REPLIED — reply put; SILENCED — the stub answered 204, no reply; "
                + "STUB_ERROR — the stub answered non-2xx or an unusable response, message dropped; "
                + "NO_REPLY_QUEUE — no ReplyToQ and no replyQueue, message dropped; "
                + "RETRYING — transient failure, message returned to the queue for another attempt; "
                + "STUB_UNAVAILABLE — WireMock unreachable, message returned to the queue until it is back; "
                + "GAVE_UP — dropped after the last allowed attempt; "
                + "RETURNED_TO_QUEUE — the responder stopped or lost its MQ connection mid-processing")
        DeliveryOutcome outcome,

        @OpenApiDescription("Attempt number for this message (1 = first delivery)")
        int attempt,

        @OpenApiDescription("Value of the operation property; selects the stub")
        String operation,

        JournalRequest request,

        @OpenApiDescription("The WireMock call; null when no call was made")
        JournalStubCall stub,

        @OpenApiDescription("The reply that was put; null when no reply was sent")
        JournalReply reply,

        @OpenApiDescription("What went wrong, for every outcome except REPLIED and SILENCED")
        String error
) {

    public enum DeliveryOutcome {
        REPLIED, SILENCED, STUB_ERROR, NO_REPLY_QUEUE, RETRYING, STUB_UNAVAILABLE, GAVE_UP, RETURNED_TO_QUEUE
    }

    public record JournalRequest(
            String messageId,
            String correlationId,
            String messageType,
            String replyToQueue,
            String replyToQueueManager,
            Map<String, String> properties,
            int bodyLength,
            @OpenApiDescription("First 2000 characters of a text body; null for binary bodies")
            String bodyPreview) {}

    public record JournalStubCall(
            String url,
            @OpenApiDescription("HTTP status; null when the call failed before a response")
            Integer status,
            long durationMs,
            @OpenApiDescription("First 2000 characters of the response body. On 404 WireMock puts its "
                    + "near-miss report here — the closest stub and what did not match")
            String bodyPreview) {}

    public record JournalReply(
            String queue,
            String queueManager,
            String messageId,
            String correlationId,
            String messageType,
            @OpenApiDescription("Properties the stub set on the reply (X-MQ-Usr-*, X-MQ-Prop-*, X-MQ-Properties)")
            Map<String, String> properties,
            int bodyLength,
            @OpenApiDescription("First 2000 characters of the reply body; null for binary bodies")
            String bodyPreview) {}
}
