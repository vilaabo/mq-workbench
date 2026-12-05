package me.waldemar.mqworkbench.responder;

import io.javalin.openapi.OpenApiDescription;
import io.javalin.openapi.OpenApiExample;
import io.javalin.openapi.OpenApiIgnore;
import io.javalin.openapi.OpenApiRequired;

/**
 * Конфигурация респондера — фонового слушателя, который превращает WireMock в заглушку MQ-интеграции.
 * Null-поля заменяются дефолтами в {@link #normalized()}.
 */
public record ResponderConfig(
        @OpenApiRequired
        @OpenApiDescription("Unique responder name; also its identifier in the /responders URL. "
                + "Latin letters, digits, '.', '_' and '-', up to 64 characters. Optional in PUT, "
                + "where the name comes from the URL")
        @OpenApiExample("orders-stub")
        String name,

        @OpenApiRequired
        @OpenApiDescription("Queue the responder listens on")
        @OpenApiExample("APP.REQUEST.Q")
        String requestQueue,

        @OpenApiDescription("Reply queue used when the request carries no MQMD ReplyToQ "
                + "(or when useRequestReplyToQueue is false)")
        @OpenApiExample("APP.REPLY.Q")
        String replyQueue,

        @OpenApiRequired
        @OpenApiDescription("WireMock base URL, scheme and host required")
        @OpenApiExample("http://localhost:8888")
        String wiremockUrl,

        @OpenApiDescription("Stub path; {operation} is replaced with the operation property value and "
                + "{queue} with requestQueue. Default /mq/{operation}")
        @OpenApiExample("/mq/{operation}")
        String pathTemplate,

        @OpenApiDescription("RFH2 property that selects the stub. Default 'operation'")
        @OpenApiExample("operation")
        String operationProperty,

        @OpenApiDescription("auto (default; honors the request's MQMD Report flags, like MQReply in IIB/ACE), "
                + "msgId (reply CorrelId = request MsgId) or corrId (passthrough)")
        @OpenApiExample("auto")
        String correlation,

        @OpenApiDescription("HTTP timeout for the stub call, 1..120 seconds. Default 10")
        @OpenApiExample("10")
        Integer wiremockTimeoutSeconds,

        @OpenApiDescription("Prefer the request's MQMD ReplyToQ over replyQueue. Default true")
        Boolean useRequestReplyToQueue
) {

    public static final String CORRELATION_AUTO = "auto";
    public static final String CORRELATION_MSG_ID = "msgId";
    public static final String CORRELATION_CORR_ID = "corrId";

    /** Та же конфигурация под другим именем: в PUT имя берётся из URL. */
    @OpenApiIgnore // метод, а не поле конфигурации — в схему запроса не входит
    public ResponderConfig withName(String newName) {
        return new ResponderConfig(newName, requestQueue, replyQueue, wiremockUrl, pathTemplate, operationProperty,
                correlation, wiremockTimeoutSeconds, useRequestReplyToQueue);
    }

    @OpenApiIgnore // метод, а не поле конфигурации — в схему запроса не входит
    public ResponderConfig normalized() {
        String path = pathTemplate == null || pathTemplate.isBlank() ? "/mq/{operation}" : pathTemplate.trim();
        if (!path.startsWith("/")) path = "/" + path;
        return new ResponderConfig(
                name,
                requestQueue,
                replyQueue,
                wiremockUrl == null ? null : wiremockUrl.trim().replaceAll("/+$", ""),
                path,
                operationProperty == null || operationProperty.isBlank() ? "operation" : operationProperty,
                correlation == null || correlation.isBlank() ? CORRELATION_AUTO : correlation,
                wiremockTimeoutSeconds == null ? 10 : wiremockTimeoutSeconds,
                useRequestReplyToQueue == null || useRequestReplyToQueue);
    }

    /** Бросает IllegalArgumentException с понятным текстом, если конфигурация неполна. */
    @OpenApiIgnore // метод, а не поле конфигурации — в схему запроса не входит
    public void validate() {
        require(name, "name");
        // имя живёт в URL (/responders/{name}) — без пробелов, слэшей и символов, требующих кодирования
        if (!name.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")) {
            throw new IllegalArgumentException("name must be 1-64 characters: latin letters, digits, '.', '_' "
                    + "or '-', starting with a letter or digit; got: " + name);
        }
        require(requestQueue, "requestQueue");
        require(wiremockUrl, "wiremockUrl");
        try {
            java.net.URI uri = java.net.URI.create(wiremockUrl);
            String scheme = uri.getScheme();
            if (scheme == null || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))
                    || uri.getHost() == null) {
                throw new IllegalArgumentException("wiremockUrl must be a full http(s) URL with a host "
                        + "(for example http://wiremock:8080), got: " + wiremockUrl);
            }
        } catch (IllegalArgumentException e) {
            if (e.getMessage() != null && e.getMessage().startsWith("wiremockUrl")) throw e;
            throw new IllegalArgumentException("wiremockUrl is not a valid URL: " + wiremockUrl);
        }
        if (!CORRELATION_AUTO.equalsIgnoreCase(correlation)
                && !CORRELATION_MSG_ID.equalsIgnoreCase(correlation)
                && !CORRELATION_CORR_ID.equalsIgnoreCase(correlation)) {
            throw new IllegalArgumentException("correlation must be auto, msgId or corrId, got: " + correlation);
        }
        if (wiremockTimeoutSeconds != null && (wiremockTimeoutSeconds < 1 || wiremockTimeoutSeconds > 120)) {
            throw new IllegalArgumentException("wiremockTimeoutSeconds must be between 1 and 120, got: "
                    + wiremockTimeoutSeconds);
        }
        if ((replyQueue == null || replyQueue.isBlank()) && Boolean.FALSE.equals(useRequestReplyToQueue)) {
            throw new IllegalArgumentException("Set replyQueue, or leave useRequestReplyToQueue at true so the "
                    + "reply queue can be taken from the request's MQMD ReplyToQ");
        }
    }

    private static void require(String v, String field) {
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException("Missing required responder field: " + field);
        }
    }
}
