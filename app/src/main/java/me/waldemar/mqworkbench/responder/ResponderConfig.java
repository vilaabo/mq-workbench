package me.waldemar.mqworkbench.responder;

import io.javalin.openapi.OpenApiDescription;
import io.javalin.openapi.OpenApiExample;
import io.javalin.openapi.OpenApiIgnore;
import io.javalin.openapi.OpenApiRequired;

/**
 * Конфигурация респондера — фонового слушателя, который превращает WireMock в заглушку MQ-интеграции.
 * Null-поля заменяются дефолтами в {@link #normalized()}; кроме wiremockUrl: без него респондер следует
 * за WireMock сервиса (WIREMOCK_URL), и подставляется тот только в работающую копию —
 * {@link #withDefaultWiremockUrl(String)}, — а не в то, что хранится и пишется в файл.
 */
public record ResponderConfig(
        @OpenApiDescription("Unique responder name: latin letters, digits, '.', '_' and '-', up to 64 characters. "
                + "PUT takes it from the URL (if given here, it must match); the deprecated POST requires it")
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

        @OpenApiDescription("WireMock base URL, scheme and host required. Optional when the service runs with "
                + "WIREMOCK_URL (--wiremock-url): without it the responder calls the service's WireMock; set it "
                + "to override that (a second WireMock, local debugging)")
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
        Boolean useRequestReplyToQueue,

        @OpenApiDescription("Optional note for people: what this responder stands in for. Up to "
                + "500 characters")
        @OpenApiExample("Order service stub for the checkout tests")
        String description,

        @OpenApiDescription("Optional: who set it up and whom to ask before changing it. Up to 100 characters")
        @OpenApiExample("team-checkout")
        String owner
) {

    static final int MAX_DESCRIPTION = 500;
    static final int MAX_OWNER = 100;

    /** Без description и owner — как до их появления. */
    public ResponderConfig(String name, String requestQueue, String replyQueue, String wiremockUrl,
                           String pathTemplate, String operationProperty, String correlation,
                           Integer wiremockTimeoutSeconds, Boolean useRequestReplyToQueue) {
        this(name, requestQueue, replyQueue, wiremockUrl, pathTemplate, operationProperty, correlation,
                wiremockTimeoutSeconds, useRequestReplyToQueue, null, null);
    }

    public static final String CORRELATION_AUTO = "auto";
    public static final String CORRELATION_MSG_ID = "msgId";
    public static final String CORRELATION_CORR_ID = "corrId";

    /** Та же конфигурация под другим именем: в PUT имя берётся из URL. */
    @OpenApiIgnore // метод, а не поле конфигурации — в схему запроса не входит
    public ResponderConfig withName(String newName) {
        return new ResponderConfig(newName, requestQueue, replyQueue, wiremockUrl, pathTemplate, operationProperty,
                correlation, wiremockTimeoutSeconds, useRequestReplyToQueue, description, owner);
    }

    /**
     * Действующая конфигурация: без своего wiremockUrl — с WireMock сервиса (null — его нет).
     * Свой адрес всегда важнее.
     */
    @OpenApiIgnore // метод, а не поле конфигурации — в схему запроса не входит
    public ResponderConfig withDefaultWiremockUrl(String defaultWiremockUrl) {
        if (wiremockUrl != null || defaultWiremockUrl == null) return this;
        return new ResponderConfig(name, requestQueue, replyQueue, defaultWiremockUrl, pathTemplate,
                operationProperty, correlation, wiremockTimeoutSeconds, useRequestReplyToQueue, description, owner);
    }

    @OpenApiIgnore // метод, а не поле конфигурации — в схему запроса не входит
    public ResponderConfig normalized() {
        String path = pathTemplate == null || pathTemplate.isBlank() ? "/mq/{operation}" : pathTemplate.trim();
        if (!path.startsWith("/")) path = "/" + path;
        return new ResponderConfig(
                name,
                requestQueue,
                replyQueue,
                // пустая строка (поле очищено в Swagger UI) — то же, что «не задан»
                wiremockUrl == null || wiremockUrl.isBlank() ? null : wiremockUrl.trim().replaceAll("/+$", ""),
                path,
                operationProperty == null || operationProperty.isBlank() ? "operation" : operationProperty,
                canonicalCorrelation(correlation),
                wiremockTimeoutSeconds == null ? 10 : wiremockTimeoutSeconds,
                useRequestReplyToQueue == null || useRequestReplyToQueue,
                blankToNull(description),
                blankToNull(owner));
    }

    private static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s.trim();
    }

    /**
     * Бросает IllegalArgumentException с понятным текстом, если конфигурация неполна. Проверяется действующая
     * конфигурация, то есть уже с WireMock сервиса, если своего адреса нет.
     */
    @OpenApiIgnore // метод, а не поле конфигурации — в схему запроса не входит
    public void validate() {
        require(name, "name");
        // имя живёт в URL (/responders/{name}) — без пробелов, слэшей и символов, требующих кодирования
        if (!name.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")) {
            throw new IllegalArgumentException("name must be 1-64 characters: latin letters, digits, '.', '_' "
                    + "or '-', starting with a letter or digit; got: " + name);
        }
        require(requestQueue, "requestQueue");
        if (wiremockUrl == null || wiremockUrl.isBlank()) {
            throw new IllegalArgumentException("Missing wiremockUrl: set it in the responder or start the service "
                    + "with WIREMOCK_URL (--wiremock-url)");
        }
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
        validatePathTemplate();
        if (!CORRELATION_AUTO.equalsIgnoreCase(correlation)
                && !CORRELATION_MSG_ID.equalsIgnoreCase(correlation)
                && !CORRELATION_CORR_ID.equalsIgnoreCase(correlation)) {
            throw new IllegalArgumentException("correlation must be auto, msgId or corrId, got: " + correlation);
        }
        if (wiremockTimeoutSeconds != null && (wiremockTimeoutSeconds < 1 || wiremockTimeoutSeconds > 120)) {
            throw new IllegalArgumentException("wiremockTimeoutSeconds must be between 1 and 120, got: "
                    + wiremockTimeoutSeconds);
        }
        if (description != null && description.length() > MAX_DESCRIPTION) {
            throw new IllegalArgumentException("description: at most " + MAX_DESCRIPTION + " characters, got "
                    + description.length());
        }
        if (owner != null && owner.length() > MAX_OWNER) {
            throw new IllegalArgumentException("owner: at most " + MAX_OWNER + " characters, got " + owner.length());
        }
        if ((replyQueue == null || replyQueue.isBlank()) && Boolean.FALSE.equals(useRequestReplyToQueue)) {
            throw new IllegalArgumentException("Set replyQueue, or leave useRequestReplyToQueue at true so the "
                    + "reply queue can be taken from the request's MQMD ReplyToQ");
        }
    }

    /**
     * Шаблон проверяется сразу: иначе ошибка всплыла бы только на первом сообщении, и каждое сообщение
     * после трёх «временных» сбоев выбрасывалось бы из очереди без ответа, а стаб так и не вызывался бы.
     */
    @OpenApiIgnore // метод, а не поле конфигурации — в схему запроса не входит
    private void validatePathTemplate() {
        if (pathTemplate == null) return; // normalized() подставляет дефолт
        String sample = pathTemplate.replace("{operation}", "x").replace("{queue}", "x");
        if (sample.contains("{") || sample.contains("}")) {
            throw new IllegalArgumentException("pathTemplate supports only the {operation} and {queue} "
                    + "placeholders (case-sensitive), got: " + pathTemplate);
        }
        try {
            java.net.URI.create(wiremockUrl + sample);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("pathTemplate does not make a valid URL path "
                    + "(spaces and '%' must be percent-encoded), got: " + pathTemplate);
        }
    }

    /**
     * MSGID → msgId: регистр не важен, но хранится одна форма — иначе повторный PUT с тем же значением
     * в другом регистре считался бы новой конфигурацией и перезапускал бы респондер (журнал стёрся бы).
     */
    private static String canonicalCorrelation(String c) {
        if (c == null || c.isBlank()) return CORRELATION_AUTO;
        for (String known : new String[]{CORRELATION_AUTO, CORRELATION_MSG_ID, CORRELATION_CORR_ID}) {
            if (known.equalsIgnoreCase(c.trim())) return known;
        }
        return c; // validate() объяснит, что допустимо
    }

    private static void require(String v, String field) {
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException("Missing required responder field: " + field);
        }
    }
}
