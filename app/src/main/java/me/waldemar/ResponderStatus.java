package me.waldemar;

/** Конфигурация респондера плюс живая статистика: то, что отдают эндпоинты /responders. */
public record ResponderStatus(
        String name,
        String requestQueue,
        String replyQueue,
        String wiremockUrl,
        String pathTemplate,
        String operationProperty,
        String correlation,
        boolean useRequestReplyToQueue,
        /** STARTING → RUNNING; RECONNECTING при обрыве соединения с queue manager; STOPPED после удаления. */
        String state,
        long received,
        long replied,
        long silenced,
        long errors,
        String lastError,
        String lastActivityAt,
        String startedAt
) {}
