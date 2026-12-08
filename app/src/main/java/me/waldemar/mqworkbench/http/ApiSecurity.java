package me.waldemar.mqworkbench.http;

import io.javalin.http.Context;
import io.javalin.security.RouteRole;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Locale;
import java.util.Set;

/**
 * Доступ к HTTP API. Всё закрыто по умолчанию; открыты только маршруты с ролью {@link Access#PUBLIC}
 * (/health/*, Swagger UI, спецификация) — так новый эндпоинт не окажется открытым по забывчивости.
 *
 * С токеном (API_TOKEN) каждый закрытый запрос обязан нести {@code Authorization: Bearer <token>}.
 * Без токена (локальный запуск) отсекаются браузерные запросы с чужих сайтов, меняющие состояние:
 * иначе любая открытая в браузере страница могла бы положить сообщение или создать респондер,
 * пересылающий сообщения на свой URL (CSRF). curl, Postman и тестовый код заголовок Origin не шлют
 * и проверку не замечают.
 */
final class ApiSecurity {

    private static final Logger log = LoggerFactory.getLogger(ApiSecurity.class);

    static final String SCHEME_NAME = "bearerAuth";

    private static final Set<String> SAFE_METHODS = Set.of("GET", "HEAD", "OPTIONS");

    enum Access implements RouteRole {
        /** Открыт без токена. */
        PUBLIC
    }

    /** 401: токена нет или он неверный. */
    static class Unauthorized extends RuntimeException {
        Unauthorized(String message) {
            super(message);
        }
    }

    /** 403: межсайтовый браузерный запрос в режиме без токена. */
    static class CrossOriginRejected extends RuntimeException {
        CrossOriginRejected(String message) {
            super(message);
        }
    }

    /** SHA-256 токена: сравнение дайджестов фиксированной длины не выдаёт длину токена по времени. */
    private final byte[] tokenDigest;

    ApiSecurity(String token) {
        this.tokenDigest = token == null || token.isBlank() ? null : sha256(token.trim());
    }

    boolean tokenRequired() {
        return tokenDigest != null;
    }

    /** beforeMatched-обработчик: срабатывает только для существующих маршрутов. */
    void check(Context ctx) {
        if (ctx.routeRoles().contains(Access.PUBLIC)) return;
        if (tokenRequired()) {
            String problem = tokenProblem(ctx.header("Authorization"));
            if (problem != null) {
                log.warn("401 {} {} from {}: {}", ctx.method(), ctx.path(), ctx.ip(), problem);
                throw new Unauthorized(problem);
            }
        } else {
            String problem = crossOriginProblem(ctx.method().name(), ctx.header("Origin"),
                    ctx.header("Sec-Fetch-Site"), ctx.header("Host"), ctx.header("X-Forwarded-Host"));
            if (problem != null) {
                log.warn("403 {} {} from {}: {}", ctx.method(), ctx.path(), ctx.ip(), problem);
                throw new CrossOriginRejected(problem);
            }
        }
    }

    /** null — токен верный; иначе текст для клиента (без самого токена). */
    String tokenProblem(String authorization) {
        if (authorization == null || authorization.isBlank()) {
            return "Missing Authorization header; send 'Authorization: Bearer <API_TOKEN>' "
                    + "(in Swagger UI: the Authorize button)";
        }
        String a = authorization.trim();
        if (!a.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return "Authorization must use the Bearer scheme: 'Authorization: Bearer <API_TOKEN>'";
        }
        String token = a.substring(7).trim();
        if (MessageDigest.isEqual(tokenDigest, sha256(token))) return null;
        // Swagger UI сам дописывает «Bearer»: вставленное «Bearer abc» уходит как «Bearer Bearer abc»
        if (token.regionMatches(true, 0, "Bearer ", 0, 7)
                && MessageDigest.isEqual(tokenDigest, sha256(token.substring(7).trim()))) {
            return "Invalid API token: it starts with the word Bearer twice. Paste only the token "
                    + "(in Swagger UI's Authorize too: it adds 'Bearer ' itself)";
        }
        return "Invalid API token";
    }

    /**
     * null — запрос допустим. Проверяются только меняющие состояние методы: чтение с чужого сайта
     * браузер всё равно не отдаст странице, а GET по ссылке из вики или чата должен работать.
     */
    static String crossOriginProblem(String method, String origin, String secFetchSite,
                                     String host, String forwardedHost) {
        if (SAFE_METHODS.contains(method.toUpperCase(Locale.ROOT))) return null;

        if (secFetchSite != null) {
            String site = secFetchSite.trim().toLowerCase(Locale.ROOT);
            if (!site.equals("same-origin") && !site.equals("none")) {
                return "Cross-site browser request rejected (Sec-Fetch-Site: " + secFetchSite + "). "
                        + "Without API_TOKEN only same-origin pages such as /swagger may change state; "
                        + "set API_TOKEN to serve other clients";
            }
        }
        if (origin != null) {
            String originAuthority = authorityOf(origin);
            if (originAuthority == null
                    || !(originAuthority.equalsIgnoreCase(trimToEmpty(host))
                    || originAuthority.equalsIgnoreCase(firstValue(forwardedHost)))) {
                return "Cross-origin browser request rejected: Origin " + origin + " does not match host "
                        + host + ". Without API_TOKEN only same-origin pages such as /swagger may change "
                        + "state; set API_TOKEN to serve other clients";
            }
        }
        return null;
    }

    /** host[:port] из Origin; null для "null" (sandbox, file://) и мусора. */
    private static String authorityOf(String origin) {
        try {
            URI uri = URI.create(origin.trim());
            if (uri.getScheme() == null || uri.getHost() == null) return null;
            return uri.getPort() >= 0 ? uri.getHost() + ":" + uri.getPort() : uri.getHost();
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static String firstValue(String header) {
        if (header == null) return "";
        int comma = header.indexOf(',');
        return (comma >= 0 ? header.substring(0, comma) : header).trim();
    }

    private static String trimToEmpty(String s) {
        return s == null ? "" : s.trim();
    }

    private static byte[] sha256(String s) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is always available", e);
        }
    }
}
