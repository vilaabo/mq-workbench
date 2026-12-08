package me.waldemar.mqworkbench.http;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ApiSecurityTest {

    private final ApiSecurity withToken = new ApiSecurity("s3cret-team-token");

    @Test
    void tokenIsOptional() {
        assertFalse(new ApiSecurity(null).tokenRequired());
        assertFalse(new ApiSecurity("  ").tokenRequired());
        assertTrue(withToken.tokenRequired());
    }

    @Test
    void acceptsCorrectBearerToken() {
        assertNull(withToken.tokenProblem("Bearer s3cret-team-token"));
        assertNull(withToken.tokenProblem("bearer s3cret-team-token"), "scheme is case-insensitive");
        assertNull(withToken.tokenProblem("  Bearer   s3cret-team-token  "));
    }

    @Test
    void rejectsMissingWrongOrNonBearerToken() {
        assertNotNull(withToken.tokenProblem(null));
        assertNotNull(withToken.tokenProblem(""));
        assertNotNull(withToken.tokenProblem("Bearer wrong"));
        assertNotNull(withToken.tokenProblem("Bearer s3cret-team-token-and-more"));
        assertNotNull(withToken.tokenProblem("Basic czNjcmV0LXRlYW0tdG9rZW4="));
        assertNotNull(withToken.tokenProblem("s3cret-team-token"));
        // токен вставлен в Swagger UI вместе со словом Bearer
        String twice = withToken.tokenProblem("Bearer Bearer s3cret-team-token");
        assertTrue(twice.contains("Bearer twice") && !twice.contains("s3cret"), twice);
        assertEquals("Invalid API token", withToken.tokenProblem("Bearer Bearer wrong"),
                "the hint only when the rest is the right token");
    }

    @Test
    void problemTextNeverEchoesTheToken() {
        String problem = withToken.tokenProblem("Bearer s3cret-team-tokeX");
        assertFalse(problem.contains("s3cret"), problem);
    }

    @Test
    void readsAreNeverBlockedByOrigin() {
        assertNull(ApiSecurity.crossOriginProblem("GET", "https://evil.example", "cross-site",
                "stand:8080", null));
    }

    @Test
    void nonBrowserClientsPass() {
        // curl, Postman, тестовый код: ни Origin, ни Sec-Fetch-Site
        assertNull(ApiSecurity.crossOriginProblem("DELETE", null, null, "stand:8080", null));
    }

    @Test
    void sameOriginBrowserRequestsPass() {
        assertNull(ApiSecurity.crossOriginProblem("POST", "http://stand:8080", "same-origin", "stand:8080", null));
        assertNull(ApiSecurity.crossOriginProblem("POST", "http://STAND:8080", null, "stand:8080", null));
        // TLS-прокси перед сервисом: порт по умолчанию нет ни в Origin, ни в Host
        assertNull(ApiSecurity.crossOriginProblem("POST", "https://mqwb.team", null, "mqwb.team", null));
        // прокси переписал Host, но передал исходный в X-Forwarded-Host
        assertNull(ApiSecurity.crossOriginProblem("POST", "https://mqwb.team", null, "10.0.0.5:8080",
                "mqwb.team, proxy2"));
    }

    @Test
    void crossSiteStateChangesAreRejected() {
        assertNotNull(ApiSecurity.crossOriginProblem("POST", "https://evil.example", null, "stand:8080", null));
        assertNotNull(ApiSecurity.crossOriginProblem("DELETE", "http://stand:9999", null, "stand:8080", null));
        assertNotNull(ApiSecurity.crossOriginProblem("POST", "null", null, "stand:8080", null));
        assertNotNull(ApiSecurity.crossOriginProblem("POST", null, "cross-site", "stand:8080", null));
        assertNotNull(ApiSecurity.crossOriginProblem("POST", null, "same-site", "stand:8080", null));
    }
}
