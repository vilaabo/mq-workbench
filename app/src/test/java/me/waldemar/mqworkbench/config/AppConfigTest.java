package me.waldemar.mqworkbench.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AppConfigTest {

    @TempDir
    Path dir;

    private static final String[] REQUIRED = {"--host=mq", "--port=1414", "--channel=CH", "--qmgr=QM1"};

    @Test
    void cliBeatsEnvBeatsDotEnv() throws IOException {
        Path dotenv = Files.writeString(dir.resolve(".env"), "API_TOKEN=from-dotenv\nAPI_PORT=7000\nMQ_USER=dot\n");
        AppConfig cfg = AppConfig.load(
                new String[]{"--host=mq", "--port=1414", "--channel=CH", "--qmgr=QM1", "--api-port=9000"},
                Map.of("API_TOKEN", "from-env", "API_PORT", "8000"),
                dotenv);
        assertEquals(9000, cfg.apiPort());
        assertEquals("from-env", cfg.apiToken());
        assertEquals("dot", cfg.user());
    }

    @Test
    void dotEnvValuesLoseSurroundingQuotes() throws IOException {
        Path dotenv = Files.writeString(dir.resolve(".env"),
                "API_TOKEN=\"quoted token\"\nMQ_PASSWORD='pa ss'\nMQ_USER=\"unbalanced\n");
        AppConfig cfg = AppConfig.load(REQUIRED, Map.of(), dotenv);
        assertEquals("quoted token", cfg.apiToken());
        assertEquals("pa ss", cfg.password());
        assertEquals("\"unbalanced", cfg.user());
    }

    @Test
    void tokenIsOptional() {
        AppConfig cfg = AppConfig.load(REQUIRED, Map.of(), dir.resolve("missing.env"));
        assertNull(cfg.apiToken());
        assertEquals(8080, cfg.apiPort());
    }

    @Test
    void toStringMasksSecrets() {
        AppConfig cfg = AppConfig.load(REQUIRED,
                Map.of("MQ_PASSWORD", "mq-secret", "API_TOKEN", "api-secret"), dir.resolve("missing.env"));
        String s = cfg.toString();
        assertFalse(s.contains("mq-secret"), s);
        assertFalse(s.contains("api-secret"), s);
        assertTrue(s.contains("host=mq"), s);
    }

    @Test
    void typosInOptionsAreReportedNotIgnored() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> AppConfig.load(
                new String[]{"--host=mq", "--port=1414", "--channel=CH", "--qmgr=QM1", "--api-prot=9090"},
                Map.of(), dir.resolve("missing.env")));
        assertTrue(e.getMessage().contains("--api-prot"), e.getMessage());
        assertThrows(IllegalArgumentException.class, () -> AppConfig.load(
                new String[]{"--host=mq", "--port=1414", "--channel=CH", "--qmgr=QM1", "localhost"},
                Map.of(), dir.resolve("missing.env")));
    }

    @Test
    void usageListsEveryOptionWithItsVariable() {
        String usage = AppConfig.usage();
        for (String option : new String[]{"--host", "MQ_HOST", "--port", "MQ_PORT", "--channel", "MQ_CHANNEL",
                "--qmgr", "MQ_QMGR", "--user", "MQ_USER", "--password", "MQ_PASSWORD", "--connect-timeout",
                "MQ_CONNECT_TIMEOUT", "--api-port", "API_PORT", "--api-token", "API_TOKEN", "--responders",
                "RESPONDERS_FILE", "--wiremock-url", "WIREMOCK_URL"}) {
            assertTrue(usage.contains(option), option);
        }
    }

    @Test
    void connectTimeoutHasADefaultAndIsChecked() {
        Path none = dir.resolve("missing.env");
        assertEquals(10, AppConfig.load(REQUIRED, Map.of(), none).connectTimeoutSeconds());
        assertEquals(3, AppConfig.load(REQUIRED, Map.of("MQ_CONNECT_TIMEOUT", "3"), none).connectTimeoutSeconds());
        String[] cli = {"--host=mq", "--port=1414", "--channel=CH", "--qmgr=QM1", "--connect-timeout=30"};
        assertEquals(30, AppConfig.load(cli, Map.of("MQ_CONNECT_TIMEOUT", "3"), none).connectTimeoutSeconds());
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> AppConfig.load(REQUIRED, Map.of("MQ_CONNECT_TIMEOUT", "0"), none));
        assertTrue(e.getMessage().contains("between 1 and 300"), e.getMessage());
    }

    @Test
    void wiremockUrlIsOptionalTrimmedAndChecked() {
        Path none = dir.resolve("missing.env");
        assertNull(AppConfig.load(REQUIRED, Map.of(), none).wiremockUrl());
        assertEquals("http://wiremock:8080", AppConfig.load(REQUIRED, Map.of("WIREMOCK_URL", " http://wiremock:8080/ "),
                none).wiremockUrl(), "trailing slashes go: the stub path is appended to it");
        String[] cli = {"--host=mq", "--port=1414", "--channel=CH", "--qmgr=QM1",
                "--wiremock-url=https://wm.example/base"};
        AppConfig fromCli = AppConfig.load(cli, Map.of("WIREMOCK_URL", "http://wiremock:8080"), none);
        assertEquals("https://wm.example/base", fromCli.wiremockUrl(), "the command line wins");
        assertTrue(fromCli.toString().contains("wiremockUrl=https://wm.example/base"), fromCli.toString());

        for (String bad : new String[]{"wiremock:8080", "ftp://wiremock", "http://", "http://bad host:8080"}) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> AppConfig.load(REQUIRED, Map.of("WIREMOCK_URL", bad), none), bad);
            assertEquals("--wiremock-url / WIREMOCK_URL must be a full http(s) URL with a host (for example "
                    + "http://wiremock:8080), got: " + bad, e.getMessage());
        }
    }

    @Test
    void missingRequiredSettingIsReported() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> AppConfig.load(new String[]{"--host=mq"}, Map.of(), dir.resolve("missing.env")));
        assertTrue(e.getMessage().contains("MQ_PORT"), e.getMessage());
    }
}
