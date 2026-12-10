package me.waldemar.mqworkbench.config;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Конфигурация подключения. Приоритет источников: CLI-аргументы > переменные окружения > .env в текущей директории.
 */
public record AppConfig(
        String host,
        int port,
        String channel,
        String qmgr,
        String user,
        String password,
        int apiPort,
        String respondersFile,
        /** Токен доступа к HTTP API (Authorization: Bearer ...); null — авторизация выключена. */
        String apiToken,
        /**
         * Сколько секунд ждать TCP-подключения к менеджеру очередей. Без этого недоступный адрес (файрвол
         * молча отбрасывает пакеты) держит вызов API больше двух минут — столько ждёт TCP самой ОС.
         */
        int connectTimeoutSeconds,
        /**
         * WireMock стенда (без слэша в конце): его вызывают респондеры без своего wiremockUrl; null — у каждого
         * респондера свой.
         */
        String wiremockUrl
) {

    /** Справка для --help и для ошибки в настройках: все настройки, их переменные окружения и умолчания. */
    public static String usage() {
        return """
                Usage: java -jar mq-workbench.jar --host=HOST --port=PORT --channel=CHANNEL --qmgr=QMGR [options]

                Queue manager (required):
                  --host             MQ_HOST              listener host
                  --port             MQ_PORT              listener port, e.g. 1414
                  --channel          MQ_CHANNEL           server-connection channel, e.g. DEV.APP.SVRCONN
                  --qmgr             MQ_QMGR              queue manager name
                Optional:
                  --user             MQ_USER              MQ user; enables MQCSP authentication
                  --password         MQ_PASSWORD          its password
                  --connect-timeout  MQ_CONNECT_TIMEOUT   seconds to wait for the queue manager (default 10)
                  --api-port         API_PORT             HTTP port (default 8080)
                  --api-token        API_TOKEN            require "Authorization: Bearer <token>"; set it on shared hosts
                  --responders       RESPONDERS_FILE      JSON file that keeps responders across restarts
                  --wiremock-url     WIREMOCK_URL         WireMock of the stand; responders without wiremockUrl call it

                Every option can also come from its environment variable or from a .env file in the working
                directory; the command line wins over the environment, the environment over .env.
                Swagger UI: http://localhost:<api-port>/swagger
                """;
    }

    public static final int DEFAULT_CONNECT_TIMEOUT_SECONDS = 10;

    /** Без таймаута подключения — значение по умолчанию (тесты и прежние вызовы). */
    public AppConfig(String host, int port, String channel, String qmgr, String user, String password, int apiPort,
                     String respondersFile, String apiToken) {
        this(host, port, channel, qmgr, user, password, apiPort, respondersFile, apiToken,
                DEFAULT_CONNECT_TIMEOUT_SECONDS);
    }

    /** Без WireMock стенда — у каждого респондера свой wiremockUrl (тесты и прежние вызовы). */
    public AppConfig(String host, int port, String channel, String qmgr, String user, String password, int apiPort,
                     String respondersFile, String apiToken, int connectTimeoutSeconds) {
        this(host, port, channel, qmgr, user, password, apiPort, respondersFile, apiToken, connectTimeoutSeconds,
                null);
    }

    public static AppConfig load(String[] args) {
        return load(args, System.getenv(), Path.of(".env"));
    }

    /** Вариант с явными источниками — для тестов. */
    static AppConfig load(String[] args, Map<String, String> environment, Path dotenv) {
        CliArgs cli = new CliArgs(args);
        cli.rejectUnknown(Set.of("host", "port", "channel", "qmgr", "user", "password", "api-port",
                "responders", "api-token", "connect-timeout", "wiremock-url"));
        Map<String, String> env = new HashMap<>(environment);
        loadDotEnv(env, dotenv);

        String host = pick(cli, "host", env, "MQ_HOST");
        String portStr = pick(cli, "port", env, "MQ_PORT");
        String channel = pick(cli, "channel", env, "MQ_CHANNEL");
        String qmgr = pick(cli, "qmgr", env, "MQ_QMGR");
        String user = pick(cli, "user", env, "MQ_USER");
        String password = pick(cli, "password", env, "MQ_PASSWORD");
        String apiPortStr = pick(cli, "api-port", env, "API_PORT");
        String respondersFile = pick(cli, "responders", env, "RESPONDERS_FILE");
        String apiToken = pick(cli, "api-token", env, "API_TOKEN");
        String connectTimeoutStr = pick(cli, "connect-timeout", env, "MQ_CONNECT_TIMEOUT");
        String wiremockUrl = pick(cli, "wiremock-url", env, "WIREMOCK_URL");

        require(host, "--host / MQ_HOST");
        require(portStr, "--port / MQ_PORT");
        require(channel, "--channel / MQ_CHANNEL");
        require(qmgr, "--qmgr / MQ_QMGR");

        return new AppConfig(
                host,
                parseInt(portStr, "--port / MQ_PORT"),
                channel,
                qmgr,
                user,
                password,
                apiPortStr == null ? 8080 : parseInt(apiPortStr, "--api-port / API_PORT"),
                respondersFile,
                apiToken == null ? null : apiToken.trim(),
                connectTimeoutStr == null ? DEFAULT_CONNECT_TIMEOUT_SECONDS
                        : parseInt(connectTimeoutStr, "--connect-timeout / MQ_CONNECT_TIMEOUT", 1, 300),
                wiremockUrl == null ? null : parseUrl(wiremockUrl, "--wiremock-url / WIREMOCK_URL"));
    }

    /** Секреты не должны попадать в логи, даже если кто-то залогирует конфиг целиком. */
    @Override
    public String toString() {
        return "AppConfig[host=" + host + ", port=" + port + ", channel=" + channel + ", qmgr=" + qmgr
                + ", user=" + user + ", password=" + mask(password) + ", apiPort=" + apiPort
                + ", respondersFile=" + respondersFile + ", apiToken=" + mask(apiToken)
                + ", connectTimeoutSeconds=" + connectTimeoutSeconds + ", wiremockUrl=" + wiremockUrl + "]";
    }

    private static String mask(String secret) {
        return secret == null ? null : "***";
    }

    /** .env дополняет окружение, но не перекрывает его. */
    private static void loadDotEnv(Map<String, String> env, Path dotenv) {
        if (!Files.isRegularFile(dotenv)) return;
        try {
            for (String line : Files.readAllLines(dotenv, StandardCharsets.UTF_8)) {
                String t = line.trim();
                if (t.isEmpty() || t.startsWith("#")) continue;
                int eq = t.indexOf('=');
                if (eq <= 0) continue;
                env.putIfAbsent(t.substring(0, eq).trim(), unquote(t.substring(eq + 1).trim()));
            }
        } catch (IOException e) {
            System.err.println("Cannot read .env: " + e.getMessage());
        }
    }

    /** KEY="value" и KEY='value' — как в docker compose и shell: кавычки не входят в значение. */
    private static String unquote(String v) {
        if (v.length() >= 2) {
            char first = v.charAt(0);
            char last = v.charAt(v.length() - 1);
            if ((first == '"' || first == '\'') && first == last) return v.substring(1, v.length() - 1);
        }
        return v;
    }

    private static String pick(CliArgs cli, String cliKey, Map<String, String> env, String envKey) {
        String v = cli.optional(cliKey);
        if (v != null && !v.isBlank()) return v;
        v = env.get(envKey);
        return v == null || v.isBlank() ? null : v;
    }

    private static void require(String value, String name) {
        if (value == null) {
            throw new IllegalArgumentException("Missing required setting: " + name);
        }
    }

    /**
     * Та же проверка, что у wiremockUrl респондера: опечатка в адресе должна остановить старт, а не всплыть
     * ошибкой каждого респондера. Слэши в конце убираются — к адресу дописывается путь стаба.
     */
    private static String parseUrl(String value, String name) {
        String url = value.trim().replaceAll("/+$", "");
        try {
            java.net.URI uri = java.net.URI.create(url);
            String scheme = uri.getScheme();
            if (scheme != null && (scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))
                    && uri.getHost() != null) {
                return url;
            }
        } catch (IllegalArgumentException e) {
            // ниже — то же сообщение, что и для адреса без схемы или хоста
        }
        throw new IllegalArgumentException(name + " must be a full http(s) URL with a host "
                + "(for example http://wiremock:8080), got: " + value);
    }

    private static int parseInt(String value, String name, int min, int max) {
        int v = parseInt(value, name);
        if (v < min || v > max) {
            throw new IllegalArgumentException(name + " must be between " + min + " and " + max + ", got: " + v);
        }
        return v;
    }

    private static int parseInt(String value, String name) {
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a number, got: " + value);
        }
    }
}
