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
        String apiToken
) {

    public static AppConfig load(String[] args) {
        return load(args, System.getenv(), Path.of(".env"));
    }

    /** Вариант с явными источниками — для тестов. */
    static AppConfig load(String[] args, Map<String, String> environment, Path dotenv) {
        CliArgs cli = new CliArgs(args);
        cli.rejectUnknown(Set.of("host", "port", "channel", "qmgr", "user", "password", "api-port",
                "responders", "api-token"));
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
                apiToken == null ? null : apiToken.trim());
    }

    /** Секреты не должны попадать в логи, даже если кто-то залогирует конфиг целиком. */
    @Override
    public String toString() {
        return "AppConfig[host=" + host + ", port=" + port + ", channel=" + channel + ", qmgr=" + qmgr
                + ", user=" + user + ", password=" + mask(password) + ", apiPort=" + apiPort
                + ", respondersFile=" + respondersFile + ", apiToken=" + mask(apiToken) + "]";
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

    private static int parseInt(String value, String name) {
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a number, got: " + value);
        }
    }
}
