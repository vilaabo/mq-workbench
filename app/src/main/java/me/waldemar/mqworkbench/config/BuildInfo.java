package me.waldemar.mqworkbench.config;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/** Версия сборки: из gradle.properties, в релизе — -Pversion=<тег>. Попадает в /health и OpenAPI. */
public final class BuildInfo {

    public static final String VERSION = load();

    private BuildInfo() {}

    private static String load() {
        try (InputStream in = BuildInfo.class.getResourceAsStream("/mq-workbench.properties")) {
            if (in == null) return "dev";
            Properties p = new Properties();
            p.load(in);
            String v = p.getProperty("version", "dev");
            return v.contains("${") ? "dev" : v; // ресурс не прошёл через processResources (запуск из IDE)
        } catch (IOException e) {
            return "dev";
        }
    }
}
