package me.waldemar.mqworkbench.config;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Аргументы командной строки вида --key=value или --key value. */
public class CliArgs {

    private final Map<String, String> values = new LinkedHashMap<>();
    private final List<String> positional = new ArrayList<>();

    public CliArgs(String[] args) {
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            if (a.startsWith("--")) {
                String body = a.substring(2);
                int eq = body.indexOf('=');
                if (eq >= 0) {
                    values.put(body.substring(0, eq), body.substring(eq + 1));
                } else if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
                    values.put(body, args[++i]);
                } else {
                    values.put(body, "");
                }
            } else {
                positional.add(a);
            }
        }
    }

    public String optional(String key) {
        return values.get(key);
    }

    /**
     * Опечатка в имени (--api-prot=9090) не должна молча оставить значение по умолчанию —
     * всё, что не из списка, и позиционные аргументы считаются ошибкой.
     */
    void rejectUnknown(Set<String> known) {
        List<String> unknown = values.keySet().stream().filter(k -> !known.contains(k)).map(k -> "--" + k).toList();
        if (!unknown.isEmpty()) {
            throw new IllegalArgumentException("Unknown option(s): " + String.join(", ", unknown));
        }
        if (!positional.isEmpty()) {
            throw new IllegalArgumentException("Unexpected argument(s): " + String.join(" ", positional)
                    + " — options are written as --name=value");
        }
    }
}
