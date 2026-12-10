package me.waldemar.mqworkbench.responder;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Ответ WireMock 404, когда ни один стаб не подошёл: таблица «Closest stub | Request» на десятки строк.
 * Отсюда берётся одна строка для лога и lastError, сам отчёт остаётся в журнале. Разбор никогда не падает:
 * незнакомый формат — null, и вызывающий пишет общий текст.
 */
final class NearMissReport {

    private static final int MAX_CHARS = 200;
    private static final Set<String> METHODS = Set.of(
            "ANY", "GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS", "TRACE", "CONNECT");

    private NearMissReport() {}

    /** WireMock без единого стаба отвечает не таблицей, а одной фразой «…there are no stub mappings…». */
    static boolean noStubs(String report) {
        return report != null && report.toLowerCase(Locale.ROOT).contains("no stub mappings");
    }

    /**
     * Ближайший стаб: его имя, а у безымянного — метод и URL, как их показал WireMock. Это первая группа
     * непустых строк левой колонки под заголовком; длинный текст WireMock переносит на следующие строки.
     * null — таблица не найдена.
     */
    static String closestStub(String report) {
        if (report == null) return null;
        try {
            String[] lines = report.split("\\R");
            int header = -1;
            for (int i = 0; i < lines.length && header < 0; i++) {
                if (lines[i].stripLeading().startsWith("| Closest stub")) header = i;
            }
            if (header < 0) return null;
            // граница колонок — второй '|' заголовка: в имени стаба тоже может быть '|'
            int width = lines[header].indexOf('|', lines[header].indexOf('|') + 1);
            if (width < 0) return null;
            List<String> cells = new ArrayList<>();
            for (int i = header + 1; i < lines.length; i++) {
                String line = lines[i];
                if (line.strip().matches("-{3,}")) {
                    if (i == header + 1) continue; // черта под заголовком
                    break; // черта в конце таблицы
                }
                String cell = line.substring(0, Math.min(width, line.length())).strip();
                if (!cell.isEmpty()) {
                    cells.add(cell);
                } else if (!cells.isEmpty()) {
                    break;
                }
            }
            if (cells.isEmpty()) return null;
            // безымянный стаб начинается сразу с метода, следом — URL
            String text = METHODS.contains(cells.get(0))
                    ? cells.get(0) + (cells.size() > 1 ? " " + join(cells.subList(1, cells.size())) : "")
                    : join(cells);
            return text.length() > MAX_CHARS ? text.substring(0, MAX_CHARS) + "…" : text;
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** Склейка перенесённых строк: URL WireMock переносит после '/', текст — по пробелу. */
    private static String join(List<String> parts) {
        StringBuilder sb = new StringBuilder();
        for (String p : parts) {
            if (!sb.isEmpty() && sb.charAt(sb.length() - 1) != '/') sb.append(' ');
            sb.append(p);
        }
        return sb.toString();
    }
}
