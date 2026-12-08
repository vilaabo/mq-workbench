package me.waldemar.mqworkbench.codec;

import java.util.Collection;
import java.util.Locale;

/**
 * Подсказка для опечатки в имени параметра, заголовка или поля: «Did you mean waitSeconds?». Совпадение
 * без учёта регистра, префикс (wait → waitSeconds) или расстояние Левенштейна до 2.
 */
public final class DidYouMean {

    private DidYouMean() {}

    /** Ближайшее известное имя или null, если ничего похожего нет. */
    public static String closest(String name, Collection<String> known) {
        String n = normalize(name);
        String best = null;
        int bestDistance = Integer.MAX_VALUE;
        for (String candidate : known) {
            String c = normalize(candidate);
            int d;
            if (c.equals(n)) {
                d = 0;
            } else if (n.length() >= 3 && (c.startsWith(n) || n.startsWith(c))) {
                d = 1;
            } else {
                d = distance(n, c);
                if (d > 2) continue;
                d += 1;
            }
            if (d < bestDistance) {
                bestDistance = d;
                best = candidate;
            }
        }
        return best;
    }

    /** « Did you mean X?» или пустая строка — чтобы дописывать к тексту ошибки. */
    public static String hint(String name, Collection<String> known) {
        String c = closest(name, known);
        return c == null ? "" : " Did you mean " + c + "?";
    }

    /** correlation_id, Correlation-Id и correlationid — одно и то же имя. */
    private static String normalize(String s) {
        return s.toLowerCase(Locale.ROOT).replaceAll("[-_ ]", "");
    }

    private static int distance(String a, String b) {
        int[] prev = new int[b.length() + 1];
        int[] cur = new int[b.length() + 1];
        for (int j = 0; j <= b.length(); j++) prev[j] = j;
        for (int i = 1; i <= a.length(); i++) {
            cur[0] = i;
            for (int j = 1; j <= b.length(); j++) {
                int cost = a.charAt(i - 1) == b.charAt(j - 1) ? 0 : 1;
                cur[j] = Math.min(Math.min(cur[j - 1] + 1, prev[j] + 1), prev[j - 1] + cost);
            }
            int[] t = prev;
            prev = cur;
            cur = t;
        }
        return prev[b.length()];
    }
}
