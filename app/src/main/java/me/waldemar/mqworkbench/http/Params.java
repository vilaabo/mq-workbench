package me.waldemar.mqworkbench.http;

import io.javalin.http.Context;
import me.waldemar.mqworkbench.codec.BadInput;
import me.waldemar.mqworkbench.codec.DidYouMean;
import me.waldemar.mqworkbench.codec.HttpCodec;

import java.util.List;
import java.util.Locale;

/** Разбор параметров запроса: строго, с понятным 400 вместо молчаливого значения по умолчанию. */
final class Params {

    private Params() {}

    /**
     * Только перечисленные параметры: неизвестный — 400 с подсказкой. Иначе опечатка (?wait=5,
     * ?correlationid=...) молча игнорируется, и запрос делает не то, что просили: не ждёт, не фильтрует,
     * а DELETE .../next забирает первое попавшееся сообщение вместо своего.
     */
    static void allowOnly(Context ctx, String... allowed) {
        if (ctx.queryParamMap().isEmpty()) return;
        List<String> known = List.of(allowed);
        for (String name : ctx.queryParamMap().keySet()) {
            if (known.contains(name)) continue;
            throw new BadInput(BadInput.Kind.UNKNOWN_NAME, "Unknown query parameter '" + name + "'. "
                    + (known.isEmpty() ? "This endpoint takes no query parameters."
                            : "Allowed: " + String.join(", ", known) + ".")
                    + DidYouMean.hint(name, known));
        }
    }

    static int intQuery(Context ctx, String name, int def, int min, int max) {
        String s = ctx.queryParam(name);
        if (s == null || s.isBlank()) return def;
        int v;
        try {
            v = Integer.parseInt(s.trim());
        } catch (NumberFormatException e) {
            throw new BadInput(name + " must be a number, got: " + s);
        }
        if (v < min || v > max) throw new BadInput(name + " must be between " + min + " and " + max + ", got: " + v);
        return v;
    }

    /** Строгий разбор булева параметра: ?raw=1 не должен молча означать false. */
    static boolean boolQuery(Context ctx, String name) {
        String s = ctx.queryParam(name);
        if (s == null) return false;
        String v = s.trim().toLowerCase(Locale.ROOT);
        if (v.isEmpty()) return true; // ?raw без значения — это «да»
        return switch (v) {
            case "true", "1", "yes" -> true;
            case "false", "0", "no" -> false;
            default -> throw new BadInput(name + " must be true or false, got: " + s);
        };
    }

    static String requireQuery(Context ctx, String name) {
        String s = ctx.queryParam(name);
        if (s == null || s.isBlank()) throw new BadInput("Missing required query parameter: " + name);
        return s;
    }

    /** Необязательный MsgId/CorrelId в параметре запроса. */
    static byte[] idQuery(Context ctx, String name) {
        String s = ctx.queryParam(name);
        return s == null || s.isBlank() ? null : HttpCodec.parseId(s, name);
    }
}
