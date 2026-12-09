package me.waldemar.mqworkbench.codec;

/** Ошибка во входных данных клиента (заголовок, параметр, тело) — отвечаем 400 с этим текстом. */
public class BadInput extends RuntimeException {

    /** Что не так: неверное значение или имя, которого API не знает (обычно опечатка). */
    public enum Kind { INVALID, UNKNOWN_NAME }

    private final Kind kind;

    public BadInput(String message) {
        this(Kind.INVALID, message);
    }

    public BadInput(Kind kind, String message) {
        super(message);
        this.kind = kind;
    }

    public Kind kind() {
        return kind;
    }
}
