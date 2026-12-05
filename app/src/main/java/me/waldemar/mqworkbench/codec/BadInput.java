package me.waldemar.mqworkbench.codec;

/** Ошибка во входных данных клиента (заголовок, параметр, тело) — отвечаем 400 с этим текстом. */
public class BadInput extends RuntimeException {
    public BadInput(String message) {
        super(message);
    }
}
