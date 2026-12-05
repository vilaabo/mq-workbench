package me.waldemar;

/** Ошибка во входных данных клиента (заголовок, параметр, тело) — отвечаем 400 с этим текстом. */
class BadInput extends RuntimeException {
    BadInput(String message) {
        super(message);
    }
}
