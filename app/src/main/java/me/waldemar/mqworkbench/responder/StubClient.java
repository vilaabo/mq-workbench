package me.waldemar.mqworkbench.responder;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;

/**
 * Вызов стаба WireMock.
 *
 * <p>HttpURLConnection, а не java.net.http.HttpClient: тот приводит имена заголовков ответа к нижнему
 * регистру, и свойство из {@code X-MQ-Usr-orderStatus} уходило бы в MQ как {@code orderstatus}, а имена
 * свойств MQ чувствительны к регистру. HttpURLConnection отдаёт имена такими, какими их прислал сервер.
 *
 * <p>Сам обмен идёт в виртуальном потоке: поток респондера — платформенный, а блокирующее чтение сокета
 * в платформенном потоке interrupt не прерывает. Поток респондера ждёт результат, и прерывание этого
 * ожидания прерывает виртуальный поток — для него interrupt закрывает сокет, — поэтому stop() по-прежнему
 * обрывает медленный стаб сразу.
 */
final class StubClient {

    /** Ответ стаба. Имена заголовков — как их прислал сервер; у повторённого заголовка — одно значение. */
    record Response(int status, Map<String, String> headers, byte[] body) {

        String header(String name) {
            for (Map.Entry<String, String> e : headers.entrySet()) {
                if (e.getKey().equalsIgnoreCase(name)) return e.getValue();
            }
            return null;
        }
    }

    /** До стаба не достучаться (отказ в соединении, таймаут подключения, неизвестный хост): сообщение не виновато. */
    static final class Unreachable extends IOException {
        Unreachable(IOException cause) {
            super(cause.toString(), cause);
        }
    }

    private final int timeoutMillis;
    private final String threadName;

    StubClient(int timeoutSeconds, String threadName) {
        this.timeoutMillis = timeoutSeconds * 1000;
        this.threadName = threadName;
    }

    Response post(String url, Map<String, String> headers, byte[] body) throws IOException, InterruptedException {
        FutureTask<Response> task = new FutureTask<>(() -> exchange(url, headers, body));
        Thread worker = Thread.ofVirtual().name(threadName).start(task);
        try {
            return task.get();
        } catch (InterruptedException e) {
            worker.interrupt();
            throw e;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof IOException io) throw io;
            if (cause instanceof RuntimeException re) throw re;
            if (cause instanceof Error err) throw err;
            throw new IOException(cause);
        }
    }

    private Response exchange(String url, Map<String, String> headers, byte[] body) throws IOException {
        HttpURLConnection conn = (HttpURLConnection) URI.create(url).toURL().openConnection();
        conn.setConnectTimeout(timeoutMillis);
        conn.setReadTimeout(timeoutMillis);
        conn.setInstanceFollowRedirects(false); // 3xx — ответ стаба как есть, то есть STUB_ERROR
        conn.setUseCaches(false);
        conn.setRequestMethod("POST");
        conn.setDoOutput(true);
        // потоковая передача: POST не повторяется молча на другом соединении — стаб со сценарием
        // не должен получить запрос дважды
        conn.setFixedLengthStreamingMode(body.length);
        conn.setRequestProperty("Accept", "*/*");
        headers.forEach(conn::setRequestProperty);
        try {
            conn.connect();
        } catch (IOException e) {
            throw new Unreachable(e);
        }
        try (OutputStream out = conn.getOutputStream()) {
            out.write(body);
        }
        int status = conn.getResponseCode();
        Map<String, String> responseHeaders = new LinkedHashMap<>();
        conn.getHeaderFields().forEach((name, values) -> {
            // ключ null — строка статуса
            if (name != null && values != null && !values.isEmpty()) responseHeaders.putIfAbsent(name, values.get(0));
        });
        byte[] bytes;
        try (InputStream in = status >= 400 ? conn.getErrorStream() : conn.getInputStream()) {
            bytes = in == null ? new byte[0] : in.readAllBytes();
        }
        return new Response(status, Collections.unmodifiableMap(responseHeaders), bytes);
    }
}
