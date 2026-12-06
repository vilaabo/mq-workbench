package me.waldemar.mqworkbench.mq;

import com.ibm.mq.MQException;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/**
 * Пул свободных соединений. Подключение к MQ стоит десятки миллисекунд, а операция на готовом соединении —
 * единицы, поэтому соединение после операции не закрывается, а ждёт следующую.
 *
 * Свободное соединение может умереть, пока лежит (перезапуск менеджера очередей): isConnected() этого не
 * видит, поэтому пролежавшее дольше validateAfterMs проверяется настоящим обращением к брокеру. Соединение,
 * на котором случился сбой связи, вызывающий не возвращает, а закрывает. Отдаётся последнее вернувшееся
 * (LIFO): лишние соединения перестают использоваться и закрываются по idleTimeoutMs.
 *
 * Обобщён по типу соединения, чтобы логику можно было проверить без брокера.
 */
public final class ConnectionPool<C> {

    /** Открывает новое соединение. */
    public interface Connector<C> {
        C connect() throws MQException;
    }

    private record Idle<C>(C connection, long since) {}

    private final Connector<C> connector;
    private final Predicate<C> alive;
    private final Consumer<C> closer;
    private final int maxIdle;
    private final long validateAfterMs;
    private final long idleTimeoutMs;
    private final LongSupplier clock;
    private final Deque<Idle<C>> idle = new ArrayDeque<>();

    public ConnectionPool(Connector<C> connector, Predicate<C> alive, Consumer<C> closer,
                          int maxIdle, long validateAfterMs, long idleTimeoutMs, LongSupplier clock) {
        this.connector = connector;
        this.alive = alive;
        this.closer = closer;
        this.maxIdle = maxIdle;
        this.validateAfterMs = validateAfterMs;
        this.idleTimeoutMs = idleTimeoutMs;
        this.clock = clock;
    }

    /** Свободное живое соединение или новое. */
    public C borrow() throws MQException {
        while (true) {
            Idle<C> candidate;
            synchronized (idle) {
                candidate = idle.pollFirst();
            }
            if (candidate == null) return connector.connect();
            long idleFor = clock.getAsLong() - candidate.since();
            if (idleFor > idleTimeoutMs || (idleFor > validateAfterMs && !alive.test(candidate.connection()))) {
                closer.accept(candidate.connection());
                continue;
            }
            return candidate.connection();
        }
    }

    /** Соединение исправно — в пул (или закрыть, если пул полон). */
    public void release(C connection) {
        synchronized (idle) {
            if (idle.size() < maxIdle) {
                idle.addFirst(new Idle<>(connection, clock.getAsLong()));
                return;
            }
        }
        closer.accept(connection);
    }

    /** Соединение сломано или в неизвестном состоянии — закрыть, в пул не возвращать. */
    public void discard(C connection) {
        closer.accept(connection);
    }

    /** Закрывает пролежавшие дольше idleTimeoutMs; зовётся по таймеру. Возвращает, сколько закрыто. */
    public int evictExpired() {
        Deque<C> expired = new ArrayDeque<>();
        long now = clock.getAsLong();
        synchronized (idle) {
            for (Iterator<Idle<C>> it = idle.iterator(); it.hasNext(); ) {
                Idle<C> i = it.next();
                if (now - i.since() > idleTimeoutMs) {
                    it.remove();
                    expired.add(i.connection());
                }
            }
        }
        expired.forEach(closer);
        return expired.size();
    }

    /** Закрывает все свободные соединения (остановка сервиса). */
    public void closeAll() {
        Deque<Idle<C>> all;
        synchronized (idle) {
            all = new ArrayDeque<>(idle);
            idle.clear();
        }
        all.forEach(i -> closer.accept(i.connection()));
    }

    public int idleCount() {
        synchronized (idle) {
            return idle.size();
        }
    }
}
