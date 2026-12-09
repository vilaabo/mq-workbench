package me.waldemar.mqworkbench.mq;

import com.ibm.mq.MQException;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;
import java.util.concurrent.locks.ReentrantLock;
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
 * Новые соединения открываются по одному. Клиент MQ и сам подключается к одному адресу по очереди
 * (проверено: при недоступном адресе параллельные вызовы ждали 10, 20, 30 с), а так ждущие сразу получают
 * ошибку подключения, которое шло, пока они ждали, — вместо того чтобы повторять его каждый со своим
 * таймаутом. Ещё failFastMs после неудачи вызовы сразу получают ту же ошибку; потом подключиться пробует
 * один вызов, а остальные, пока он ждёт, получают прошлую ошибку.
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
    private final long failFastMs;
    private final LongSupplier clock;
    private final Deque<Idle<C>> idle = new ArrayDeque<>();
    /** Ошибка последнего подключения; null — последнее подключение удалось. Под idle. */
    private MQException lastFailure;
    private long lastFailureAt;
    /** Сколько подключений не удалось за всё время. Под idle. */
    private long failures;
    /** Подключение идёт прямо сейчас. Под idle. */
    private boolean connecting;
    /** Подключения по одному. Не synchronized: под ним ждут таймаута, а монитор держал бы поток-носитель. */
    private final ReentrantLock connectLock = new ReentrantLock();

    public ConnectionPool(Connector<C> connector, Predicate<C> alive, Consumer<C> closer,
                          int maxIdle, long validateAfterMs, long idleTimeoutMs, long failFastMs,
                          LongSupplier clock) {
        this.connector = connector;
        this.alive = alive;
        this.closer = closer;
        this.maxIdle = maxIdle;
        this.validateAfterMs = validateAfterMs;
        this.idleTimeoutMs = idleTimeoutMs;
        this.failFastMs = failFastMs;
        this.clock = clock;
    }

    /** Свободное живое соединение или новое. */
    public C borrow() throws MQException {
        return borrow(false);
    }

    /**
     * retryNow — подключаться, даже если подключение только что не удалось: проверка готовности должна
     * говорить правду, а не повторять прошлую ошибку. Если подключение уже идёт, ждёт его исхода.
     */
    public C borrow(boolean retryNow) throws MQException {
        while (true) {
            Idle<C> candidate;
            synchronized (idle) {
                candidate = idle.pollFirst();
            }
            if (candidate == null) return connect(retryNow);
            long idleFor = clock.getAsLong() - candidate.since();
            if (idleFor > idleTimeoutMs || (idleFor > validateAfterMs && !alive.test(candidate.connection()))) {
                closer.accept(candidate.connection());
                continue;
            }
            return candidate.connection();
        }
    }

    private C connect(boolean retryNow) throws MQException {
        long failuresSeen;
        synchronized (idle) {
            if (lastFailure != null && !retryNow
                    && (connecting || clock.getAsLong() - lastFailureAt < failFastMs)) {
                throw lastFailure;
            }
            failuresSeen = failures;
        }
        connectLock.lock();
        try {
            synchronized (idle) {
                // пока ждали, подключение не удалось: его ошибка — свежий ответ и для этого вызова
                if (failures != failuresSeen && lastFailure != null) throw lastFailure;
                connecting = true;
            }
            try {
                C connection = connector.connect();
                synchronized (idle) {
                    lastFailure = null;
                }
                return connection;
            } catch (MQException e) {
                synchronized (idle) {
                    lastFailure = e;
                    lastFailureAt = clock.getAsLong();
                    failures++;
                }
                throw e;
            } finally {
                synchronized (idle) {
                    connecting = false;
                }
            }
        } finally {
            connectLock.unlock();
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
