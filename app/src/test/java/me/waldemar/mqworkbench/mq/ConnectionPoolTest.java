package me.waldemar.mqworkbench.mq;

import com.ibm.mq.MQException;
import com.ibm.mq.constants.MQConstants;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Логика пула на поддельных соединениях и управляемых часах — без брокера. */
class ConnectionPoolTest {

    /** Поддельное соединение: номер и признак «брокер ещё отвечает». */
    static final class Conn {
        final int id;
        boolean alive = true;
        boolean closed;

        Conn(int id) {
            this.id = id;
        }
    }

    private final AtomicLong now = new AtomicLong(1_000_000);
    private final AtomicInteger opened = new AtomicInteger();
    private final AtomicInteger validations = new AtomicInteger();
    private final List<Conn> closed = new ArrayList<>();
    /** Не null — подключение не удаётся с этой ошибкой (менеджер недоступен). */
    private volatile MQException connectFails;
    /** Не null — подключение ждёт его (таймаут подключения к недоступному адресу). */
    private volatile CountDownLatch connectHangs;

    private ConnectionPool<Conn> pool(int maxIdle) {
        return new ConnectionPool<>(
                () -> {
                    opened.incrementAndGet();
                    CountDownLatch hang = connectHangs;
                    if (hang != null) {
                        try {
                            hang.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    if (connectFails != null) throw connectFails;
                    return new Conn(opened.get());
                },
                c -> {
                    validations.incrementAndGet();
                    return c.alive;
                },
                c -> {
                    c.closed = true;
                    closed.add(c);
                },
                maxIdle, 2_000, 60_000, 5_000, now::get);
    }

    private static MQException hostNotAvailable() {
        return new MQException(MQConstants.MQCC_FAILED, MQConstants.MQRC_HOST_NOT_AVAILABLE, null);
    }

    @Test
    void afterAFailedConnectCallsFailAtOnceForAWhileThenTryAgain() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        MQException down = hostNotAvailable();
        connectFails = down;
        assertSame(down, assertThrows(MQException.class, p::borrow));
        assertEquals(1, opened.get());

        now.addAndGet(4_000);
        assertSame(down, assertThrows(MQException.class, p::borrow), "the same error, without waiting again");
        assertEquals(1, opened.get(), "no new connect inside the window");

        now.addAndGet(2_000);
        connectFails = null;           // менеджер вернулся
        Conn c = p.borrow();
        assertEquals(2, opened.get(), "after the window one call tries again");
        p.release(c);
        assertSame(c, p.borrow(), "and the pool works as before");
    }

    @Test
    void readinessCheckConnectsEvenRightAfterAFailureAndLiftsTheFastFail() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        connectFails = hostNotAvailable();
        assertThrows(MQException.class, p::borrow);

        connectFails = null;
        Conn c = p.borrow(true);
        assertEquals(2, opened.get());
        p.discard(c);
        p.borrow();
        assertEquals(3, opened.get(), "a successful connect ends the fast-fail window at once");
    }

    @Test
    void whileOneCallTriesAgainTheOthersGetTheLastErrorInsteadOfQueueing() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        MQException down = hostNotAvailable();
        connectFails = down;
        assertThrows(MQException.class, p::borrow);
        now.addAndGet(6_000);

        connectHangs = new CountDownLatch(1);     // повторная попытка ждёт таймаута подключения
        CompletableFuture<Conn> retry = CompletableFuture.supplyAsync(() -> {
            try {
                return p.borrow();
            } catch (MQException e) {
                return null;
            }
        });
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (opened.get() < 2 && System.nanoTime() < deadline) Thread.onSpinWait();
        assertEquals(2, opened.get(), "one call is retrying");

        assertSame(down, assertThrows(MQException.class, p::borrow), "the others do not wait for it");
        assertEquals(2, opened.get());

        connectHangs.countDown();
        assertEquals(null, retry.get(5, TimeUnit.SECONDS), "the retry failed too");
    }

    @Test
    void callsWaitingForTheFirstConnectGetItsFailureInsteadOfEachTimingOutInTurn() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        connectHangs = new CountDownLatch(1);     // первое подключение к недоступному адресу идёт
        CompletableFuture<MQException> first = CompletableFuture.supplyAsync(() -> borrowError(p));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (opened.get() < 1 && System.nanoTime() < deadline) Thread.onSpinWait();
        List<CompletableFuture<MQException>> waiting = new ArrayList<>();
        for (int i = 0; i < 3; i++) waiting.add(CompletableFuture.supplyAsync(() -> borrowError(p)));
        Thread.sleep(200);                        // они ждут своей очереди подключиться

        MQException down = hostNotAvailable();
        connectFails = down;
        connectHangs.countDown();
        assertSame(down, first.get(5, TimeUnit.SECONDS));
        for (CompletableFuture<MQException> w : waiting) assertSame(down, w.get(5, TimeUnit.SECONDS));
        assertEquals(1, opened.get(), "one attempt for all four calls");
    }

    private static MQException borrowError(ConnectionPool<Conn> p) {
        try {
            p.borrow();
            return null;
        } catch (MQException e) {
            return e;
        }
    }

    @Test
    void anIdleConnectionIsStillHandedOutWhileNewConnectsFail() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        Conn a = p.borrow();
        p.release(a);
        connectFails = hostNotAvailable();
        Conn first = p.borrow();
        assertSame(a, first, "a connection already in the pool is handed out");
        assertThrows(MQException.class, p::borrow, "the pool is empty now: a new connect fails");
        p.release(first);
        assertSame(a, p.borrow(), "and the pooled connection is still not refused after the failure");
    }

    @Test
    void releasedConnectionIsReused() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        Conn a = p.borrow();
        p.release(a);
        assertSame(a, p.borrow());
        assertEquals(1, opened.get(), "one connect for two operations");
        assertEquals(0, validations.get(), "a connection used a moment ago is not re-checked");
    }

    @Test
    void lastReturnedIsHandedOutFirst() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        Conn a = p.borrow();
        Conn b = p.borrow();
        p.release(a);
        p.release(b);
        assertSame(b, p.borrow(), "LIFO: surplus connections age out instead of being kept warm");
    }

    @Test
    void connectionIdleForAWhileIsCheckedAndReplacedIfDead() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        Conn a = p.borrow();
        p.release(a);
        now.addAndGet(5_000);       // перезапуск менеджера очередей, пока соединение лежало
        a.alive = false;

        Conn b = p.borrow();
        assertNotSame(a, b, "a dead connection must not reach the caller");
        assertTrue(a.closed);
        assertEquals(1, validations.get());
        assertEquals(2, opened.get());
    }

    @Test
    void connectionIdleForAWhileButAliveIsKept() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        Conn a = p.borrow();
        p.release(a);
        now.addAndGet(5_000);
        assertSame(a, p.borrow());
        assertEquals(1, validations.get());
    }

    @Test
    void expiredConnectionsAreClosedWithoutAnyCheck() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        Conn a = p.borrow();
        p.release(a);
        now.addAndGet(61_000);
        Conn b = p.borrow();
        assertNotSame(a, b);
        assertTrue(a.closed);
        assertEquals(0, validations.get());
    }

    @Test
    void reaperClosesOnlyExpiredOnes() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        Conn old = p.borrow();
        Conn fresh = p.borrow();
        p.release(old);
        now.addAndGet(50_000);
        p.release(fresh);
        now.addAndGet(20_000);       // old пролежал 70 с, fresh — 20 с
        assertEquals(1, p.evictExpired());
        assertTrue(old.closed);
        assertEquals(1, p.idleCount());
        assertSame(fresh, p.borrow());
    }

    @Test
    void poolKeepsAtMostMaxIdle() throws Exception {
        ConnectionPool<Conn> p = pool(2);
        List<Conn> busy = List.of(p.borrow(), p.borrow(), p.borrow());
        busy.forEach(p::release);
        assertEquals(2, p.idleCount());
        assertEquals(1, closed.size(), "the third one is closed instead of kept");
    }

    @Test
    void discardedConnectionNeverComesBack() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        Conn a = p.borrow();
        p.discard(a);
        assertTrue(a.closed);
        assertNotSame(a, p.borrow());
        assertEquals(0, p.idleCount());
    }

    @Test
    void closeAllEmptiesThePool() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        Conn a = p.borrow();
        Conn b = p.borrow();
        p.release(a);
        p.release(b);
        p.closeAll();
        assertEquals(0, p.idleCount());
        assertTrue(a.closed && b.closed);
    }

    @Test
    void concurrentBorrowersNeverShareAConnection() throws Exception {
        ConnectionPool<Conn> p = pool(8);
        Set<Integer> inUse = new HashSet<>();
        List<Thread> threads = new ArrayList<>();
        AtomicInteger clashes = new AtomicInteger();
        for (int t = 0; t < 8; t++) {
            threads.add(Thread.ofPlatform().start(() -> {
                for (int i = 0; i < 500; i++) {
                    try {
                        Conn c = p.borrow();
                        synchronized (inUse) {
                            if (!inUse.add(c.id)) clashes.incrementAndGet();
                        }
                        synchronized (inUse) {
                            inUse.remove(c.id);
                        }
                        p.release(c);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
            }));
        }
        for (Thread t : threads) t.join();
        assertEquals(0, clashes.get());
        assertTrue(opened.get() <= 8, "at most one connection per concurrent borrower, got " + opened.get());
    }
}
