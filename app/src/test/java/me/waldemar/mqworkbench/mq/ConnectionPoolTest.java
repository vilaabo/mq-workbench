package me.waldemar.mqworkbench.mq;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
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

    private ConnectionPool<Conn> pool(int maxIdle) {
        return new ConnectionPool<>(
                () -> new Conn(opened.incrementAndGet()),
                c -> {
                    validations.incrementAndGet();
                    return c.alive;
                },
                c -> {
                    c.closed = true;
                    closed.add(c);
                },
                maxIdle, 2_000, 60_000, now::get);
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
