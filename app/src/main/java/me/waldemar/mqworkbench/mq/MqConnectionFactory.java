package me.waldemar.mqworkbench.mq;

import com.ibm.mq.MQException;
import com.ibm.mq.MQQueueManager;
import com.ibm.mq.constants.MQConstants;
import me.waldemar.mqworkbench.config.AppConfig;

import java.io.IOException;
import java.util.Hashtable;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Соединения с менеджером очередей. Операции API берут соединение из пула и возвращают его
 * (withQueueManager): подключение стоит десятки миллисекунд, операция на готовом соединении — единицы.
 * Респондеры держат собственные соединения подолгу и берут их через connect().
 */
public class MqConnectionFactory {

    /** Свободных соединений в пуле не больше этого. */
    static final int MAX_IDLE = 8;
    /** Пролежавшее дольше — проверяется обращением к брокеру перед выдачей. */
    static final long VALIDATE_AFTER_MS = 2_000;
    /** Пролежавшее дольше — закрывается: не держим лишние экземпляры канала на общем менеджере. */
    static final long IDLE_TIMEOUT_MS = 60_000;

    /** Коды, после которых соединение уже не годится: его нельзя ни продолжать использовать, ни вернуть в пул. */
    private static final Set<Integer> CONNECTION_FAILURES = Set.of(
            MQConstants.MQRC_CONNECTION_BROKEN, MQConstants.MQRC_HCONN_ERROR,
            MQConstants.MQRC_Q_MGR_NOT_AVAILABLE, MQConstants.MQRC_Q_MGR_QUIESCING,
            MQConstants.MQRC_Q_MGR_STOPPING, MQConstants.MQRC_CONNECTION_QUIESCING);

    private final AppConfig cfg;
    private final ConnectionPool<MQQueueManager> pool;
    private ScheduledExecutorService reaper;

    public MqConnectionFactory(AppConfig cfg) {
        this.cfg = cfg;
        this.pool = new ConnectionPool<>(this::connect, MqConnectionFactory::alive,
                MqConnectionFactory::disconnectQuietly, MAX_IDLE, VALIDATE_AFTER_MS, IDLE_TIMEOUT_MS,
                System::currentTimeMillis);
    }

    public interface MqCallable<T> {
        T apply(MQQueueManager qMgr) throws MQException, IOException;
    }

    public static boolean isConnectionFailure(int reasonCode) {
        return CONNECTION_FAILURES.contains(reasonCode);
    }

    /** Новое соединение мимо пула. Вызывающий отвечает за disconnect (респондеры держат его подолгу). */
    public MQQueueManager connect() throws MQException {
        return new MQQueueManager(cfg.qmgr(), connectionProperties());
    }

    /**
     * Операция на соединении из пула. После успеха и после ошибки MQ на живом соединении (нет очереди,
     * нет прав) оно возвращается в пул; после сбоя связи или неожиданного исключения — закрывается.
     */
    public <T> T withQueueManager(MqCallable<T> body) throws MQException, IOException {
        MQQueueManager qMgr = pool.borrow();
        boolean reusable = false;
        try {
            T result = body.apply(qMgr);
            reusable = true;
            return result;
        } catch (MQException e) {
            reusable = !isConnectionFailure(e.reasonCode);
            throw e;
        } finally {
            if (reusable) {
                pool.release(qMgr);
                startReaper();
            } else {
                pool.discard(qMgr);
            }
        }
    }

    /** Закрывает свободные соединения (остановка сервиса). */
    public void close() {
        synchronized (this) {
            if (reaper != null) reaper.shutdownNow();
        }
        pool.closeAll();
    }

    int idleConnections() {
        return pool.idleCount();
    }

    /** Таймер, закрывающий залежавшиеся соединения, — при первом возврате в пул. */
    private synchronized void startReaper() {
        if (reaper != null) return;
        reaper = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "mq-pool-reaper");
            t.setDaemon(true);
            return t;
        });
        reaper.scheduleWithFixedDelay(pool::evictExpired, IDLE_TIMEOUT_MS / 2, IDLE_TIMEOUT_MS / 2,
                TimeUnit.MILLISECONDS);
    }

    /**
     * Настоящее обращение к брокеру: isConnected() разрыв не замечает, а getCommandLevel() после
     * перезапуска менеджера даёт MQRC_CONNECTION_BROKEN (проверено). Любая другая ошибка MQ значит,
     * что брокер ответил — соединение живо.
     */
    private static boolean alive(MQQueueManager qMgr) {
        try {
            qMgr.getCommandLevel();
            return true;
        } catch (MQException e) {
            return !isConnectionFailure(e.reasonCode);
        }
    }

    private static void disconnectQuietly(MQQueueManager qMgr) {
        try {
            qMgr.disconnect();
        } catch (MQException ignored) {
            // соединение и так потеряно
        }
    }

    private Hashtable<String, Object> connectionProperties() {
        Hashtable<String, Object> props = new Hashtable<>();
        props.put(MQConstants.HOST_NAME_PROPERTY, cfg.host());
        props.put(MQConstants.PORT_PROPERTY, cfg.port());
        props.put(MQConstants.CHANNEL_PROPERTY, cfg.channel());
        if (cfg.user() != null && !cfg.user().isBlank()) {
            props.put(MQConstants.USER_ID_PROPERTY, cfg.user());
            props.put(MQConstants.PASSWORD_PROPERTY, cfg.password() == null ? "" : cfg.password());
            props.put(MQConstants.USE_MQCSP_AUTHENTICATION_PROPERTY, true);
        }
        return props;
    }
}
