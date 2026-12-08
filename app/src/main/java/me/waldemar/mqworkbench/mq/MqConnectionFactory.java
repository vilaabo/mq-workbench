package me.waldemar.mqworkbench.mq;

import com.ibm.mq.MQException;
import com.ibm.mq.MQQueueManager;
import com.ibm.mq.constants.MQConstants;
import me.waldemar.mqworkbench.config.AppConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serial;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.Hashtable;
import java.util.Locale;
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

    private static final Logger log = LoggerFactory.getLogger(MqConnectionFactory.class);

    /** Настройка клиента MQ: сколько секунд ждать TCP-подключения (com.ibm.mq.jmqi.internal.Configuration). */
    static final String CONNECT_TIMEOUT_PROPERTY = "com.ibm.mq.cfg.TCP.Connect_Timeout";
    /** Свободных соединений в пуле не больше этого. */
    static final int MAX_IDLE = 8;
    /** Пролежавшее дольше — проверяется обращением к брокеру перед выдачей. */
    static final long VALIDATE_AFTER_MS = 2_000;
    /** Пролежавшее дольше — закрывается: не держим лишние экземпляры канала на общем менеджере. */
    static final long IDLE_TIMEOUT_MS = 60_000;
    /** Столько после неудачного подключения вызовы сразу получают ту же ошибку, не подключаясь заново. */
    static final long FAIL_FAST_MS = 5_000;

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
        // без него недоступный адрес держит подключение столько, сколько TCP ОС ждёт ответа (больше двух
        // минут). Настройка общая для процесса и читается при подключении — до первого из них
        System.setProperty(CONNECT_TIMEOUT_PROPERTY, String.valueOf(cfg.connectTimeoutSeconds()));
        this.pool = new ConnectionPool<>(this::connectForPool, MqConnectionFactory::alive,
                MqConnectionFactory::disconnectQuietly, MAX_IDLE, VALIDATE_AFTER_MS, IDLE_TIMEOUT_MS,
                FAIL_FAST_MS, System::currentTimeMillis);
    }

    /**
     * Не удалось подключиться к менеджеру очередей. Отдельный тип, потому что тот же код причины значит
     * другое: 2035 здесь — менеджер не принял учётные данные самого сервиса, а не «нет прав на очередь».
     * Наследует MQException, чтобы код, разбирающий ошибки MQ, работал как раньше.
     */
    public static final class ConnectFailed extends MQException {
        @Serial
        private static final long serialVersionUID = 1L;

        private final String explanation;

        public ConnectFailed(MQException e, String explanation) {
            super(e.completionCode, e.reasonCode, e.exceptionSource, e);
            this.explanation = explanation;
        }

        /** Что случилось и что проверить — для человека, без внутренностей клиента MQ. */
        public String explanation() {
            return explanation;
        }
    }

    public interface MqCallable<T> {
        T apply(MQQueueManager qMgr) throws MQException, IOException;
    }

    public static boolean isConnectionFailure(int reasonCode) {
        return CONNECTION_FAILURES.contains(reasonCode);
    }

    /**
     * Новое соединение мимо пула. Вызывающий отвечает за disconnect (респондеры держат его подолгу).
     * Неудача — {@link ConnectFailed}.
     */
    public MQQueueManager connect() throws MQException {
        try {
            return new MQQueueManager(cfg.qmgr(), connectionProperties());
        } catch (MQException e) {
            throw new ConnectFailed(e, explain(e, cfg));
        }
    }

    /** Подключение для пула: в лог — с сырым текстом клиента MQ, раз на попытку, а не на каждый вызов. */
    private MQQueueManager connectForPool() throws MQException {
        try {
            return connect();
        } catch (ConnectFailed e) {
            log.warn("{} ({})", e.explanation(), e.getCause().getCause() == null ? e.getCause()
                    : e.getCause().getCause().getMessage());
            throw e;
        }
    }

    /**
     * Операция на соединении из пула. После успеха и после ошибки MQ на живом соединении (нет очереди,
     * нет прав) оно возвращается в пул; после сбоя связи или неожиданного исключения — закрывается.
     * Если подключение только что не удалось, сразу бросает ту же ошибку (см. {@link ConnectionPool}).
     */
    public <T> T withQueueManager(MqCallable<T> body) throws MQException, IOException {
        return withQueueManager(false, body);
    }

    /** retryNow — подключаться, даже если подключение только что не удалось (проверка готовности). */
    public <T> T withQueueManager(boolean retryNow, MqCallable<T> body) throws MQException, IOException {
        MQQueueManager qMgr = pool.borrow(retryNow);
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

    /** Неудача подключения — по-человечески: что именно не так и какие настройки сервиса проверить. */
    static String explain(MQException e, AppConfig cfg) {
        String listener = cfg.host() + ":" + cfg.port();
        String what = switch (e.reasonCode) {
            case MQConstants.MQRC_HOST_NOT_AVAILABLE -> network(e, cfg) + " Check MQ_HOST and MQ_PORT.";
            case MQConstants.MQRC_Q_MGR_NOT_AVAILABLE -> "the listener at " + listener + " answered, but queue manager "
                    + cfg.qmgr() + " is not running there or does not accept connections now.";
            case MQConstants.MQRC_Q_MGR_NAME_ERROR -> "the listener at " + listener + " belongs to another queue "
                    + "manager, not " + cfg.qmgr() + ". Check MQ_QMGR.";
            case MQConstants.MQRC_UNKNOWN_CHANNEL_NAME -> "the queue manager has no channel " + cfg.channel()
                    + ". Check MQ_CHANNEL.";
            case MQConstants.MQRC_CHANNEL_NOT_AVAILABLE -> "channel " + cfg.channel() + " is stopped or has reached "
                    + "its connection limit (MAXINST/MAXINSTC).";
            case MQConstants.MQRC_NOT_AUTHORIZED, MQConstants.MQRC_SECURITY_ERROR ->
                    "the queue manager rejected the credentials of this service ("
                            + (cfg.user() == null || cfg.user().isBlank() ? "MQ_USER is not set"
                                    : "MQ_USER " + cfg.user()) + "), or a CHLAUTH rule of channel "
                            + cfg.channel() + " blocks it. Check MQ_USER and MQ_PASSWORD.";
            case MQConstants.MQRC_CONNECTION_BROKEN -> "the queue manager closed the connection while it was being "
                    + "set up: often the TLS settings of channel " + cfg.channel() + " (SSLCIPH) or a proxy in between.";
            case MQConstants.MQRC_SSL_INITIALIZATION_ERROR, MQConstants.MQRC_JSSE_ERROR ->
                    "the TLS setup failed: channel " + cfg.channel() + " requires TLS settings this service does not have.";
            default -> "connecting failed with " + MQConstants.lookup(e.reasonCode, "MQRC_.*")
                    + " (RC=" + e.reasonCode + ").";
        };
        return "Cannot connect to queue manager " + cfg.qmgr() + " at " + listener + " (channel " + cfg.channel()
                + "): " + what + " The problem is in the connection settings of the service or in the queue "
                + "manager, not in your request.";
    }

    /** Подробности сетевой ошибки — из цепочки причин клиента MQ. */
    private static String network(Throwable e, AppConfig cfg) {
        for (Throwable t = e; t != null && t.getCause() != t; t = t.getCause()) {
            String message = t.getMessage() == null ? "" : t.getMessage().toLowerCase(Locale.ROOT);
            // клиент MQ сам разрешает имя и вместо UnknownHostException пишет AMQ9205
            if (t instanceof UnknownHostException || message.contains("amq9205")) {
                return "the host name " + cfg.host() + " does not resolve.";
            }
            if (t instanceof SocketTimeoutException || message.contains("timed out")) {
                return "no answer within " + cfg.connectTimeoutSeconds() + " s: wrong address, or a firewall "
                        + "drops the connection.";
            }
            if (t instanceof NoRouteToHostException) {
                return "there is no network route to " + cfg.host() + ".";
            }
            if (t instanceof ConnectException && message.contains("refused")) {
                return "nothing is listening on port " + cfg.port() + " (connection refused).";
            }
        }
        return "the network connection failed.";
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
