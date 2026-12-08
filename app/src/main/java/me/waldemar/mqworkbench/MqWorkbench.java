package me.waldemar.mqworkbench;

import me.waldemar.mqworkbench.config.AppConfig;
import me.waldemar.mqworkbench.config.BuildInfo;
import me.waldemar.mqworkbench.http.HttpApp;
import me.waldemar.mqworkbench.mq.MqConnectionFactory;
import me.waldemar.mqworkbench.mq.MqService;
import me.waldemar.mqworkbench.mq.QueueDirectory;
import me.waldemar.mqworkbench.responder.ResponderManager;
import me.waldemar.mqworkbench.responder.ResponderStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;

/**
 * Точка входа: конфигурация → компоненты → HTTP. Сам ничего не делает, только собирает:
 *
 * <pre>
 * config     — откуда брать настройки
 * mq         — работа с MQ: соединения, операции над сообщениями, каталог очередей, кодек MQMessage
 * codec      — сообщение MQ ⇄ HTTP (заголовки X-MQ-* и тело); общий для API и для вызовов WireMock
 * responder  — листенеры: цикл MQ, обмен со стабом, реестр, файл
 * http       — Javalin: маршруты, доступ, ошибки, OpenAPI
 * </pre>
 */
public final class MqWorkbench {

    private static final Logger log = LoggerFactory.getLogger(MqWorkbench.class);

    private MqWorkbench() {}

    public static void main(String[] args) {
        AppConfig cfg;
        try {
            cfg = AppConfig.load(args);
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.err.println("Usage: --host=... --port=... --channel=... --qmgr=... "
                    + "[--user=... --password=... --api-port=8080 --api-token=... --responders=file.json "
                    + "--connect-timeout=10]");
            System.err.println("The same settings are read from MQ_HOST/MQ_PORT/MQ_CHANNEL/MQ_QMGR/MQ_USER/"
                    + "MQ_PASSWORD/API_PORT/API_TOKEN/RESPONDERS_FILE/MQ_CONNECT_TIMEOUT and from a .env file "
                    + "in the working directory.");
            System.exit(2);
            return;
        }

        MqConnectionFactory connections = new MqConnectionFactory(cfg);
        MqService mq = new MqService(connections);
        ResponderStore store = cfg.respondersFile() == null || cfg.respondersFile().isBlank()
                ? null
                : new ResponderStore(Path.of(cfg.respondersFile()));
        ResponderManager responders = new ResponderManager(connections, store);
        HttpApp http = new HttpApp(cfg, mq, new QueueDirectory(connections), responders);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            // незакоммиченные сообщения откатываются и остаются в очереди; файл респондеров не трогается
            responders.stopAll();
            connections.close();
        }, "responders-shutdown"));

        // сначала файл респондеров, потом HTTP: PUT, успевший раньше загрузки, записал бы в файл только
        // себя и стёр бы остальные. startFromStore не ждёт MQ — только запускает потоки
        responders.startFromStore();
        http.javalin().start(cfg.apiPort());

        log.info("mq-workbench {} — {} at {}:{} (channel {}), API port {}",
                BuildInfo.VERSION, cfg.qmgr(), cfg.host(), cfg.port(), cfg.channel(), cfg.apiPort());
        log.info("  Swagger UI: http://localhost:{}/swagger (spec: /openapi.json)", cfg.apiPort());
        if (store != null) {
            log.info("  responders are saved to {} and restored on start", store.file().toAbsolutePath());
        } else {
            log.warn("  responders live in memory only — set RESPONDERS_FILE to keep them across restarts");
        }
        if (http.tokenRequired()) {
            log.info("  API token required: Authorization: Bearer <API_TOKEN> (health checks and the docs stay open)");
        } else {
            log.warn("  NO API TOKEN — anyone who can reach this port can read, put and purge queues. "
                    + "Set API_TOKEN on any shared host.");
        }
        checkQueueManager(mq, cfg);
    }

    /**
     * Одна пробная попытка подключения в фоне, чтобы о неверных настройках MQ сказал лог при старте, а не
     * первый вызов API. Сервис стартует в любом случае: менеджер очередей может подняться позже.
     */
    private static void checkQueueManager(MqService mq, AppConfig cfg) {
        Thread t = new Thread(() -> {
            try {
                mq.ping();
                log.info("  connected to {} at {}:{}", cfg.qmgr(), cfg.host(), cfg.port());
            } catch (MqConnectionFactory.ConnectFailed e) {
                // подробности уже записал MqConnectionFactory
                log.warn("  the queue manager is not reachable yet; API calls answer 502 until it is");
            } catch (Exception e) {
                log.warn("  the queue manager answered with an error: {}", e.toString());
            }
        }, "mq-startup-check");
        t.setDaemon(true);
        t.start();
    }
}
