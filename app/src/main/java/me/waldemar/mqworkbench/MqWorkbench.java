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
import java.util.Arrays;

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
        if (Arrays.asList(args).contains("--help") || Arrays.asList(args).contains("-h")) {
            System.out.print(AppConfig.usage());
            System.exit(0);
            return;
        }
        AppConfig cfg;
        try {
            cfg = AppConfig.load(args);
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.err.println();
            System.err.print(AppConfig.usage());
            System.exit(2);
            return;
        }

        MqConnectionFactory connections = new MqConnectionFactory(cfg);
        MqService mq = new MqService(connections);
        ResponderStore store = cfg.respondersFile() == null || cfg.respondersFile().isBlank()
                ? null
                : new ResponderStore(Path.of(cfg.respondersFile()));
        ResponderManager responders = new ResponderManager(connections, store, cfg.wiremockUrl());
        HttpApp http = new HttpApp(cfg, mq, new QueueDirectory(connections), responders);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            // незакоммиченные сообщения откатываются и остаются в очереди; файл респондеров не трогается
            responders.stopAll();
            connections.close();
        }, "responders-shutdown"));

        // файл респондеров читается до HTTP (PUT, успевший раньше загрузки, стёр бы остальные), а их потоки
        // стартуют после открытия порта: экземпляр, которому порт не достался, не заберёт чужих сообщений.
        // startFromStore не ждёт MQ — только запускает потоки
        try {
            responders.startFromStore(() -> http.start(cfg.apiPort()));
        } catch (HttpApp.PortInUse | ResponderStore.MissingWiremockUrl e) {
            // одна строка вместо трассы; проверка MQ ещё не запущена, респондеры — тоже, файл не тронут
            log.error(e.getMessage());
            System.exit(1);
            return;
        }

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
        if (cfg.wiremockUrl() != null) checkWiremock(cfg.wiremockUrl());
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

    /**
     * То же для WIREMOCK_URL: опечатка в адресе видна в логе сразу, а не в STUB_UNAVAILABLE у каждого
     * респондера. Проверка та же, что при создании респондера: ответил хоть чем-то — адрес верный.
     */
    private static void checkWiremock(String url) {
        Thread t = new Thread(() -> {
            String problem = ResponderManager.wiremockProblem(url);
            if (problem == null) {
                log.info("  WireMock at {} (WIREMOCK_URL) answers; responders without their own wiremockUrl call it",
                        url);
            } else {
                log.warn("  WireMock at {} (WIREMOCK_URL) did not answer ({}); responders without their own "
                        + "wiremockUrl keep requests in the queue until it does", url, problem);
            }
        }, "wiremock-startup-check");
        t.setDaemon(true);
        t.start();
    }
}
