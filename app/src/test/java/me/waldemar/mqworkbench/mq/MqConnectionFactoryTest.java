package me.waldemar.mqworkbench.mq;

import com.ibm.mq.MQException;
import com.ibm.mq.constants.MQConstants;
import me.waldemar.mqworkbench.config.AppConfig;
import org.junit.jupiter.api.Test;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Ошибка подключения — понятным текстом: что не так и какую настройку сервиса проверить. */
class MqConnectionFactoryTest {

    private static final AppConfig CFG =
            new AppConfig("mq.example", 1414, "DEV.APP.SVRCONN", "QM1", "app", "secret", 0, null, null, 7);

    private static String explain(int reason, Throwable cause) {
        return MqConnectionFactory.explain(new MQException(MQConstants.MQCC_FAILED, reason, null, cause), CFG);
    }

    @Test
    void networkFailuresSayWhatHappened() {
        assertTrue(explain(MQConstants.MQRC_HOST_NOT_AVAILABLE, new SocketTimeoutException("Connect timed out"))
                .contains("no answer within 7 s"));
        assertTrue(explain(MQConstants.MQRC_HOST_NOT_AVAILABLE,
                new Exception("wrapper", new ConnectException("Connection refused")))
                .contains("nothing is listening on port 1414"), "the cause is found deeper in the chain");
        assertTrue(explain(MQConstants.MQRC_HOST_NOT_AVAILABLE, new UnknownHostException("mq.example"))
                .contains("mq.example does not resolve"));
        assertTrue(explain(MQConstants.MQRC_HOST_NOT_AVAILABLE,
                new Exception("CC=2;RC=2538;AMQ9205: The host name supplied is not valid."))
                .contains("mq.example does not resolve"), "what the MQ client really says");
        String text = explain(MQConstants.MQRC_HOST_NOT_AVAILABLE, null);
        assertTrue(text.startsWith("Cannot connect to queue manager QM1 at mq.example:1414 (channel DEV.APP.SVRCONN)"),
                text);
        assertTrue(text.contains("not in your request"), text);
    }

    @Test
    void rejectedCredentialsAreTheServicesNotTheCallers() {
        String text = explain(MQConstants.MQRC_NOT_AUTHORIZED, null);
        assertTrue(text.contains("credentials of this service (MQ_USER app)") && text.contains("MQ_PASSWORD"), text);
        assertTrue(explain(MQConstants.MQRC_UNKNOWN_CHANNEL_NAME, null).contains("no channel DEV.APP.SVRCONN"));
        assertTrue(explain(MQConstants.MQRC_Q_MGR_NAME_ERROR, null).contains("Check MQ_QMGR"));
        assertTrue(explain(2999, null).contains("RC=2999"));
    }

    @Test
    void connectingToAClosedPortFailsWithAnExplanation() {
        // настоящий клиент MQ: порт 1 на localhost закрыт — отказ сразу, без брокера
        AppConfig closed = new AppConfig("127.0.0.1", 1, "CH", "QM1", null, null, 0, null, null, 2);
        MqConnectionFactory.ConnectFailed e = assertThrows(MqConnectionFactory.ConnectFailed.class,
                () -> new MqConnectionFactory(closed).connect());
        assertEquals(MQConstants.MQRC_HOST_NOT_AVAILABLE, e.reasonCode);
        assertTrue(e.explanation().contains("nothing is listening on port 1"), e.explanation());
        assertEquals("2", System.getProperty(MqConnectionFactory.CONNECT_TIMEOUT_PROPERTY));
    }
}
