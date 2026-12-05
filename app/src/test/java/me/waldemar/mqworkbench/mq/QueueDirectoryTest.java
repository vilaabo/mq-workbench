package me.waldemar.mqworkbench.mq;

import com.ibm.mq.constants.MQConstants;
import com.ibm.mq.headers.pcf.PCFMessage;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Разбор ответов PCF на MQCMD_INQUIRE_Q — без менеджера очередей: ответы собраны вручную. */
class QueueDirectoryTest {

    private static PCFMessage local(String name, int depth, boolean getInhibited) {
        PCFMessage r = new PCFMessage(MQConstants.MQCMD_INQUIRE_Q);
        r.addParameter(MQConstants.MQCA_Q_NAME, name + " ".repeat(48 - name.length()));
        r.addParameter(MQConstants.MQIA_Q_TYPE, MQConstants.MQQT_LOCAL);
        r.addParameter(MQConstants.MQIA_CURRENT_Q_DEPTH, depth);
        r.addParameter(MQConstants.MQIA_MAX_Q_DEPTH, 5000);
        r.addParameter(MQConstants.MQIA_OPEN_INPUT_COUNT, 1);
        r.addParameter(MQConstants.MQIA_OPEN_OUTPUT_COUNT, 0);
        r.addParameter(MQConstants.MQIA_INHIBIT_GET,
                getInhibited ? MQConstants.MQQA_GET_INHIBITED : MQConstants.MQQA_GET_ALLOWED);
        r.addParameter(MQConstants.MQIA_INHIBIT_PUT, MQConstants.MQQA_PUT_ALLOWED);
        r.addParameter(MQConstants.MQCA_Q_DESC, "Orders" + " ".repeat(58));
        return r;
    }

    @Test
    void localQueuesCarryDepthAndFlags() {
        List<QueueDirectory.Queue> qs = QueueDirectory.fromPcf(new PCFMessage[]{
                local("DEV.QUEUE.2", 0, false), local("DEV.QUEUE.1", 42, true)});
        assertEquals(List.of("DEV.QUEUE.1", "DEV.QUEUE.2"), qs.stream().map(QueueDirectory.Queue::queue).toList());
        QueueDirectory.Queue q = qs.get(0);
        assertEquals("LOCAL", q.type());
        assertEquals(42, q.depth());
        assertEquals(5000, q.maxDepth());
        assertEquals(true, q.getInhibited());
        assertEquals(false, q.putInhibited());
        assertEquals("Orders", q.description(), "blank padding is trimmed");
        assertNull(q.target());
    }

    @Test
    void aliasAndRemoteQueuesShowTheirTarget() {
        PCFMessage alias = new PCFMessage(MQConstants.MQCMD_INQUIRE_Q);
        alias.addParameter(MQConstants.MQCA_Q_NAME, "APP.ALIAS");
        alias.addParameter(MQConstants.MQIA_Q_TYPE, MQConstants.MQQT_ALIAS);
        alias.addParameter(MQConstants.MQCA_BASE_Q_NAME, "APP.LOCAL");
        PCFMessage remote = new PCFMessage(MQConstants.MQCMD_INQUIRE_Q);
        remote.addParameter(MQConstants.MQCA_Q_NAME, "APP.REMOTE");
        remote.addParameter(MQConstants.MQIA_Q_TYPE, MQConstants.MQQT_REMOTE);
        remote.addParameter(MQConstants.MQCA_REMOTE_Q_NAME, "THEIR.Q");

        List<QueueDirectory.Queue> qs = QueueDirectory.fromPcf(new PCFMessage[]{remote, alias});
        assertEquals("ALIAS", qs.get(0).type());
        assertEquals("APP.LOCAL", qs.get(0).target());
        assertNull(qs.get(0).depth(), "aliases have no depth");
        assertEquals("REMOTE", qs.get(1).type());
        assertEquals("THEIR.Q", qs.get(1).target());
    }
}
