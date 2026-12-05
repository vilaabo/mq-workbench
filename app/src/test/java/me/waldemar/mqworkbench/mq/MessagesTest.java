package me.waldemar.mqworkbench.mq;

import com.ibm.mq.MQMessage;
import com.ibm.mq.constants.MQConstants;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Кодек MQMessage: сборка и разбор в памяти, без менеджера очередей. */
class MessagesTest {

    private static StoredMessage roundTrip(byte[] body, PutOptions opts) throws IOException {
        MQMessage m = Messages.build(body, opts);
        m.seek(0);
        return Messages.parse(m, false);
    }

    @Test
    void propertiesTravelInRfh2AndTheBodyComesBackClean() throws IOException {
        PutOptions opts = new PutOptions(null, null, null, null, null, null, null, null, null, null, null,
                Map.of("operation", "CreateOrder", "mcd.Msd", "jms_text"));
        StoredMessage m = roundTrip("<a/>".getBytes(StandardCharsets.UTF_8), opts);
        assertEquals("MQHRF2", m.mqmdFormat());
        assertEquals("MQSTR", m.bodyFormat());
        assertEquals(Map.of("operation", "CreateOrder", "mcd.Msd", "jms_text"), m.properties());
        assertEquals("<a/>", new String(m.body(), StandardCharsets.UTF_8));
        assertEquals(4, m.bodyLength(), "bodyLength excludes the RFH2 header");
    }

    @Test
    void plainMessageHasNoHeader() throws IOException {
        PutOptions opts = new PutOptions(MQConstants.MQMT_REQUEST, null, 1251, null,
                Messages.fromHex("AB"), null, "R.Q", null, null, null, null, Map.of());
        byte[] body = "Тест".getBytes("windows-1251");
        StoredMessage m = roundTrip(body, opts);
        assertEquals("MQSTR", m.mqmdFormat());
        assertEquals(1251, m.bodyCharacterSet());
        assertArrayEquals(body, m.body());
        assertEquals("Тест", Messages.tryDecodeText(m.body(), m.bodyCharacterSet(), m.bodyEncoding()));
        assertEquals("R.Q", m.replyToQueue());
        assertEquals(24, m.messageId().length);
    }

    @Test
    void syntheticDeadLetterKeysAreNotWrittenBack() throws IOException {
        PutOptions opts = new PutOptions(null, null, null, null, null, null, null, null, null, null, null,
                Map.of("dlh.Reason", "MQRC_Q_FULL", "operation", "x"));
        assertEquals(Map.of("operation", "x"), roundTrip("b".getBytes(), opts).properties());
    }

    @Test
    void charsetLookupIsStrictForWritingAndLenientForReading() {
        assertNull(Messages.charsetOrNull(999999, MQConstants.MQENC_NATIVE));
        assertEquals(StandardCharsets.UTF_8, Messages.charsetFor(999999, MQConstants.MQENC_NATIVE));
        assertEquals(StandardCharsets.UTF_16LE, Messages.charsetOrNull(1200, MQConstants.MQENC_INTEGER_REVERSED));
        assertEquals(StandardCharsets.UTF_16BE, Messages.charsetOrNull(1200, MQConstants.MQENC_INTEGER_NORMAL));
        assertEquals("windows-1251", Messages.charsetOrNull(1251, MQConstants.MQENC_NATIVE).name());
    }

    @Test
    void binaryBodiesAreNotMistakenForText() {
        byte[] blob = new byte[256];
        for (int i = 0; i < blob.length; i++) blob[i] = (byte) i;
        assertNull(Messages.tryDecodeText(blob, 1208, MQConstants.MQENC_NATIVE));
        assertTrue(Messages.tryDecodeText("ok\r\n".getBytes(), 1208, MQConstants.MQENC_NATIVE).startsWith("ok"));
    }

    @Test
    void idsAndFormatsArePadded() {
        assertEquals(24, Messages.padId(new byte[3]).length);
        assertEquals("MQSTR   ", Messages.padFormat("MQSTR"));
        assertEquals(MQConstants.MQFMT_NONE, Messages.padFormat("none"));
    }
}
