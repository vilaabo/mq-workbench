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

    /**
     * Сообщение с RFH2, как его записал бы чужой продюсер: папки — готовым XML.
     * nameValueLength == null — настоящая длина папки, иначе — подставленная (битый заголовок).
     */
    private static MQMessage withRfh2(String folderXml, Integer nameValueLength, String body) throws IOException {
        byte[] folder = folderXml.getBytes(StandardCharsets.UTF_8);
        byte[] padded = new byte[(folder.length + 3) / 4 * 4];
        java.util.Arrays.fill(padded, (byte) ' ');
        System.arraycopy(folder, 0, padded, 0, folder.length);
        MQMessage m = new MQMessage();
        m.format = MQConstants.MQFMT_RF_HEADER_2;
        m.characterSet = 1208;
        m.writeString(MQConstants.MQRFH_STRUC_ID);
        m.writeInt(MQConstants.MQRFH_VERSION_2);
        m.writeInt(MQConstants.MQRFH_STRUC_LENGTH_FIXED_2 + 4 + padded.length);
        m.writeInt(m.encoding);
        m.writeInt(1208);
        m.writeString(MQConstants.MQFMT_STRING);
        m.writeInt(MQConstants.MQRFH_NONE);
        m.writeInt(1208);
        m.writeInt(nameValueLength != null ? nameValueLength : padded.length);
        m.write(padded);
        m.write(body.getBytes(StandardCharsets.UTF_8));
        m.seek(0);
        return m;
    }

    @Test
    void badTypedPropertyValueDoesNotBreakTheMessage() throws IOException {
        // парсер IBM бросает на таком NumberFormatException: раньше это роняло browse всей страницы (400),
        // теряло забранное сообщение и вешало респондера в цикле переподключения
        String xml = "<usr><n dt='i4'>abc</n><padded dt='i4'> 5 </padded><b dt='bin.hex'>0a0b</b>"
                + "<ok>v</ok></usr>";
        StoredMessage m = Messages.parse(withRfh2(xml, null, "body"), false);
        assertEquals("abc", m.properties().get("n"), "unparsable typed value comes as written");
        assertEquals("v", m.properties().get("ok"));
        assertEquals("0A0B", m.properties().get("b"), "bin.hex as hex, not [B@...");
        assertEquals("body", new String(m.body(), StandardCharsets.UTF_8));
    }

    @Test
    void corruptRfh2LengthFallsBackToTheRawMessage() throws IOException {
        // отрицательная NameValueLength — NegativeArraySizeException внутри парсера IBM
        MQMessage raw = withRfh2("<usr><a>1</a></usr>", -8, "body");
        int total = raw.getMessageLength();
        StoredMessage m = Messages.parse(raw, false);
        assertEquals("MQHRF2", m.bodyFormat(), "header left in the body, described by the MQMD");
        assertEquals(total, m.body().length);
        assertTrue(m.properties().isEmpty());
    }

    @Test
    void exactDecodingRefusesWhatLenientDecodingWouldMangle() {
        // один байт Latin-1 на 40 символов — меньше 5% «мусора», поэтому превью считает это текстом
        String text = "order=42; customer=José; city=Sao Paulo";
        byte[] latin1InUtf8 = text.getBytes(StandardCharsets.ISO_8859_1);
        assertEquals(text.replace('é', '�'),
                Messages.tryDecodeText(latin1InUtf8, 1208, MQConstants.MQENC_NATIVE), "preview may replace");
        assertNull(Messages.decodeTextExactly(latin1InUtf8, 1208, MQConstants.MQENC_NATIVE), "the body may not");
        assertEquals(text, Messages.decodeTextExactly(latin1InUtf8, 819, MQConstants.MQENC_NATIVE));
        assertEquals("", Messages.decodeTextExactly(new byte[0], 1208, MQConstants.MQENC_NATIVE));
    }

    @Test
    void idsAndFormatsArePadded() {
        assertEquals(24, Messages.padId(new byte[3]).length);
        assertEquals("MQSTR   ", Messages.padFormat("MQSTR"));
        assertEquals(MQConstants.MQFMT_NONE, Messages.padFormat("none"));
    }
}
