package me.waldemar.mqworkbench.codec;

import com.ibm.mq.MQMessage;
import com.ibm.mq.constants.MQConstants;
import me.waldemar.mqworkbench.mq.Messages;
import me.waldemar.mqworkbench.mq.PutOptions;
import me.waldemar.mqworkbench.mq.StoredMessage;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HttpCodecTest {

    private static final PutOptions DEFAULTS = new PutOptions(null, null, null, null, null, null, null, null,
            null, null, null, Map.of());

    private static Map<String, String> headers(String... pairs) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) m.put(pairs[i], pairs[i + 1]);
        return HttpCodec.caseInsensitive(m);
    }

    /** Сообщение, каким его отдал бы MQ: собрано и разобрано тем же кодом, что и в сервисе. */
    private static StoredMessage message(Map<String, String> props, String body) throws IOException {
        PutOptions opts = new PutOptions(MQConstants.MQMT_REQUEST, null, null, null,
                Messages.fromHex("0102"), Messages.fromHex("CAFE"), "REPLY.Q", null, 7, 1, 600, props);
        MQMessage m = Messages.build(body.getBytes(StandardCharsets.UTF_8), opts);
        m.seek(0);
        return Messages.parse(m, false);
    }

    // ---------- повторная отправка копированием заголовков ----------

    @Test
    void copiedResponseHeadersReproduceTheMessage() throws IOException {
        Map<String, String> props = new LinkedHashMap<>();
        props.put("operation", "CreateOrder");
        props.put("customer", "Иванов");         // не-ASCII значение — URL-кодируется в поштучном заголовке
        props.put("операция", "x");              // не-ASCII имя — годится только в X-MQ-Properties
        props.put("jms.Dst", "queue:///APP.Q");  // чужая папка
        StoredMessage original = message(props, "{\"a\":1}");

        PutOptions replay = HttpCodec.parsePutOptions(HttpCodec.caseInsensitive(
                HttpCodec.messageHeaders(original)));

        assertEquals(props, replay.usrProperties());
        assertEquals(MQConstants.MQMT_REQUEST, replay.messageType());
        assertEquals("REPLY.Q", replay.replyToQueue());
        assertEquals(7, replay.priority());
        assertEquals(1, replay.persistence());
        assertArrayEquals(original.correlationId(), replay.correlationId());
        assertEquals("MQSTR", replay.bodyFormat());
    }

    @Test
    void clientThatRecasesHeaderNamesDoesNotDuplicateProperties() throws IOException {
        StoredMessage original = message(Map.of("operation", "CreateOrder", "version", "2"), "x");
        // так шлёт Python urllib: X-Mq-Usr-Operation вместо X-MQ-Usr-operation
        Map<String, String> recased = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        HttpCodec.messageHeaders(original).forEach((k, v) -> {
            StringBuilder sb = new StringBuilder();
            for (String part : k.split("-")) {
                if (!sb.isEmpty()) sb.append('-');
                sb.append(Character.toUpperCase(part.charAt(0))).append(part.substring(1).toLowerCase());
            }
            recased.put(sb.toString(), v);
        });
        assertEquals(Map.of("operation", "CreateOrder", "version", "2"),
                HttpCodec.parsePutOptions(recased).usrProperties());
    }

    @Test
    void propertiesJsonWinsOverPerPropertyHeaders() {
        PutOptions o = HttpCodec.parsePutOptions(headers(
                "X-MQ-Usr-operation", "Old",
                "X-MQ-Usr-extra", "kept",
                "X-MQ-Properties", "{\"Operation\":\"New\"}"));
        assertEquals(Map.of("Operation", "New", "extra", "kept"), o.usrProperties());
    }

    @Test
    void encodedHeadersAreDecoded() {
        PutOptions o = HttpCodec.parsePutOptions(headers(
                "X-MQ-Usr-customer", "%D0%98%D0%B2%D0%B0%D0%BD%D0%BE%D0%B2",
                "X-MQ-Encoded-Headers", "x-mq-usr-customer"));
        assertEquals("Иванов", o.usrProperties().get("customer"));
    }

    // ---------- проверки ввода ----------

    @Test
    void invalidHeadersAreRejected() {
        assertThrows(BadInput.class, () -> HttpCodec.parsePutOptions(headers("X-MQ-Priority", "10")));
        assertThrows(BadInput.class, () -> HttpCodec.parsePutOptions(headers("X-MQ-Priority", "high")));
        assertThrows(BadInput.class, () -> HttpCodec.parsePutOptions(headers("X-MQ-Persistence", "3")));
        assertThrows(BadInput.class, () -> HttpCodec.parsePutOptions(headers("X-MQ-Format", "TOOLONGFMT")));
        assertThrows(BadInput.class, () -> HttpCodec.parsePutOptions(headers("X-MQ-Message-Type", "PING")));
        assertThrows(BadInput.class, () -> HttpCodec.parsePutOptions(headers("X-MQ-Message-Id", "AB".repeat(25))));
        assertThrows(BadInput.class, () -> HttpCodec.parsePutOptions(headers("X-MQ-Correlation-Id", "XYZ")));
        assertThrows(BadInput.class, () -> HttpCodec.parsePutOptions(headers("X-MQ-Properties", "[1]")));
        assertThrows(BadInput.class, () -> HttpCodec.parsePutOptions(headers("X-MQ-Properties", "{oops")));
        assertThrows(BadInput.class, () -> HttpCodec.parsePutOptions(headers("X-MQ-Reply-To-Queue", "Q".repeat(49))));
        assertThrows(BadInput.class, () -> HttpCodec.parsePutOptions(headers(
                "X-MQ-Format", "MQHRF2", "X-MQ-Usr-a", "b")));
        assertThrows(BadInput.class, () -> HttpCodec.parsePutOptions(headers(
                "X-MQ-Usr-a", "%zz", "X-MQ-Encoded-Headers", "X-MQ-Usr-a")));
    }

    @Test
    void parseIdPadsAndValidates() {
        assertEquals(24, HttpCodec.parseId("AB", "id").length);
        assertThrows(BadInput.class, () -> HttpCodec.parseId("", "id"));
        assertThrows(BadInput.class, () -> HttpCodec.parseId("next", "id"));
        assertThrows(BadInput.class, () -> HttpCodec.parseId("A".repeat(50), "id"));
        // MQMI_NONE/MQCI_NONE при поиске совпадают с любым сообщением
        assertThrows(BadInput.class, () -> HttpCodec.parseId("00", "id"));
        assertThrows(BadInput.class, () -> HttpCodec.parseId("0".repeat(48), "id"));
        assertEquals(24, HttpCodec.parseId("0001", "id").length);
        // JMS-форма из логов приложения
        String jms = "ID:414d5120514d31202020202020202020a1b2c3d4e5f60718";
        assertArrayEquals(HttpCodec.parseId(jms.substring(3), "id"), HttpCodec.parseId(jms, "id"));
        assertArrayEquals(HttpCodec.parseId("AB", "id"), HttpCodec.parseId("id:AB", "id"));
        assertArrayEquals(Messages.fromHex("AB"),
                HttpCodec.parsePutOptions(headers("X-MQ-Correlation-Id", "ID:AB")).correlationId());
    }

    @Test
    void persistenceAndExpiryTakeNamesAndUnits() {
        assertEquals(1, HttpCodec.parsePutOptions(headers("X-MQ-Persistence", "PERSISTENT")).persistence());
        assertEquals(0, HttpCodec.parsePutOptions(headers("X-MQ-Persistence", "not_persistent")).persistence());
        assertEquals(2, HttpCodec.parsePutOptions(headers("X-MQ-Persistence", "MQPER_PERSISTENCE_AS_Q_DEF")).persistence());
        assertEquals(1, HttpCodec.parsePutOptions(headers("X-MQ-Persistence", "1")).persistence());
        BadInput e = assertThrows(BadInput.class,
                () -> HttpCodec.parsePutOptions(headers("X-MQ-Persistence", "yes")));
        assertTrue(e.getMessage().contains("PERSISTENT (1)"), e.getMessage());

        assertEquals(300, HttpCodec.parseExpiry("300"));
        assertEquals(300, HttpCodec.parseExpiry("30s"));
        assertEquals(5, HttpCodec.parseExpiry("500ms"));
        assertEquals(3000, HttpCodec.parseExpiry("5m"));
        assertEquals(36_000, HttpCodec.parseExpiry("1H"));
        assertEquals(-1, HttpCodec.parseExpiry("unlimited"));
        assertEquals(-1, HttpCodec.parseExpiry("-1"));
        assertThrows(BadInput.class, () -> HttpCodec.parseExpiry("150ms"), "not a whole number of tenths");
        assertThrows(BadInput.class, () -> HttpCodec.parseExpiry("0s"));
        assertThrows(BadInput.class, () -> HttpCodec.parseExpiry("30 sec"));
        assertThrows(BadInput.class, () -> HttpCodec.parseExpiry("999999999h"));
    }

    @Test
    void bodyThatIsNotQuiteTextComesAsBytesInsteadOfLosingThem() throws IOException {
        // почти ASCII с парой байт Latin-1 в сообщении, помеченном UTF-8: нестрогое декодирование
        // заменило бы их на U+FFFD, а после DELETE исходных байт уже нигде нет
        byte[] stored = "order=42;name=José;city=São Paulo".getBytes(StandardCharsets.ISO_8859_1);
        MQMessage m = Messages.build(stored, DEFAULTS);
        m.seek(0);
        HttpCodec.HttpBody body = HttpCodec.httpBody(Messages.parse(m, false), false);
        assertEquals("application/octet-stream", body.contentType());
        assertArrayEquals(stored, body.bytes());

        MQMessage ok = Messages.build("José".getBytes(StandardCharsets.UTF_8), DEFAULTS);
        ok.seek(0);
        assertEquals("text/plain; charset=utf-8", HttpCodec.httpBody(Messages.parse(ok, false), false).contentType());
    }

    // ---------- тело ----------

    @Test
    void textIsTranscodedIntoTheTargetCcsid() {
        byte[] utf8 = "Привет".getBytes(StandardCharsets.UTF_8);
        PutOptions cp1251 = new PutOptions(null, null, 1251, null, null, null, null, null, null, null, null, Map.of());
        assertArrayEquals("Привет".getBytes(Charset.forName("windows-1251")),
                HttpCodec.requestBody(utf8, "text/plain; charset=utf-8", cp1251));
        assertSame(utf8, HttpCodec.requestBody(utf8, "application/json", DEFAULTS), "UTF-8 to 1208 is a no-op");
    }

    @Test
    void unknownCcsidIsRejectedInsteadOfMislabelled() {
        PutOptions odd = new PutOptions(null, null, 999999, null, null, null, null, null, null, null, null, Map.of());
        BadInput e = assertThrows(BadInput.class, () -> HttpCodec.requestBody("hi".getBytes(), "text/plain", odd));
        assertTrue(e.getMessage().contains("999999"), e.getMessage());
    }

    @Test
    void unrepresentableCharactersAreRejectedInsteadOfQuestionMarks() {
        PutOptions latin1 = new PutOptions(null, null, 819, null, null, null, null, null, null, null, null, Map.of());
        assertThrows(BadInput.class,
                () -> HttpCodec.requestBody("Привет".getBytes(StandardCharsets.UTF_8), "text/plain", latin1));
    }

    @Test
    void invalidTextIsRejectedButBinaryPassesThrough() {
        byte[] notUtf8 = {(byte) 0xC3, (byte) 0x28, 0x41};
        PutOptions cp1251 = new PutOptions(null, null, 1251, null, null, null, null, null, null, null, null, Map.of());
        assertThrows(BadInput.class, () -> HttpCodec.requestBody(notUtf8, "text/plain", cp1251));
        assertSame(notUtf8, HttpCodec.requestBody(notUtf8, "application/octet-stream", cp1251));
        PutOptions none = new PutOptions(null, "NONE", 1251, null, null, null, null, null, null, null, null, Map.of());
        assertSame(notUtf8, HttpCodec.requestBody(notUtf8, "text/plain", none));
        assertThrows(BadInput.class, () -> HttpCodec.requestBody("x".getBytes(), "text/plain; charset=klingon", cp1251));
    }

    // ---------- заголовки ответа ----------

    @Test
    void responseHeadersAreAlwaysValidHttp() throws IOException {
        Map<String, String> props = new LinkedHashMap<>();
        props.put("операция", "x");
        props.put("note", "line1\nline2");
        Map<String, String> h = HttpCodec.messageHeaders(message(props, "x"));

        for (Map.Entry<String, String> e : h.entrySet()) {
            assertTrue(e.getKey().matches("[!#$%&'*+.^_`|~0-9A-Za-z-]+"), "header name " + e.getKey());
            assertTrue(HttpCodec.isPrintableAscii(e.getValue()), e.getKey() + ": " + e.getValue());
        }
        assertFalse(h.keySet().stream().anyMatch(k -> k.contains("операция")));
        assertEquals("line1%0Aline2", h.get("X-MQ-Usr-note"));
        assertEquals("X-MQ-Usr-note", h.get(HttpCodec.ENCODED));
        assertTrue(h.get(HttpCodec.PROPERTIES).contains("\\u043E"), "JSON keeps the non-ASCII name escaped");
    }

    @Test
    void oversizedPropertiesDegradePredictably() throws IOException {
        Map<String, String> big = new LinkedHashMap<>();
        for (int i = 0; i < 40; i++) big.put("p" + i, "v".repeat(100));
        Map<String, String> h = HttpCodec.messageHeaders(message(big, "x"));
        assertNull(h.get("X-MQ-Usr-p0"), "per-property headers dropped first");
        assertTrue(h.containsKey(HttpCodec.PROPERTIES));
        assertTrue(h.containsKey(HttpCodec.PROPERTIES_OMITTED));

        Map<String, String> huge = new LinkedHashMap<>();
        for (int i = 0; i < 100; i++) huge.put("p" + i, "v".repeat(100));
        Map<String, String> h2 = HttpCodec.messageHeaders(message(huge, "x"));
        assertFalse(h2.containsKey(HttpCodec.PROPERTIES));
        assertTrue(h2.get(HttpCodec.PROPERTIES_OMITTED).startsWith("all property headers omitted"));
    }

    @Test
    void sniffsContentType() {
        assertEquals("application/json", HttpCodec.sniffContentType("  {\"a\":1}"));
        assertEquals("application/xml", HttpCodec.sniffContentType("\n<a/>"));
        assertEquals("text/plain", HttpCodec.sniffContentType("hello"));
    }
}
