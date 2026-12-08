package me.waldemar.mqworkbench.codec;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.ibm.mq.constants.MQConstants;
import me.waldemar.mqworkbench.mq.Messages;
import me.waldemar.mqworkbench.mq.PutOptions;
import me.waldemar.mqworkbench.mq.StoredMessage;

import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Сообщение MQ ⇄ HTTP: заголовки X-MQ-* и тело. Чистые функции без Javalin — их можно проверить без сервера.
 *
 * Правило симметрии: заголовки, которые выдаёт {@link #messageHeaders}, принимает {@link #parsePutOptions},
 * поэтому копирование заголовков прочитанного сообщения в новый POST воспроизводит его.
 */
public final class HttpCodec {

    public static final String USR_PREFIX = "X-MQ-Usr-";
    public static final String PROP_PREFIX = "X-MQ-Prop-";
    public static final String PROPERTIES = "X-MQ-Properties";
    public static final String ENCODED = "X-MQ-Encoded-Headers";
    public static final String PROPERTIES_OMITTED = "X-MQ-Properties-Omitted";

    public static final int MAX_ID_HEX_CHARS = 48;
    public static final int MAX_FORMAT_CHARS = 8;
    public static final int MAX_NAME_CHARS = 48;
    /** Запас к лимиту заголовков ответа: свыше него свойства деградируют предсказуемо. */
    public static final int PROPERTY_HEADER_BUDGET = 6 * 1024;

    /** JSON для значений HTTP-заголовков: только ASCII, не-ASCII символы экранируются \\uXXXX. */
    public static final ObjectMapper HEADER_JSON = JsonMapper.builder().enable(JsonWriteFeature.ESCAPE_NON_ASCII).build();

    /** Допустимое имя HTTP-заголовка (token из RFC 9110). */
    private static final Pattern TOKEN = Pattern.compile("[!#$%&'*+.^_`|~0-9A-Za-z-]+");

    private HttpCodec() {}

    /** Имена HTTP-заголовков регистронезависимы — так и ищем. */
    public static Map<String, String> caseInsensitive(Map<String, String> headers) {
        Map<String, String> m = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        m.putAll(headers);
        return m;
    }

    // ---------- запрос ----------

    /** Заголовки, которые принимает отправка сообщения (кроме X-MQ-Usr-* / X-MQ-Prop-*). Документация — в OpenApiDocs. */
    public static final List<String> REQUEST_HEADERS = List.of(
            "X-MQ-Message-Type", "X-MQ-Format", "X-MQ-Character-Set", "X-MQ-Encoding", "X-MQ-Message-Id",
            "X-MQ-Correlation-Id", "X-MQ-Reply-To-Queue", "X-MQ-Reply-To-Queue-Manager", "X-MQ-Priority",
            "X-MQ-Persistence", "X-MQ-Expiry", PROPERTIES, ENCODED);

    /**
     * Заголовки, которые бывают только в ответе (чтение сообщения, /rpc, запрос к стабу). При отправке они
     * молча игнорируются: копирование всех заголовков прочитанного сообщения должно по-прежнему работать.
     */
    public static final List<String> RESPONSE_ONLY_HEADERS = List.of(
            "X-MQ-Mqmd-Format", "X-MQ-Put-DateTime", "X-MQ-User-Id", "X-MQ-Put-Appl-Name", "X-MQ-Body-Truncated",
            PROPERTIES_OMITTED, "X-MQ-Request-Message-Id", "X-MQ-Operation", "X-MQ-Queue");

    /**
     * Неизвестный X-MQ-* заголовок — 400 с подсказкой: X-MQ-ReplyToQ или X-MQ-Priorty иначе молча
     * пропускаются, и сообщение уходит без ReplyToQ или с приоритетом по умолчанию.
     */
    public static void rejectUnknownHeaders(Map<String, String> headers) {
        for (String name : headers.keySet()) {
            if (!startsWithIgnoreCase(name, "X-MQ-")) continue;
            if (startsWithIgnoreCase(name, USR_PREFIX) || startsWithIgnoreCase(name, PROP_PREFIX)) continue;
            if (containsIgnoreCase(REQUEST_HEADERS, name) || containsIgnoreCase(RESPONSE_ONLY_HEADERS, name)) continue;
            String alias = MQMD_NAMES.get(name.substring("X-MQ-".length()).replaceAll("[-_]", "")
                    .toLowerCase(Locale.ROOT));
            String hint = alias != null ? " Did you mean " + alias + "?" : DidYouMean.hint(name, REQUEST_HEADERS);
            throw new BadInput(BadInput.Kind.UNKNOWN_NAME, "Unknown header " + name + "." + hint
                    + " Message properties go in X-MQ-Usr-<name>, X-MQ-Prop-<folder.name> or " + PROPERTIES
                    + "; the MQMD headers are: " + String.join(", ", REQUEST_HEADERS));
        }
    }

    /** Имена полей MQMD (как в RFHUtil и документации IBM) → наш заголовок: для подсказки в ошибке. */
    private static final Map<String, String> MQMD_NAMES = Map.of(
            "msgid", "X-MQ-Message-Id",
            "correlid", "X-MQ-Correlation-Id",
            "replytoq", "X-MQ-Reply-To-Queue",
            "replytoqmgr", "X-MQ-Reply-To-Queue-Manager",
            "msgtype", "X-MQ-Message-Type",
            "codedcharsetid", "X-MQ-Character-Set",
            "ccsid", "X-MQ-Character-Set",
            "charset", "X-MQ-Character-Set");

    private static boolean containsIgnoreCase(List<String> names, String name) {
        for (String n : names) {
            if (n.equalsIgnoreCase(name)) return true;
        }
        return false;
    }

    /**
     * Параметры отправки из заголовков запроса (карта — регистронезависимая, см. {@link #caseInsensitive}).
     * Значения, перечисленные в X-MQ-Encoded-Headers, URL-декодируются — так их отдаёт чтение.
     */
    public static PutOptions parsePutOptions(Map<String, String> headers) {
        Set<String> encoded = encodedNames(headers.get(ENCODED));

        Map<String, String> props = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : headers.entrySet()) {
            String name = e.getKey();
            // X-MQ-Usr-<имя> — свойство папки usr, X-MQ-Prop-<папка.имя> — свойство чужой папки
            if (startsWithIgnoreCase(name, USR_PREFIX)) {
                props.put(name.substring(USR_PREFIX.length()), decode(name, e.getValue(), encoded));
            } else if (startsWithIgnoreCase(name, PROP_PREFIX)) {
                props.put(name.substring(PROP_PREFIX.length()), decode(name, e.getValue(), encoded));
            }
        }
        // HTTP-клиенты вправе менять регистр ИМЁН заголовков (urllib шлёт X-Mq-Usr-Operation), а имена
        // свойств в MQ регистрозависимы. JSON в ЗНАЧЕНИИ X-MQ-Properties регистр сохраняет всегда и
        // перекрывает одноимённые поштучные заголовки без учёта регистра — иначе реплей через такой клиент
        // положил бы и operation, и Operation.
        String propsJson = headers.get(PROPERTIES);
        if (propsJson != null && !propsJson.isBlank()) {
            JsonNode node;
            try {
                node = HEADER_JSON.readTree(propsJson);
            } catch (JsonProcessingException e) {
                throw new BadInput(PROPERTIES + ": invalid JSON — " + e.getOriginalMessage());
            }
            if (!node.isObject()) throw new BadInput(PROPERTIES + " must be a JSON object with string values");
            node.fields().forEachRemaining(f -> {
                props.keySet().removeIf(k -> k.equalsIgnoreCase(f.getKey()));
                props.put(f.getKey(), f.getValue().isValueNode() ? f.getValue().asText() : f.getValue().toString());
            });
        }

        String format = decode("X-MQ-Format", headers.get("X-MQ-Format"), encoded);
        if (format != null && !format.isBlank()) {
            if (format.trim().length() > MAX_FORMAT_CHARS) {
                throw new BadInput("X-MQ-Format: at most " + MAX_FORMAT_CHARS + " characters, got "
                        + format.trim().length());
            }
            if (Messages.padFormat(format).equals(MQConstants.MQFMT_RF_HEADER_2) && !props.isEmpty()) {
                throw new BadInput("X-MQ-Format: MQHRF2 conflicts with properties (X-MQ-Usr-*, X-MQ-Prop-*, "
                        + "X-MQ-Properties) — the RFH2 header is built automatically; set MQHRF2 only when the "
                        + "body already contains a complete RFH2");
            }
        }

        Integer priority = headerInt(headers, "X-MQ-Priority");
        if (priority != null && (priority < 0 || priority > 9)) {
            throw new BadInput("X-MQ-Priority must be between 0 and 9, got: " + priority);
        }
        Integer persistence = parsePersistence(headers.get("X-MQ-Persistence"));

        return new PutOptions(
                parseMessageType(headers.get("X-MQ-Message-Type")),
                format,
                headerInt(headers, "X-MQ-Character-Set"),
                headerInt(headers, "X-MQ-Encoding"),
                headerHex(headers, "X-MQ-Message-Id"),
                headerHex(headers, "X-MQ-Correlation-Id"),
                objectName(headers, encoded, "X-MQ-Reply-To-Queue"),
                objectName(headers, encoded, "X-MQ-Reply-To-Queue-Manager"),
                priority,
                persistence,
                parseExpiry(headers.get("X-MQ-Expiry")),
                props);
    }

    private static final java.util.regex.Pattern EXPIRY = java.util.regex.Pattern.compile("(-?\\d+)\\s*(ms|s|m|h)?");

    /** 0/1/2 или имя: NOT_PERSISTENT, PERSISTENT, AS_Q_DEF (с префиксом MQPER_ тоже). */
    static Integer parsePersistence(String s) {
        if (s == null || s.isBlank()) return null;
        String v = s.trim().toUpperCase(Locale.ROOT);
        if (v.startsWith("MQPER_")) v = v.substring("MQPER_".length());
        Integer persistence = switch (v) {
            case "0", "NOT_PERSISTENT", "NON_PERSISTENT" -> 0;
            case "1", "PERSISTENT" -> 1;
            case "2", "AS_Q_DEF", "PERSISTENCE_AS_Q_DEF" -> 2;
            default -> null;
        };
        if (persistence == null) {
            throw new BadInput("X-MQ-Persistence must be NOT_PERSISTENT (0), PERSISTENT (1) or AS_Q_DEF "
                    + "(2, the queue default), got: " + s);
        }
        return persistence;
    }

    /**
     * Срок жизни в десятых долях секунды, как MQMD Expiry, или с единицей: 500ms, 30s, 5m, 1h; -1 или
     * unlimited — бессрочно.
     */
    static Integer parseExpiry(String s) {
        if (s == null || s.isBlank()) return null;
        String v = s.trim().toLowerCase(Locale.ROOT);
        if (v.equals("unlimited")) return -1;
        java.util.regex.Matcher m = EXPIRY.matcher(v);
        if (!m.matches()) {
            throw new BadInput("X-MQ-Expiry must be tenths of a second (300 = 30 s), a duration like 500ms, 30s, "
                    + "5m or 1h, or -1 / unlimited, got: " + s);
        }
        long n;
        try {
            n = Long.parseLong(m.group(1));
        } catch (NumberFormatException e) {
            throw new BadInput("X-MQ-Expiry is too large: " + s);
        }
        String unit = m.group(2);
        if (unit != null && n <= 0) {
            throw new BadInput("X-MQ-Expiry with a unit must be positive, got: " + s + " (use -1 for unlimited)");
        }
        long tenths = unit == null ? n : switch (unit) {
            case "ms" -> {
                if (n % 100 != 0) {
                    throw new BadInput("X-MQ-Expiry: MQ counts expiry in tenths of a second, so " + s
                            + " cannot be set exactly; use a multiple of 100ms");
                }
                yield n / 100;
            }
            case "s" -> n * 10;
            case "m" -> n * 600;
            default -> n * 36_000;
        };
        if (tenths > Integer.MAX_VALUE || tenths < -1) {
            throw new BadInput("X-MQ-Expiry must be -1 (unlimited) or 0.." + Integer.MAX_VALUE
                    + " tenths of a second, got: " + s);
        }
        return (int) tenths;
    }

    /**
     * Тело запроса в байтах сообщения. Binary (Content-Type application/octet-stream или X-MQ-Format: NONE)
     * уходит байт-в-байт; текст перекодируется из кодировки запроса в целевой CCSID — строго: битый текст,
     * неизвестный CCSID или символы, которых в нём нет, дают 400, а не молча испорченное сообщение.
     */
    public static byte[] requestBody(byte[] raw, String contentType, PutOptions opts) {
        boolean binary = contentType != null
                && contentType.toLowerCase(Locale.ROOT).startsWith("application/octet-stream");
        if (opts.bodyFormat() != null && Messages.padFormat(opts.bodyFormat()).equals(MQConstants.MQFMT_NONE)) {
            binary = true;
        }
        if (binary || raw.length == 0) return raw;

        Charset from = contentTypeCharset(contentType, true);
        int ccsid = opts.characterSet() != null ? opts.characterSet() : 1208;
        int encoding = opts.encoding() != null ? opts.encoding() : MQConstants.MQENC_NATIVE;
        Charset to = Messages.charsetOrNull(ccsid, encoding);
        if (to == null) {
            throw new BadInput("X-MQ-Character-Set: CCSID " + ccsid + " is not supported here; send the body as "
                    + "application/octet-stream to put the bytes as they are");
        }
        if (from.equals(to)) return raw;

        String text;
        try {
            text = from.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(raw)).toString();
        } catch (CharacterCodingException e) {
            throw new BadInput("The body is not valid " + from.name() + " text; declare its charset in "
                    + "Content-Type, or send application/octet-stream to put the bytes as they are");
        }
        try {
            ByteBuffer out = to.newEncoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .encode(CharBuffer.wrap(text));
            byte[] bytes = new byte[out.remaining()];
            out.get(bytes);
            return bytes;
        } catch (CharacterCodingException e) {
            throw new BadInput("The body contains characters that CCSID " + ccsid + " (" + to.name()
                    + ") cannot represent; pick another X-MQ-Character-Set, e.g. 1208 (UTF-8)");
        }
    }

    /**
     * Кодировка из Content-Type; без charset — UTF-8. strict: незнакомое имя — 400; иначе — тоже UTF-8
     * (для ответов стабов, где отказ ничего не даст).
     */
    public static Charset contentTypeCharset(String contentType, boolean strict) {
        if (contentType != null) {
            int i = contentType.toLowerCase(Locale.ROOT).indexOf("charset=");
            if (i >= 0) {
                String cs = contentType.substring(i + "charset=".length()).trim();
                int semi = cs.indexOf(';');
                if (semi >= 0) cs = cs.substring(0, semi);
                cs = cs.replace("\"", "").trim();
                try {
                    return Charset.forName(cs);
                } catch (Exception e) {
                    if (strict) throw new BadInput("Content-Type: unsupported charset '" + cs + "'");
                }
            }
        }
        return StandardCharsets.UTF_8;
    }

    public static Integer parseMessageType(String s) {
        if (s == null || s.isBlank()) return null;
        String t = s.trim();
        try {
            return Integer.parseInt(t);
        } catch (NumberFormatException ignored) {
            // не число — пробуем символьное имя
        }
        return switch (t.toUpperCase(Locale.ROOT)) {
            case "DATAGRAM" -> MQConstants.MQMT_DATAGRAM;
            case "REQUEST" -> MQConstants.MQMT_REQUEST;
            case "REPLY" -> MQConstants.MQMT_REPLY;
            case "REPORT" -> MQConstants.MQMT_REPORT;
            default -> throw new BadInput(
                    "X-MQ-Message-Type must be DATAGRAM, REQUEST, REPLY, REPORT or a number, got: " + s);
        };
    }

    /** MsgId/CorrelId из пути или параметра: hex до 48 символов, дополняется нулями до 24 байт. */
    public static byte[] parseId(String s, String what) {
        String trimmed = withoutIdPrefix(s == null ? "" : s.trim());
        if (trimmed.isEmpty()) throw new BadInput(what + " must not be empty");
        if (trimmed.length() > MAX_ID_HEX_CHARS) {
            throw new BadInput(what + ": at most " + MAX_ID_HEX_CHARS + " hex characters (24 bytes), got "
                    + trimmed.length());
        }
        byte[] id;
        try {
            id = Messages.padId(Messages.fromHex(trimmed));
        } catch (IllegalArgumentException e) {
            throw new BadInput(what + " must be a hex string of up to " + MAX_ID_HEX_CHARS
                    + " characters, got: " + s);
        }
        requireNonZeroId(id, what);
        return id;
    }

    /** JMS пишет идентификаторы как ID:414d51…: префикс принимается, чтобы id можно было скопировать из лога. */
    static String withoutIdPrefix(String id) {
        return id.regionMatches(true, 0, "ID:", 0, 3) ? id.substring(3) : id;
    }

    /**
     * Нулевой MsgId/CorrelId (MQMI_NONE/MQCI_NONE) MQ при поиске считает «любой»: DELETE .../messages/00
     * забрал бы первое попавшееся сообщение, а фильтр по нему ничего бы не фильтровал.
     */
    public static void requireNonZeroId(byte[] id, String what) {
        for (byte b : id) {
            if (b != 0) return;
        }
        String hint = what.toLowerCase(Locale.ROOT).contains("correlation")
                ? ". A message without a CorrelId cannot be selected by CorrelId"
                : "";
        throw new BadInput(what + " is all zeros: MQ treats an all-zero id as \"match any message\", so it "
                + "cannot select one" + hint);
    }

    // ---------- ответ ----------

    /**
     * Заголовки одного сообщения: MQMD и свойства, по порядку. Не-ASCII значения URL-кодируются и
     * перечисляются в X-MQ-Encoded-Headers. Свойства — поштучно (если имя годится в имя заголовка) и
     * целиком в X-MQ-Properties; при перерасходе бюджета — X-MQ-Properties-Omitted.
     */
    public static Map<String, String> messageHeaders(StoredMessage m) {
        return messageHeaders(m, Map.of());
    }

    /** То же плюс дополнительные заголовки (респондер добавляет X-MQ-Operation и X-MQ-Queue) — по тем же правилам. */
    public static Map<String, String> messageHeaders(StoredMessage m, Map<String, String> extra) {
        Map<String, String> out = new LinkedHashMap<>();
        List<String> encoded = new ArrayList<>();
        extra.forEach((name, value) -> put(out, encoded, name, value));
        put(out, encoded, "X-MQ-Message-Id", Messages.hex(m.messageId()));
        put(out, encoded, "X-MQ-Correlation-Id", Messages.hex(m.correlationId()));
        put(out, encoded, "X-MQ-Message-Type", Messages.messageTypeName(m.messageType()));
        // X-MQ-Format симметричен POST-у: это формат ТЕЛА; формат MQMD на проводе (MQHRF2/MQDEAD) — отдельно
        put(out, encoded, "X-MQ-Format", m.bodyFormat());
        put(out, encoded, "X-MQ-Mqmd-Format", m.mqmdFormat());
        put(out, encoded, "X-MQ-Character-Set", String.valueOf(m.bodyCharacterSet()));
        put(out, encoded, "X-MQ-Encoding", String.valueOf(m.bodyEncoding()));
        put(out, encoded, "X-MQ-Priority", String.valueOf(m.priority()));
        put(out, encoded, "X-MQ-Persistence", String.valueOf(m.persistence()));
        put(out, encoded, "X-MQ-Expiry", String.valueOf(m.expiry()));
        put(out, encoded, "X-MQ-Put-DateTime", m.putDateTime());
        put(out, encoded, "X-MQ-Reply-To-Queue", m.replyToQueue());
        put(out, encoded, "X-MQ-Reply-To-Queue-Manager", m.replyToQueueManager());
        put(out, encoded, "X-MQ-User-Id", m.userId());
        put(out, encoded, "X-MQ-Put-Appl-Name", m.putApplicationName());
        if (m.bodyTruncated()) out.put("X-MQ-Body-Truncated", "true");
        putProperties(out, encoded, m.properties());
        if (!encoded.isEmpty()) out.put(ENCODED, String.join(",", encoded));
        return out;
    }

    private static void putProperties(Map<String, String> out, List<String> encoded, Map<String, String> props) {
        if (props.isEmpty()) return;
        String json;
        try {
            json = HEADER_JSON.writeValueAsString(props);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Map<String,String> always serializes", e);
        }

        Map<String, String> perProperty = new LinkedHashMap<>();
        List<String> perPropertyEncoded = new ArrayList<>();
        int perPropertySize = 0;
        for (Map.Entry<String, String> e : props.entrySet()) {
            // имя свойства, негодное в имя заголовка (кириллица, пробел), остаётся только в X-MQ-Properties
            if (!TOKEN.matcher(e.getKey()).matches()) continue;
            String name = (e.getKey().contains(".") ? PROP_PREFIX : USR_PREFIX) + e.getKey();
            String value = e.getValue();
            if (!isPrintableAscii(value)) {
                value = URLEncoder.encode(value, StandardCharsets.UTF_8);
                perPropertyEncoded.add(name);
            }
            perProperty.put(name, value);
            perPropertySize += name.length() + value.length() + 4;
        }

        int jsonSize = PROPERTIES.length() + json.length() + 4;
        if (jsonSize + perPropertySize <= PROPERTY_HEADER_BUDGET) {
            out.putAll(perProperty);
            encoded.addAll(perPropertyEncoded);
            out.put(PROPERTIES, json);
        } else if (jsonSize <= PROPERTY_HEADER_BUDGET) {
            out.put(PROPERTIES, json);
            out.put(PROPERTIES_OMITTED, "per-property headers omitted (header budget)");
        } else {
            out.put(PROPERTIES_OMITTED, "all property headers omitted (header budget); use GET /queues/{queue}/messages");
        }
    }

    /** Тело сообщения в HTTP: Content-Type и байты. */
    public record HttpBody(String contentType, byte[] bytes) {}

    /**
     * Тело сообщения для HTTP — одинаково для ответа API и для запроса в WireMock: текст перекодируется
     * в UTF-8 с Content-Type по содержимому, бинарь (и raw=true) — байты как есть, application/octet-stream.
     */
    public static HttpBody httpBody(StoredMessage m, boolean raw) {
        if (!raw) {
            String text = Messages.decodeTextExactly(m.body(), m.bodyCharacterSet(), m.bodyEncoding());
            if (text != null) {
                return new HttpBody(sniffContentType(text) + "; charset=utf-8", text.getBytes(StandardCharsets.UTF_8));
            }
        }
        return new HttpBody("application/octet-stream", m.body());
    }

    public static String sniffContentType(String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (Character.isWhitespace(c)) continue;
            if (c == '{' || c == '[') return "application/json";
            if (c == '<') return "application/xml";
            break;
        }
        return "text/plain";
    }

    public static boolean isPrintableAscii(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c > 0x7E) return false;
        }
        return true;
    }

    // ---------- служебное ----------

    private static void put(Map<String, String> out, List<String> encoded, String name, String value) {
        if (value == null || value.isEmpty()) return;
        if (isPrintableAscii(value)) {
            out.put(name, value);
        } else {
            out.put(name, URLEncoder.encode(value, StandardCharsets.UTF_8));
            encoded.add(name);
        }
    }

    private static Set<String> encodedNames(String header) {
        if (header == null || header.isBlank()) return Set.of();
        return Arrays.stream(header.split(","))
                .map(s -> s.trim().toLowerCase(Locale.ROOT))
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toSet());
    }

    private static String decode(String name, String value, Set<String> encoded) {
        if (value == null || !encoded.contains(name.toLowerCase(Locale.ROOT))) return value;
        try {
            return URLDecoder.decode(value, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw new BadInput(name + " is listed in " + ENCODED + " but is not valid URL encoding: " + value);
        }
    }

    /** Имя очереди или менеджера: MQ обрезал бы длинное молча — лучше 400. */
    private static String objectName(Map<String, String> headers, Set<String> encoded, String name) {
        String v = decode(name, headers.get(name), encoded);
        if (v == null || v.isBlank()) return null;
        String t = v.trim();
        if (t.length() > MAX_NAME_CHARS) {
            throw new BadInput(name + ": at most " + MAX_NAME_CHARS + " characters, got " + t.length());
        }
        return t;
    }

    private static boolean startsWithIgnoreCase(String name, String prefix) {
        return name.length() > prefix.length() && name.regionMatches(true, 0, prefix, 0, prefix.length());
    }

    private static Integer headerInt(Map<String, String> headers, String name) {
        String s = headers.get(name);
        if (s == null || s.isBlank()) return null;
        try {
            return Integer.parseInt(s.trim());
        } catch (NumberFormatException e) {
            throw new BadInput(name + " must be a number, got: " + s);
        }
    }

    private static byte[] headerHex(Map<String, String> headers, String name) {
        String s = headers.get(name);
        if (s == null || s.isBlank()) return null;
        String trimmed = withoutIdPrefix(s.trim());
        if (trimmed.length() > MAX_ID_HEX_CHARS) {
            // молча обрезать нельзя: клиент получил бы 201 с идентификатором, о котором не просил
            throw new BadInput(name + ": at most " + MAX_ID_HEX_CHARS + " hex characters (24 bytes), got "
                    + trimmed.length());
        }
        try {
            return Messages.fromHex(trimmed);
        } catch (IllegalArgumentException e) {
            throw new BadInput(name + " must be a hex string, got: " + s);
        }
    }
}
