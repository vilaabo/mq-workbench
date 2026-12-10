package me.waldemar.mqworkbench.responder;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;

/**
 * Файл респондеров (--responders / RESPONDERS_FILE): JSON-массив конфигураций. Читается при старте
 * и перезаписывается после каждого изменения через API — на общем стенде респондеры переживают рестарт.
 * Конфигурации хранятся такими, какими их задали: без wiremockUrl — значит «WireMock сервиса», и после
 * смены WIREMOCK_URL и рестарта такие респондеры зовут новый адрес.
 *
 * Запись атомарная (временный файл + move): падение посреди записи не оставит полфайла. Если при старте
 * что-то из файла не принято, исходник сначала копируется в .bak — первая же запись не сотрёт чужую правку.
 */
public final class ResponderStore {

    private static final Logger log = LoggerFactory.getLogger(ResponderStore.class);

    private final Path file;
    private final ObjectMapper json = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(SerializationFeature.INDENT_OUTPUT)
            .serializationInclusion(JsonInclude.Include.NON_NULL)
            .build();

    public ResponderStore(Path file) {
        this.file = file;
    }

    public Path file() {
        return file;
    }

    /**
     * В файле есть респондеры без wiremockUrl, а сервис запущен без WIREMOCK_URL. Это не битые записи, а
     * сервис запущен не так: пропусти их как битые — первая же запись через API стёрла бы их из файла.
     * Поэтому сервис не стартует, а файл остаётся как был. Сообщение — готовая строка для лога.
     */
    public static final class MissingWiremockUrl extends IllegalStateException {
        MissingWiremockUrl(Path file, List<String> names) {
            super("Cannot start: " + file + " has responders without wiremockUrl (" + String.join(", ", names)
                    + "). They call the service's WireMock, but the service started without WIREMOCK_URL. "
                    + "Start it with WIREMOCK_URL=<url> (--wiremock-url), or add wiremockUrl to those entries. "
                    + "The file is not changed.");
        }
    }

    /**
     * Записи, которые удалось разобрать, — как они записаны (wiremockUrl не подставляется). Запись без
     * wiremockUrl годится, только если у сервиса есть WireMock (defaultWiremockUrl не null), иначе —
     * {@link MissingWiremockUrl}. Отсутствующий файл — пустой набор, а не ошибка.
     */
    List<ResponderConfig> load(String defaultWiremockUrl) {
        if (!Files.exists(file)) {
            log.info("Responders file {} does not exist yet; it will be created on the first change", file);
            return List.of();
        }
        JsonNode root;
        try {
            root = json.readTree(file.toFile());
        } catch (IOException e) {
            log.error("Cannot parse responders file {}: {}", file, e.getMessage());
            backup();
            return List.of();
        }
        if (root == null || !root.isArray()) {
            log.error("Responders file {} must contain a JSON array of configurations", file);
            backup();
            return List.of();
        }
        List<ResponderConfig> configs = new ArrayList<>();
        List<String> needWiremock = new ArrayList<>();
        boolean rejected = false;
        for (JsonNode node : root) {
            try {
                ResponderConfig cfg = json.treeToValue(node, ResponderConfig.class).normalized();
                if (cfg.wiremockUrl() == null && defaultWiremockUrl == null) {
                    needWiremock.add(cfg.name() == null ? "(no name)" : cfg.name());
                    continue;
                }
                cfg.withDefaultWiremockUrl(defaultWiremockUrl).validate();
                configs.add(cfg);
            } catch (Exception e) {
                rejected = true;
                log.error("Skipped a responder entry in {}: {}", file, e.getMessage());
            }
        }
        // до backup и до любой записи: сервис не стартует, файл не тронут
        if (!needWiremock.isEmpty()) throw new MissingWiremockUrl(file, needWiremock);
        if (rejected) backup();
        return configs;
    }

    /** Перезаписывает файл текущим набором, по имени. Сбой записи логируется, но не роняет операцию API. */
    void save(Collection<ResponderConfig> configs) {
        List<ResponderConfig> sorted = configs.stream()
                .sorted(Comparator.comparing(ResponderConfig::name))
                .toList();
        try {
            Path dir = file.toAbsolutePath().getParent();
            if (dir != null) Files.createDirectories(dir);
            Path tmp = Files.createTempFile(dir, file.getFileName().toString(), ".tmp");
            try {
                json.writeValue(tmp.toFile(), sorted);
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } finally {
                Files.deleteIfExists(tmp);
            }
        } catch (IOException e) {
            log.error("Cannot write responders file {} — the change is live but will not survive a restart: {}",
                    file, e.toString());
        }
    }

    private void backup() {
        Path bak = file.resolveSibling(file.getFileName() + "."
                + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")) + ".bak");
        try {
            Files.copy(file, bak, StandardCopyOption.REPLACE_EXISTING);
            log.warn("Original responders file saved as {} before it is rewritten", bak);
        } catch (IOException e) {
            log.error("Cannot back up responders file {}: {}", file, e.toString());
        }
    }
}
