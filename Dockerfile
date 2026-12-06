# syntax=docker/dockerfile:1
# Образ собирается из исходников: на стенде не нужен JDK, достаточно Docker.
#   docker build -t mq-workbench .                      версия из gradle.properties
#   docker build --build-arg VERSION=1.4.1 -t ... .     так собирает релиз (версия из тега)

FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
# сначала только то, от чего зависят Gradle и библиотеки, — этот слой переиспользуется, пока они не меняются
COPY gradlew gradle.properties settings.gradle.kts ./
COPY gradle gradle
COPY app/build.gradle.kts app/
RUN --mount=type=cache,target=/root/.gradle ./gradlew --no-daemon -q :app:dependencies > /dev/null
COPY app/src app/src
ARG VERSION
RUN --mount=type=cache,target=/root/.gradle \
    ./gradlew --no-daemon -q shadowJar ${VERSION:+-Pversion=$VERSION} \
    && cp app/build/libs/mq-workbench.jar /mq-workbench.jar

FROM eclipse-temurin:21-jre
LABEL org.opencontainers.image.title="mq-workbench" \
      org.opencontainers.image.description="HTTP workbench for IBM MQ: manual queue work and WireMock-backed responders" \
      org.opencontainers.image.source="https://github.com/vilaabo/mq-workbench" \
      org.opencontainers.image.licenses="MIT"
# не root; /app — рабочий каталог (клиент MQ пишет туда mqjms.log и FFDC), /data — файл респондеров
RUN useradd --system --uid 10001 --home-dir /app --shell /usr/sbin/nologin mqwb \
    && mkdir -p /app /data && chown mqwb /app /data
WORKDIR /app
COPY --from=build /mq-workbench.jar /app/mq-workbench.jar
USER 10001
# респондеры переживают пересоздание контейнера, если на /data смонтирован том
ENV RESPONDERS_FILE=/data/responders.json \
    API_PORT=8080
EXPOSE 8080
# liveness, а не readiness: недоступный менеджер очередей — не повод перезапускать сервис
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --start-interval=2s --retries=3 \
    CMD curl -fsS -o /dev/null "http://127.0.0.1:${API_PORT}/health/live" || exit 1
# java — PID 1 и сам получает SIGTERM: респондеры откатывают незавершённое сообщение в очередь.
# Дополнительные опции JVM — через JAVA_TOOL_OPTIONS
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-XX:+ExitOnOutOfMemoryError", "-jar", "/app/mq-workbench.jar"]
