#!/usr/bin/env bash
# Полный e2e-прогон на своей машине: IBM MQ и WireMock в контейнерах, сервис из свежей сборки, оба набора.
#
#   ./e2e/run.sh                 # docker
#   DOCKER=podman ./e2e/run.sh   # podman
#   KEEP=1 ./e2e/run.sh          # не удалять контейнеры после прогона (для разбора)
#
# Нужны docker или podman, JDK 21, python3 и curl. Порты MQ и WireMock слушают только 127.0.0.1.
set -euo pipefail
cd "$(dirname "$0")/.."

DOCKER=${DOCKER:-docker}
MQ_IMAGE=${MQ_IMAGE:-icr.io/ibm-messaging/mq:latest}
WM_IMAGE=${WM_IMAGE:-wiremock/wiremock:3.13.2}
MQ_PORT=${MQ_PORT:-11414}
WM_PORT=${WM_PORT:-8888}
API_PORT=${API_PORT:-18080}
NAME=mqwb-e2e
LOG=$(mktemp -t mqwb-e2e.XXXXXX.log)
PID=

# shellcheck disable=SC2329  # вызывается из trap EXIT
cleanup() {
  if [ -n "$PID" ]; then kill "$PID" 2>/dev/null || true; fi
  if [ "${KEEP:-0}" != 1 ]; then
    "$DOCKER" rm -f "$NAME-mq" "$NAME-wiremock" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

"$DOCKER" rm -f "$NAME-mq" "$NAME-wiremock" >/dev/null 2>&1 || true
echo "== starting IBM MQ ($MQ_IMAGE) and WireMock ($WM_IMAGE)"
"$DOCKER" run -d --name "$NAME-mq" -e LICENSE=accept -e MQ_QMGR_NAME=QM1 -e MQ_APP_PASSWORD=passw0rd \
  -p "127.0.0.1:$MQ_PORT:1414" "$MQ_IMAGE" >/dev/null
"$DOCKER" run -d --name "$NAME-wiremock" -p "127.0.0.1:$WM_PORT:8080" "$WM_IMAGE" >/dev/null

echo "== building the service"
./gradlew -q shadowJar

echo "== starting mq-workbench on :$API_PORT (log: $LOG)"
java -Xmx256m -jar app/build/libs/mq-workbench.jar --host=localhost --port="$MQ_PORT" \
  --channel=DEV.APP.SVRCONN --qmgr=QM1 --user=app --password=passw0rd --api-port="$API_PORT" \
  --wiremock-url="http://localhost:$WM_PORT" >"$LOG" 2>&1 &
PID=$!

echo "== waiting for the queue manager (up to 3 min)"
ready=0
for i in $(seq 1 90); do
  if curl -sf "http://localhost:$API_PORT/health/ready" >/dev/null; then ready=1; echo "ready after $((i * 2)) s"; break; fi
  sleep 2
done
if [ "$ready" != 1 ]; then
  echo "the service or the queue manager did not come up"
  tail -40 "$LOG"
  "$DOCKER" logs --tail 40 "$NAME-mq" || true
  exit 1
fi

# пользователю app в dev-образе не хватает прав на PCF — без них GET /queues проверялся бы только по ветке 403;
# алиас DEV.ALIAS -> DEV.QUEUE.1 нужен проверкам работы через алиас
echo "== granting app the PCF permissions GET /queues needs, defining DEV.ALIAS"
"$DOCKER" exec -i "$NAME-mq" bash -c 'runmqsc QM1' >/dev/null <<'MQSC'
SET AUTHREC OBJTYPE(QMGR) PRINCIPAL('app') AUTHADD(DSP)
SET AUTHREC PROFILE('SYSTEM.ADMIN.COMMAND.QUEUE') OBJTYPE(QUEUE) PRINCIPAL('app') AUTHADD(PUT,INQ,DSP)
SET AUTHREC PROFILE('SYSTEM.DEFAULT.MODEL.QUEUE') OBJTYPE(QUEUE) PRINCIPAL('app') AUTHADD(GET,INQ,DSP)
SET AUTHREC PROFILE('DEV.**') OBJTYPE(QUEUE) PRINCIPAL('app') AUTHADD(DSP)
DEFINE QALIAS(DEV.ALIAS) TARGET(DEV.QUEUE.1) REPLACE
MQSC

export MQWB_URL="http://localhost:$API_PORT" WIREMOCK_URL="http://localhost:$WM_PORT"
status=0
echo "== e2e/e2e.py";           python3 e2e/e2e.py || status=1
echo "== e2e/responder-e2e.py"; python3 e2e/responder-e2e.py || status=1
echo "service log: $LOG"
exit "$status"
