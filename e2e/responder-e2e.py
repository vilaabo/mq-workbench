#!/usr/bin/env python3
"""E2E-тесты WireMock-респондера: mq-workbench (MQWB_URL, дефолт :18080), WireMock (WIREMOCK_URL,
дефолт :8888), IBM MQ в Docker. Токен сервиса, если он задан, — в MQWB_TOKEN. Сервис запущен с
--wiremock-url, равным WIREMOCK_URL (так делают e2e/run.sh и CI): один респондер создаётся без wiremockUrl."""
import json
import os
import time
import urllib.request
import urllib.error

MQWB = os.environ.get("MQWB_URL", "http://localhost:18080")
WM = os.environ.get("WIREMOCK_URL", "http://localhost:8888")
TOKEN = os.environ.get("MQWB_TOKEN")
PASS, FAIL = [], []


def call(base, method, path, body=None, headers=None, timeout=60):
    headers = dict(headers or {})
    if TOKEN and base == MQWB:  # токен — только сервису, не WireMock
        headers["Authorization"] = "Bearer " + TOKEN
    req = urllib.request.Request(base + path, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()


def hget(headers, name):
    for k, v in headers.items():
        if k.lower() == name.lower():
            return v
    return None


def check(name, cond, info=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + ("" if cond else f"  [{info}]"))


# --- подготовка: чистые очереди, чистый WireMock, стабы ---
# респондеры сохраняются в RESPONDERS_FILE: хвост от упавшего прогона мог пережить рестарт
for name in ("demo", "demo-default"):
    call(MQWB, "DELETE", f"/responders/{name}")
for q in ("DEV.QUEUE.1", "DEV.QUEUE.2", "DEV.QUEUE.3"):
    call(MQWB, "DELETE", f"/queues/{q}/messages")
call(WM, "DELETE", "/__admin/mappings")

stub_ok = {
    "request": {"urlPath": "/mq/CreateOrder", "method": "POST"},
    "response": {
        "status": 200,
        "jsonBody": {"result": "approved", "orderId": 42},
        "headers": {
            "Content-Type": "application/json",
            "X-MQ-Properties": '{"operation": "CreateOrderResponse"}',
            "X-MQ-Usr-orderStatus": "ACCEPTED",  # имя с заглавной буквой: регистр должен дойти до MQ
            "X-MQ-Priority": "7"
        },
    },
}
stub_silent = {
    "request": {"urlPath": "/mq/Silence", "method": "POST"},
    "response": {"status": 204},
}
stub_slow = {
    "request": {"urlPath": "/mq/Slow", "method": "POST"},
    "response": {"status": 200, "body": "late", "fixedDelayMilliseconds": 8000},
}
for stub in (stub_ok, stub_silent, stub_slow):
    st, _, bd = call(WM, "POST", "/__admin/mappings", json.dumps(stub).encode(),
                     {"Content-Type": "application/json"})
    assert st == 201, f"стаб не создался: {st} {bd[:200]}"

# 1. Создание респондера
cfg = {"name": "demo", "requestQueue": "DEV.QUEUE.2", "replyQueue": "DEV.QUEUE.3",
       "wiremockUrl": WM}
st, hd, bd = call(MQWB, "POST", "/responders", json.dumps(cfg).encode(),
                  {"Content-Type": "application/json"})
r = json.loads(bd)
check("создание респондера 201", st == 201 and r["name"] == "demo", f"{st} {bd[:300]}")
check("дефолты подставлены", r["pathTemplate"] == "/mq/{operation}"
      and r["operationProperty"] == "operation" and r["correlation"] == "auto", json.dumps(r)[:300])

time.sleep(1.5)
st, hd, bd = call(MQWB, "GET", "/responders/demo")
check("state RUNNING", json.loads(bd)["state"] == "RUNNING", bd[:200])

# 2. Дубликат имени -> 409, кривой конфиг -> 400
st, _, bd = call(MQWB, "POST", "/responders", json.dumps(cfg).encode(),
                 {"Content-Type": "application/json"})
check("дубликат -> 409", st == 409, f"{st} {bd[:200]}")
st, _, bd = call(MQWB, "POST", "/responders", json.dumps({"name": "bad"}).encode(),
                 {"Content-Type": "application/json"})
check("неполный конфиг -> 400", st == 400, f"{st} {bd[:200]}")

# 3. Полный round-trip через наш же /rpc (он играет роль конвейера)
st, hd, bd = call(MQWB, "POST", "/rpc?requestQueue=DEV.QUEUE.2&replyQueue=DEV.QUEUE.3&timeoutSeconds=30",
                  json.dumps({"loanId": 777}).encode(),
                  {"Content-Type": "application/json",
                   "X-MQ-Properties": '{"operation": "CreateOrder"}'})
ok = st == 200 and json.loads(bd) == {"result": "approved", "orderId": 42}
check("rpc через респондер: тело стаба", ok, f"{st} {bd[:300]}")
check("rpc через респондер: MsgType REPLY", hget(hd, "X-MQ-Message-Type") == "REPLY",
      hget(hd, "X-MQ-Message-Type"))
props = hget(hd, "X-MQ-Properties")
check("rpc через респондер: props из заголовка стаба",
      props is not None and json.loads(props).get("operation") == "CreateOrderResponse", props)
check("rpc через респондер: стаб задаёт MQMD как в POST", hget(hd, "X-MQ-Priority") == "7",
      hget(hd, "X-MQ-Priority"))
check("rpc через респондер: X-MQ-Usr-orderStatus от стаба -> свойство orderStatus (регистр сохранён)",
      props is not None and json.loads(props).get("orderStatus") == "ACCEPTED", props)

# 3b. Стаб получил сообщение в том же виде, что отдаёт GET: заголовки X-MQ-* по журналу самого WireMock
st, _, bd = call(WM, "GET", "/__admin/requests")
seen = [r["request"] for r in json.loads(bd).get("requests", []) if r["request"]["url"].startswith("/mq/CreateOrder")]


def first(v):  # WireMock пишет значение строкой, списком или {"values": [...]}, смотря по версии
    if isinstance(v, dict):
        v = v.get("values") or [""]
    return v[0] if isinstance(v, list) else v


got = {k.lower(): first(v) for k, v in (seen[0]["headers"] if seen else {}).items()}
check("стаб получил X-MQ-Usr-operation, X-MQ-Queue и X-MQ-Message-Type",
      got.get("x-mq-usr-operation") == "CreateOrder" and got.get("x-mq-queue") == "DEV.QUEUE.2"
      and got.get("x-mq-message-type") == "REQUEST", json.dumps(got)[:300])

# 4. corrId passthrough: rpc ставит MQRO_PASS_CORREL_ID, auto-режим респондера должен его уважить
corr = "BEEF".ljust(48, "0")
st, hd, bd = call(MQWB, "POST",
                  "/rpc?requestQueue=DEV.QUEUE.2&replyQueue=DEV.QUEUE.3&timeoutSeconds=30&correlation=corrId",
                  json.dumps({"loanId": 778}).encode(),
                  {"Content-Type": "application/json",
                   "X-MQ-Correlation-Id": corr,
                   "X-MQ-Properties": '{"operation": "CreateOrder"}'})
check("corrId passthrough (Report-флаги)", st == 200 and hget(hd, "X-MQ-Correlation-Id") == corr,
      f"{st} corr={hget(hd, 'X-MQ-Correlation-Id')}")

# 5. Стаб молчит (204) -> rpc таймаутится, у респондера silenced+1
st, hd, bd = call(MQWB, "POST", "/rpc?requestQueue=DEV.QUEUE.2&replyQueue=DEV.QUEUE.3&timeoutSeconds=3",
                  b"{}", {"Content-Type": "application/json",
                          "X-MQ-Properties": '{"operation": "Silence"}'})
check("204 от стаба -> rpc 504", st == 504, f"{st} {bd[:200]}")

# 6. Нет стаба под операцию -> WireMock 404 -> errors+1
call(MQWB, "POST", "/queues/DEV.QUEUE.2/messages", b'{"x":1}',
     {"Content-Type": "application/json", "X-MQ-Properties": '{"operation": "Nope"}'})
time.sleep(2)
st, hd, bd = call(MQWB, "GET", "/responders/demo")
stat = json.loads(bd)
check("статистика: received=4", stat["received"] == 4, json.dumps(stat)[:300])
check("статистика: replied=2", stat["replied"] == 2, json.dumps(stat)[:300])
check("статистика: silenced=1", stat["silenced"] == 1, json.dumps(stat)[:300])
# WireMock 404 «Request was not matched»: короткий lastError с ближайшим стабом, полный отчёт — в журнале
check("статистика: errors=1, lastError — «no WireMock stub matched» с ближайшим стабом",
      stat["errors"] == 1 and "no WireMock stub matched POST /mq/Nope" in (stat["lastError"] or "")
      and "closest stub" in (stat["lastError"] or ""), json.dumps(stat)[:300])

# 7. Журнал: исходы по каждому сообщению, на 404 — отчёт WireMock о ближайшем стабе
st, hd, bd = call(MQWB, "GET", "/responders/demo/journal")
journal = json.loads(bd) if st == 200 else []
check("журнал: исходы, новые первыми",
      [e["outcome"] for e in journal] == ["STUB_ERROR", "SILENCED", "REPLIED", "REPLIED"],
      [e.get("outcome") for e in journal])
nope = journal[0] if journal else {}
check("журнал: 404 с near-miss отчётом WireMock",
      (nope.get("stub") or {}).get("status") == 404
      and "Request was not matched" in ((nope.get("stub") or {}).get("bodyPreview") or ""),
      json.dumps(nope.get("stub"))[:300])
check("журнал: куда ушёл ответ", len(journal) > 2 and (journal[2].get("reply") or {}).get("queue") == "DEV.QUEUE.3",
      json.dumps(journal[2] if len(journal) > 2 else None)[:300])

# 8. PUT с той же конфигурацией — ничего не перезапускает, статистика на месте
started = stat["startedAt"]
st, hd, bd = call(MQWB, "PUT", "/responders/demo", json.dumps(cfg).encode(),
                  {"Content-Type": "application/json"})
same = json.loads(bd)
check("PUT того же конфига -> 200 без рестарта", st == 200 and same["startedAt"] == started
      and same["received"] == 4, f"{st} {bd[:300]}")

# 9. Сброс статистики и журнала
st, hd, bd = call(MQWB, "POST", "/responders/demo/reset")
check("reset обнуляет счётчики", st == 200 and json.loads(bd)["received"] == 0, f"{st} {bd[:200]}")
st, hd, bd = call(MQWB, "GET", "/responders/demo/journal")
check("reset очищает журнал", st == 200 and json.loads(bd) == [], bd[:200])

# 10. Опечатка в очереди -> сразу 404, а не вечный RECONNECTING
st, hd, bd = call(MQWB, "POST", "/responders", json.dumps(
    {"name": "ghost", "requestQueue": "NO.SUCH.QUEUE", "wiremockUrl": WM}).encode(),
                  {"Content-Type": "application/json"})
check("несуществующая requestQueue -> 404", st == 404
      and json.loads(bd).get("details") == "MQRC_UNKNOWN_OBJECT_NAME", f"{st} {bd[:200]}")

# 11. DELETE посреди обработки: сообщение не теряется, а возвращается в очередь
call(MQWB, "POST", "/queues/DEV.QUEUE.2/messages", b'{"slow":true}',
     {"Content-Type": "application/json", "X-MQ-Properties": '{"operation": "Slow"}'})
time.sleep(1.5)  # респондер забрал сообщение и ждёт стаб (задержка 8 с)
t0 = time.time()
st, hd, bd = call(MQWB, "DELETE", "/responders/demo")
check("удаление 200, STOPPED", st == 200 and json.loads(bd)["state"] == "STOPPED", f"{st} {bd[:200]}")
check("удаление не ждёт медленный стаб", time.time() - t0 < 5, f"{time.time() - t0:.1f}s")
st, hd, bd = call(MQWB, "GET", "/queues/DEV.QUEUE.2/messages")
msgs = json.loads(bd)["messages"]
check("сообщение в обработке вернулось в очередь",
      len(msgs) == 1 and (msgs[0].get("properties") or {}).get("operation") == "Slow", bd[:300])

# 12. После удаления очередь больше никто не читает
call(MQWB, "POST", "/queues/DEV.QUEUE.2/messages", b'{"after":"delete"}',
     {"Content-Type": "application/json", "X-MQ-Properties": '{"operation": "CreateOrder"}'})
time.sleep(2)
st, hd, bd = call(MQWB, "GET", "/queues/DEV.QUEUE.2/messages")
check("после удаления очередь не читается", json.loads(bd)["depth"] == 2, bd[:200])
st, hd, bd = call(MQWB, "GET", "/responders/demo")
check("удалённый респондер -> 404", st == 404, f"{st}")
st, hd, bd = call(MQWB, "GET", "/responders")
# на общем стенде у команды могут быть свои респондеры — проверяем только свой
check("demo нет в списке", all(r["name"] != "demo" for r in json.loads(bd)), bd[:200])

# 13. Респондер без wiremockUrl отвечает через WireMock сервиса (--wiremock-url / WIREMOCK_URL).
# DEV.QUEUE.2 после шагов 11-12 не пуста — этот слушает DEV.QUEUE.1
cfg_default = {"requestQueue": "DEV.QUEUE.1", "replyQueue": "DEV.QUEUE.3"}
st, hd, bd = call(MQWB, "PUT", "/responders/demo-default", json.dumps(cfg_default).encode(),
                  {"Content-Type": "application/json"})
r = json.loads(bd) if st in (200, 201) else {}
check("респондер без wiremockUrl -> 201", st == 201, f"{st} {bd[:300]}")
check("в ответе PUT — WireMock сервиса", r.get("wiremockUrl") == WM, json.dumps(r)[:300])
st, hd, bd = call(MQWB, "POST", "/rpc?requestQueue=DEV.QUEUE.1&replyQueue=DEV.QUEUE.3&timeoutSeconds=30",
                  json.dumps({"loanId": 779}).encode(),
                  {"Content-Type": "application/json",
                   "X-MQ-Properties": '{"operation": "CreateOrder"}'})
check("rpc через респондер без wiremockUrl: тело стаба",
      st == 200 and json.loads(bd) == {"result": "approved", "orderId": 42}, f"{st} {bd[:300]}")
st, hd, current = call(MQWB, "GET", "/responders/demo-default")
got = json.loads(current) if st == 200 else {}
check("GET показывает действующий wiremockUrl", got.get("wiremockUrl") == WM, json.dumps(got)[:300])
st, hd, bd = call(MQWB, "GET", "/responders/demo-default/journal")
journal = json.loads(bd) if st == 200 else []
check("журнал: стаб вызван по адресу WireMock сервиса",
      bool(journal) and (journal[0].get("stub") or {}).get("url") == WM + "/mq/CreateOrder",
      json.dumps(journal[0].get("stub") if journal else None)[:300])
# вывод GET обратно в PUT и повтор тела без wiremockUrl — без рестарта: счётчики и журнал на месте
st, hd, bd = call(MQWB, "PUT", "/responders/demo-default", current, {"Content-Type": "application/json"})
back = json.loads(bd) if st == 200 else {}
check("PUT вывода GET -> 200 без рестарта", st == 200 and back.get("startedAt") == got.get("startedAt")
      and back.get("replied") == 1, f"{st} {bd[:300]}")
st, hd, bd = call(MQWB, "PUT", "/responders/demo-default", json.dumps(cfg_default).encode(),
                  {"Content-Type": "application/json"})
again = json.loads(bd) if st == 200 else {}
check("повтор PUT без wiremockUrl -> 200 без рестарта", st == 200 and again.get("startedAt") == got.get("startedAt")
      and again.get("replied") == 1, f"{st} {bd[:300]}")
st, hd, bd = call(MQWB, "DELETE", "/responders/demo-default")
check("респондер без wiremockUrl удалён", st == 200, f"{st} {bd[:200]}")

# --- уборка ---
for q in ("DEV.QUEUE.1", "DEV.QUEUE.2", "DEV.QUEUE.3"):
    call(MQWB, "DELETE", f"/queues/{q}/messages")

print(f"\n=== {len(PASS)} passed, {len(FAIL)} failed ===")
if FAIL:
    print("FAILED:", *FAIL, sep="\n  ")
    raise SystemExit(1)
