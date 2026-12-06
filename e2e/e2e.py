#!/usr/bin/env python3
"""E2E-тесты mq-workbench против IBM MQ (Docker, см. README «Тестирование»).

Запуск: сервис на MQWB_URL (дефолт http://localhost:18080), очереди DEV.QUEUE.1..3 пусты.
Если сервис запущен с API_TOKEN, передайте тот же токен в MQWB_TOKEN.
"""
import json
import os
import threading
import time
import urllib.request
import urllib.error

BASE = os.environ.get("MQWB_URL", "http://localhost:18080")
TOKEN = os.environ.get("MQWB_TOKEN")
PASS, FAIL = [], []


def call(method, path, body=None, headers=None, timeout=40):
    headers = dict(headers or {})
    if TOKEN:
        headers["Authorization"] = "Bearer " + TOKEN
    req = urllib.request.Request(BASE + path, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()


def hget(headers, name):
    """Имена HTTP-заголовков регистронезависимы."""
    for k, v in headers.items():
        if k.lower() == name.lower():
            return v
    return None


def by_id(browse_body, msg_id):
    for m in json.loads(browse_body)["messages"]:
        if m["messageId"] == msg_id:
            return m
    return None


def check(name, cond, info=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + ("" if cond else f"  [{info}]"))


# --- очистка перед стартом ---
for q in ("DEV.QUEUE.1", "DEV.QUEUE.2", "DEV.QUEUE.3"):
    call("DELETE", f"/queues/{q}/messages")

# 0. health: liveness в MQ не ходит, readiness — ходит; /health — устаревший синоним readiness
st, hd, bd = call("GET", "/health/live")
check("health live 200", st == 200 and json.loads(bd).get("status") == "ok", f"{st} {bd[:200]}")
st, hd, bd = call("GET", "/health/ready")
ready = json.loads(bd) if st == 200 else {}
st2, _, bd2 = call("GET", "/health")
check("health ready 200 with qmgr, /health the same",
      st == 200 and ready.get("qmgr") == "QM1" and st2 == 200 and json.loads(bd2).get("qmgr") == "QM1",
      f"{st} {bd[:200]} / {st2} {bd2[:200]}")

# 1. PUT простого JSON
st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages",
                  json.dumps({"orderId": 42}).encode(), {"Content-Type": "application/json"})
r1 = json.loads(bd)
check("put json 201", st == 201 and len(r1.get("messageId", "")) == 48, f"{st} {bd[:200]}")

# 2. PUT с RFH2-свойствами (X-MQ-Properties сохраняет регистр имён) + XML-телом + CorrelId
corr = "CAFEBABE".ljust(48, "0")
st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages",
                  "<req><customer>Иванов</customer></req>".encode(),
                  {"Content-Type": "application/xml",
                   "X-MQ-Properties": '{"operation": "CreateOrder", "version": "2"}',
                   "X-MQ-Correlation-Id": corr,
                   "X-MQ-Message-Type": "REQUEST",
                   "X-MQ-Reply-To-Queue": "DEV.QUEUE.3",
                   "X-MQ-Priority": "5"})
r2 = json.loads(bd)
check("put rfh2 201", st == 201, f"{st} {bd[:200]}")
check("put rfh2 correlId echoed", r2.get("correlationId") == corr, r2.get("correlationId"))

# 3. BROWSE (порядок может быть приоритетным — ищем по messageId)
st, hd, bd = call("GET", "/queues/DEV.QUEUE.1/messages")
br = json.loads(bd)
check("browse 200, depth 2", st == 200 and br["depth"] == 2 and br["returned"] == 2, bd[:300])
mp = by_id(bd, r1["messageId"])   # простое сообщение
mr = by_id(bd, r2["messageId"])   # сообщение с RFH2
check("browse находит оба", mp is not None and mr is not None, bd[:300])
check("browse plain MQSTR без props", mp["mqmdFormat"] == "MQSTR" and mp["properties"] is None,
      json.dumps(mp)[:200])
check("browse plain preview json", mp["bodyPreview"] == '{"orderId": 42}', mp.get("bodyPreview"))
check("browse rfh2 MQHRF2 -> MQSTR", mr["mqmdFormat"] == "MQHRF2" and mr["bodyFormat"] == "MQSTR",
      f'{mr.get("mqmdFormat")}/{mr.get("bodyFormat")}')
check("browse rfh2 usr props (точный регистр)", mr["properties"] == {"operation": "CreateOrder", "version": "2"},
      json.dumps(mr.get("properties")))
check("browse rfh2 body clean xml", mr["bodyPreview"] == "<req><customer>Иванов</customer></req>",
      mr.get("bodyPreview"))
check("browse rfh2 type REQUEST prio 5", mr["messageType"] == "REQUEST" and mr["priority"] == 5,
      f'{mr.get("messageType")}/{mr.get("priority")}')

# 4. GET одного сообщения по msgId
st, hd, bd = call("GET", f"/queues/DEV.QUEUE.1/messages/{r2['messageId']}")
check("get one 200 xml", st == 200 and bd.decode() == "<req><customer>Иванов</customer></req>", f"{st} {bd[:200]}")
check("get one content-type xml", (hget(hd, "Content-Type") or "").startswith("application/xml"),
      hget(hd, "Content-Type"))
check("get one X-MQ-Usr header", hget(hd, "X-MQ-Usr-operation") == "CreateOrder",
      hget(hd, "X-MQ-Usr-operation"))
props_hdr = hget(hd, "X-MQ-Properties")
check("get one X-MQ-Properties header", props_hdr is not None
      and json.loads(props_hdr) == {"operation": "CreateOrder", "version": "2"}, props_hdr)
check("get one X-MQ-Correlation-Id", hget(hd, "X-MQ-Correlation-Id") == corr, hget(hd, "X-MQ-Correlation-Id"))
check("get one X-MQ-Format = формат тела", hget(hd, "X-MQ-Format") == "MQSTR", hget(hd, "X-MQ-Format"))
check("get one X-MQ-Mqmd-Format = MQHRF2", (hget(hd, "X-MQ-Mqmd-Format") or "").strip() == "MQHRF2",
      hget(hd, "X-MQ-Mqmd-Format"))

# 4b. ?raw=true отдаёт тело без перекодировки (заголовки уже сняты, свойства — в X-MQ-*)
st, hd, bd = call("GET", f"/queues/DEV.QUEUE.1/messages/{r2['messageId']}?raw=true")
check("raw=true отдаёт чистое тело", st == 200 and bd.decode() == "<req><customer>Иванов</customer></req>"
      and (hget(hd, "Content-Type") or "").startswith("application/octet-stream"),
      f"{st} {bd[:60]} ct={hget(hd, 'Content-Type')}")

# 4c. Реплей через properties: dotted-ключи возвращаются в родные папки, не в usr
st, hd, bd = call("POST", "/queues/DEV.QUEUE.3/messages", b"<replay/>",
                  {"Content-Type": "application/xml",
                   "X-MQ-Properties": '{"operation": "CreateOrder", "mcd.Msd": "jms_text"}'})
check("replay c mcd.Msd 201", st == 201, f"{st} {bd[:200]}")
st, hd, bd = call("GET", "/queues/DEV.QUEUE.3/messages")
msgs3 = json.loads(bd)["messages"]
rm = msgs3[0] if msgs3 else {}
check("replay: usr и mcd в своих папках", (rm.get("properties") or {}).get("operation") == "CreateOrder"
      and (rm.get("properties") or {}).get("mcd.Msd") == "jms_text", json.dumps(rm.get("properties")))
call("DELETE", "/queues/DEV.QUEUE.3/messages")

# 4d. Гард: MQHRF2 в формате вместе со свойствами -> 400
st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages", b"x",
                  {"X-MQ-Format": "MQHRF2", "X-MQ-Properties": '{"a":"b"}'})
check("MQHRF2+props -> 400", st == 400, f"{st} {bd[:200]}")

# 4e. MQHRF2 в формате с телом без валидного RFH2 -> 400 MQRC_HEADER_ERROR (валидирует сам MQ)
st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages", b"<not-rfh2/>",
                  {"Content-Type": "application/octet-stream", "X-MQ-Format": "MQHRF2"})
check("MQHRF2+битое тело -> 400 HEADER_ERROR", st == 400
      and json.loads(bd).get("details") == "MQRC_HEADER_ERROR", f"{st} {bd[:200]}")

# 5. GET несуществующего msgId -> 404
st, hd, bd = call("GET", "/queues/DEV.QUEUE.1/messages/" + "AB" * 24)
er = json.loads(bd)
check("get missing 404 + reason", st == 404 and er["details"] == "MQRC_NO_MSG_AVAILABLE", f"{st} {bd[:200]}")

# 6. Опечатка в имени очереди -> 404 MQRC_UNKNOWN_OBJECT_NAME
st, hd, bd = call("GET", "/queues/NO.SUCH.QUEUE/messages")
er = json.loads(bd)
check("bad queue 404", st == 404 and er["details"] == "MQRC_UNKNOWN_OBJECT_NAME", f"{st} {bd[:200]}")

# 7. DELETE одного по msgId (destructive) — возвращает тело, затем его больше нет
st, hd, bd = call("DELETE", f"/queues/DEV.QUEUE.1/messages/{r1['messageId']}")
check("delete one returns body", st == 200 and bd.decode() == '{"orderId": 42}', f"{st} {bd[:200]}")
st, hd, bd = call("GET", "/queues/DEV.QUEUE.1/messages")
check("after delete depth 1", json.loads(bd)["depth"] == 1, bd[:200])

# 8. PURGE
st, hd, bd = call("DELETE", "/queues/DEV.QUEUE.1/messages")
pr = json.loads(bd)
check("purge 1 removed, 0 left", st == 200 and pr["purged"] == 1 and pr["remaining"] == 0, bd[:200])

# 9. RPC: имитируем интеграцию — фоновый поток отвечает на запрос
def responder():
    for _ in range(100):
        s, h, b = call("GET", "/queues/DEV.QUEUE.2/messages")
        msgs = json.loads(b)["messages"]
        if msgs:
            req = msgs[0]
            op = (req.get("properties") or {}).get("operation", "?")
            reply = json.dumps({"answer": "ok", "operation": op}).encode()
            call("POST", "/queues/DEV.QUEUE.3/messages", reply,
                 {"Content-Type": "application/json",
                  "X-MQ-Correlation-Id": req["messageId"],
                  "X-MQ-Message-Type": "REPLY"})
            call("DELETE", f"/queues/DEV.QUEUE.2/messages/{req['messageId']}")
            return
        time.sleep(0.3)

t = threading.Thread(target=responder, daemon=True)
t.start()
st, hd, bd = call("POST", "/rpc?requestQueue=DEV.QUEUE.2&replyQueue=DEV.QUEUE.3&timeoutSeconds=30",
                  json.dumps({"ask": "who"}).encode(),
                  {"Content-Type": "application/json",
                   "X-MQ-Properties": '{"operation": "CreateOrder"}'})
t.join(timeout=40)
ok = False
if st == 200:
    rep = json.loads(bd)
    ok = rep.get("answer") == "ok" and rep.get("operation") == "CreateOrder"
check("rpc round-trip c usr.operation", ok, f"{st} {bd[:300]}")
check("rpc request msgid header", len(hget(hd, "X-MQ-Request-Message-Id") or "") == 48,
      hget(hd, "X-MQ-Request-Message-Id"))
check("rpc reply type REPLY", hget(hd, "X-MQ-Message-Type") == "REPLY", hget(hd, "X-MQ-Message-Type"))

# 10. RPC-таймаут -> 504
st, hd, bd = call("POST", "/rpc?requestQueue=DEV.QUEUE.2&replyQueue=DEV.QUEUE.3&timeoutSeconds=2",
                  b"{}", {"Content-Type": "application/json"})
check("rpc timeout 504", st == 504 and "timeout" in json.loads(bd)["error"].lower(), f"{st} {bd[:200]}")
call("DELETE", "/queues/DEV.QUEUE.2/messages")

# 11. Бинарный round-trip
blob = bytes(range(256)) * 4
st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages", blob,
                  {"Content-Type": "application/octet-stream", "X-MQ-Format": "NONE"})
mid = json.loads(bd)["messageId"]
st, hd, bd = call("GET", f"/queues/DEV.QUEUE.1/messages/{mid}")
check("binary round-trip", st == 200 and bd == blob
      and (hget(hd, "Content-Type") or "").startswith("application/octet-stream"),
      f"{st} len={len(bd)} ct={hget(hd, 'Content-Type')}")
st, hd, bd = call("GET", "/queues/DEV.QUEUE.1/messages")
check("binary browse: no preview", json.loads(bd)["messages"][0]["bodyPreview"] is None, bd[:300])
call("DELETE", "/queues/DEV.QUEUE.1/messages")

# 12. Кириллица UTF-8 round-trip
text = "Привет! ёЁъ".encode()
st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages", text, {"Content-Type": "text/plain; charset=utf-8"})
mid = json.loads(bd)["messageId"]
st, hd, bd = call("GET", f"/queues/DEV.QUEUE.1/messages/{mid}")
check("cyrillic round-trip", bd.decode() == "Привет! ёЁъ", bd[:100])
call("DELETE", "/queues/DEV.QUEUE.1/messages")

# 13. UTF-16 (CCSID 1200): кладём и читаем обратно
st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages", "Тест UTF-16".encode(),
                  {"Content-Type": "text/plain; charset=utf-8", "X-MQ-Character-Set": "1200"})
mid = json.loads(bd)["messageId"]
st, hd, bd = call("GET", f"/queues/DEV.QUEUE.1/messages/{mid}")
check("utf-16 put/get", bd.decode() == "Тест UTF-16", f"{st} {bd[:100]}")
check("utf-16 ccsid header", hget(hd, "X-MQ-Character-Set") == "1200", hget(hd, "X-MQ-Character-Set"))
call("DELETE", "/queues/DEV.QUEUE.1/messages")

# 14. Тело больше 1 МБ (старый Javalin-лимит) проходит
big = (b'{"pad":"' + b"x" * (2 * 1024 * 1024) + b'"}')
st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages", big, {"Content-Type": "application/json"})
check("2MB body accepted", st == 201, f"{st} {bd[:200]}")
call("DELETE", "/queues/DEV.QUEUE.1/messages")

# 15. Невалидный заголовок -> 400 в JSON-формате
st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages", b"{}",
                  {"Content-Type": "application/json", "X-MQ-Priority": "abc"})
check("bad header 400 json", st == 400 and "X-MQ-Priority" in json.loads(bd)["details"], f"{st} {bd[:200]}")

# 16. Невалидный X-MQ-Properties -> 400
st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages", b"{}",
                  {"Content-Type": "application/json", "X-MQ-Properties": "not json"})
check("bad properties 400", st == 400 and "X-MQ-Properties" in json.loads(bd)["details"], f"{st} {bd[:200]}")

# 17. Неподдерживаемый CCSID -> 400/201, но не пустой 500
st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages", b"hello",
                  {"Content-Type": "text/plain", "X-MQ-Character-Set": "999999"})
check("weird ccsid no bare 500", st in (201, 400), f"{st} {bd[:200]}")
call("DELETE", "/queues/DEV.QUEUE.1/messages")

# 18. limit в browse
for i in range(5):
    call("POST", "/queues/DEV.QUEUE.1/messages", json.dumps({"n": i}).encode(),
         {"Content-Type": "application/json"})
st, hd, bd = call("GET", "/queues/DEV.QUEUE.1/messages?limit=2")
br = json.loads(bd)
check("browse limit=2 moreAvailable", br["returned"] == 2 and br["depth"] == 5 and br["moreAvailable"] is True,
      bd[:200])
st, hd, bd = call("DELETE", "/queues/DEV.QUEUE.1/messages")
check("purge 5", json.loads(bd)["purged"] == 5, bd[:200])

# 19. Строгость ввода и безопасность путей (ревью API)
st, hd, bd = call("DELETE", "/queues/DEV.QUEUE.1/messages/")
check("trailing slash НЕ очищает очередь", st == 404, f"{st} {bd[:120]}")

st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages", b"{}",
                  {"Content-Type": "application/json", "X-MQ-Priority": "42"})
check("priority вне 0..9 -> 400", st == 400 and "0 and 9" in json.loads(bd)["details"], f"{st} {bd[:150]}")

st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages", b"{}",
                  {"Content-Type": "application/json", "X-MQ-Message-Id": "AB" * 40})
check("слишком длинный MsgId -> 400", st == 400, f"{st} {bd[:150]}")

st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages", b"{}",
                  {"Content-Type": "application/json", "X-MQ-Message-Type": "REQUEST"})
check("REQUEST без ReplyToQ -> 400 (не 500)", st == 400
      and json.loads(bd).get("details") == "MQRC_MISSING_REPLY_TO_Q", f"{st} {bd[:150]}")

# 20. Location на 201 и симметрия X-MQ-Prop-* на входе
st, hd, bd = call("POST", "/queues/DEV.QUEUE.1/messages", b"<replay/>",
                  {"Content-Type": "application/xml",
                   "X-MQ-Usr-operation": "CreateOrder", "X-MQ-Prop-jms.Dst": "queue:///APP.Q"})
loc = hget(hd, "Location")
mid = json.loads(bd)["messageId"]
check("201 отдаёт Location", loc == f"/queues/DEV.QUEUE.1/messages/{mid}", loc)
st, hd, bd = call("GET", loc)
check("Location ведёт на сообщение", st == 200 and bd.decode() == "<replay/>", f"{st} {bd[:60]}")
props = json.loads(hget(hd, "X-MQ-Properties"))
# urllib нормализует ИМЕНА заголовков к Title-Case (X-MQ-Prop-jms.Dst -> X-Mq-Prop-Jms.Dst),
# поэтому сверяем регистронезависимо: проверяется приём X-MQ-Prop-*, а не сохранение регистра
# (для точного регистра есть X-MQ-Properties — см. отдельные проверки выше)
lower = {k.lower(): v for k, v in props.items()}
check("X-MQ-Prop-* принимается на входе", lower.get("jms.dst") == "queue:///APP.Q"
      and lower.get("operation") == "CreateOrder", json.dumps(props))

# 21. Строгий разбор raw
st, hd, bd = call("GET", f"/queues/DEV.QUEUE.1/messages/{mid}?raw=1")
check("raw=1 = true", st == 200 and (hget(hd, "Content-Type") or "").startswith("application/octet-stream"),
      f"{st} {hget(hd, 'Content-Type')}")
st, hd, bd = call("GET", f"/queues/DEV.QUEUE.1/messages/{mid}?raw=maybe")
check("raw=maybe -> 400", st == 400, f"{st} {bd[:120]}")
call("DELETE", "/queues/DEV.QUEUE.1/messages")

# 22. Постраничный обход через after/nextAfter
for i in range(5):
    call("POST", "/queues/DEV.QUEUE.1/messages", json.dumps({"n": i}).encode(),
         {"Content-Type": "application/json"})
seen, cursor, pages = [], None, 0
while pages < 10:
    pages += 1
    path = "/queues/DEV.QUEUE.1/messages?limit=2" + (f"&after={cursor}" if cursor else "")
    st, hd, bd = call("GET", path)
    page = json.loads(bd)
    seen.extend(m["messageId"] for m in page["messages"])
    if not page["moreAvailable"]:
        break
    cursor = page["nextAfter"]
check("пагинация: 5 сообщений без дублей", len(seen) == 5 and len(set(seen)) == 5, f"{len(seen)} {seen}")
st, hd, bd = call("GET", "/queues/DEV.QUEUE.1/messages?after=" + "CD" * 24)
check("after с чужим MsgId -> 404", st == 404, f"{st} {bd[:150]}")
st, hd, bd = call("DELETE", "/queues/DEV.QUEUE.1/messages")
check("purge 5 (после пагинации)", json.loads(bd)["purged"] == 5, bd[:150])

# 23. Список очередей (PCF). У пользователя может не быть прав на PCF — тогда 403 с объяснением
st, hd, bd = call("GET", "/queues?name=DEV.*")
if st == 200:
    q1 = next((q for q in json.loads(bd)["queues"] if q["queue"] == "DEV.QUEUE.1"), None)
    check("список очередей: DEV.QUEUE.1 — LOCAL с глубиной",
          q1 is not None and q1["type"] == "LOCAL" and q1["depth"] == 0, bd[:300])
else:
    check("список очередей: 403 с объяснением прав PCF",
          st == 403 and "PCF" in (json.loads(bd).get("cause") or ""), f"{st} {bd[:300]}")

# 24. next с ожиданием: сообщение приходит через 1.5 с, а запрос его дожидается
def put_later():
    time.sleep(1.5)
    call("POST", "/queues/DEV.QUEUE.1/messages", b'{"late":true}', {"Content-Type": "application/json"})


threading.Thread(target=put_later, daemon=True).start()
t0 = time.time()
st, hd, bd = call("GET", "/queues/DEV.QUEUE.1/messages/next?waitSeconds=10")
check("GET next дожидается сообщения", st == 200 and bd == b'{"late":true}' and time.time() - t0 >= 1,
      f"{st} {bd[:100]} {time.time() - t0:.1f}s")
st, hd, bd = call("GET", "/queues/DEV.QUEUE.1/messages")
check("GET next не забирает сообщение", json.loads(bd)["depth"] == 1, bd[:100])
call("DELETE", "/queues/DEV.QUEUE.1/messages")

# 25. Фильтр по CorrelId: browse и DELETE next выбирают только своё
corr_a, corr_b = "AA".ljust(48, "0"), "BB".ljust(48, "0")
for c, body in ((corr_a, b"a"), (corr_b, b"b")):
    call("POST", "/queues/DEV.QUEUE.2/messages", body, {"Content-Type": "text/plain", "X-MQ-Correlation-Id": c})
st, hd, bd = call("GET", f"/queues/DEV.QUEUE.2/messages?correlationId={corr_b}")
br = json.loads(bd)
check("browse с correlationId", br["returned"] == 1 and br["messages"][0]["correlationId"] == corr_b, bd[:200])
st, hd, bd = call("DELETE", f"/queues/DEV.QUEUE.2/messages/next?correlationId={corr_b}")
check("DELETE next по CorrelId забирает своё", st == 200 and bd == b"b", f"{st} {bd[:60]}")
st, hd, bd = call("GET", "/queues/DEV.QUEUE.2/messages")
check("чужое сообщение осталось", json.loads(bd)["depth"] == 1, bd[:100])
call("DELETE", "/queues/DEV.QUEUE.2/messages")

# 26. Пустая очередь: next с ожиданием 1 с -> 404, без зависания
t0 = time.time()
st, hd, bd = call("DELETE", "/queues/DEV.QUEUE.3/messages/next?waitSeconds=1")
check("next на пустой очереди -> 404", st == 404 and json.loads(bd)["details"] == "MQRC_NO_MSG_AVAILABLE"
      and time.time() - t0 < 5, f"{st} {bd[:150]} {time.time() - t0:.1f}s")

# 27. RPC с опечаткой в replyQueue: 404, и запрос в интеграцию не уходит
st, hd, bd = call("POST", "/rpc?requestQueue=DEV.QUEUE.2&replyQueue=NO.SUCH.QUEUE&timeoutSeconds=2",
                  b"{}", {"Content-Type": "application/json"})
depth = json.loads(call("GET", "/queues/DEV.QUEUE.2/messages")[2])["depth"]
check("rpc: опечатка в replyQueue -> 404 без осиротевшего запроса", st == 404 and depth == 0,
      f"{st} depth={depth} {bd[:150]}")

# 28. browse читает 32 КБ, но bodyLength — полная длина тела
big = b'{"pad":"' + b"x" * (100 * 1024) + b'"}'
call("POST", "/queues/DEV.QUEUE.1/messages", big, {"Content-Type": "application/json",
                                                   "X-MQ-Properties": '{"operation":"Big"}'})
m = json.loads(call("GET", "/queues/DEV.QUEUE.1/messages")[2])["messages"][0]
check("browse: bodyLength полный при усечённом чтении", m["bodyTruncated"] is True and m["bodyLength"] == len(big)
      and m["properties"] == {"operation": "Big"}, json.dumps({k: m[k] for k in ("bodyLength", "bodyTruncated")}))
st, hd, bd = call("GET", f"/queues/DEV.QUEUE.1/messages/{m['messageId']}")
check("полное тело — через чтение одного сообщения", st == 200 and bd == big, f"{st} len={len(bd)}")
call("DELETE", "/queues/DEV.QUEUE.1/messages")

# 29. Алиас (DEV.ALIAS -> DEV.QUEUE.1; e2e/run.sh его создаёт): атрибуты, put, browse и purge через алиас
st, hd, bd = call("GET", "/queues/DEV.ALIAS")
if st == 404:
    print("SKIP алиас: на этом менеджере нет DEV.ALIAS (DEFINE QALIAS(DEV.ALIAS) TARGET(DEV.QUEUE.1))")
else:
    a = json.loads(bd)
    check("GET алиаса: тип и цель", st == 200 and a["type"] == "ALIAS" and a["target"] == "DEV.QUEUE.1", bd[:200])
    call("POST", "/queues/DEV.ALIAS/messages", b"via-alias", {"Content-Type": "text/plain"})
    br = json.loads(call("GET", "/queues/DEV.ALIAS/messages")[2])
    check("browse через алиас", br["returned"] == 1 and br["depth"] is None, json.dumps(br)[:200])
    st, hd, bd = call("DELETE", "/queues/DEV.ALIAS/messages")
    pr = json.loads(bd)
    check("purge через алиас", st == 200 and pr["purged"] == 1
          and json.loads(call("GET", "/queues/DEV.QUEUE.1")[2])["depth"] == 0, bd[:200])

print(f"\n=== {len(PASS)} passed, {len(FAIL)} failed ===")
if FAIL:
    print("FAILED:", *FAIL, sep="\n  ")
    raise SystemExit(1)
