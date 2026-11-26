#!/usr/bin/env python3
"""端到端自测：驱动探测 API，覆盖并行拨号、提前失败、总时限等场景。

用法：先启动两个中继和探测服务，然后
    python3 tests/selftest.py [http://127.0.0.1:8000]
只用标准库。
"""
import json
import sys
import time
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
FAILED = []


def probe(body):
    req = urllib.request.Request(
        BASE + "/api/probe",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=120) as resp:
        return json.loads(resp.read())


def api(method, path, body=None, allow_error=False):
    """通用 JSON API 调用；allow_error 时返回 (status, body)。"""
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data,
        headers={"Content-Type": "application/json"}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        if not allow_error:
            raise
        return e.code, json.loads(e.read())


def check(name, cond, detail=""):
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {name}" + (f" — {detail}" if detail and not cond else ""))
    if not cond:
        FAILED.append((name, detail))


def evts(r):
    return " | ".join(f"{e['t']}:{e['msg']}" for e in r["events"])


def scenario(title, body):
    print(f"\n== {title} ==")
    print(f"   参数: {json.dumps(body, ensure_ascii=False)}")
    return probe(body)


# ① 正常：首选问候快，备用不应起拨
r = scenario("① 正常（首选胜出）", {
    "relay_a": {"greeting_delay": 0.2, "response_delay": 0.1},
    "relay_b": {"greeting_delay": 0.2, "response_delay": 0.1},
    "backup_wait": 1.0, "total_timeout": 5.0})
check("结果为 pass", r["outcome"] == "pass", evts(r))
check("首选收齐问候", r["relays"]["a"]["greeting"]["ok"] is True)
check("问候为多行(>=3行)", len(r["relays"]["a"]["greeting"]["lines"]) >= 3,
      str(r["relays"]["a"]["greeting"]))
check("备用未起拨", r["relays"]["b"]["dialed"] is False)
check("NOOP 沿首选发出且 250", r["noop"]["sent"] and r["noop"]["relay"] == "a"
      and r["noop"]["ok"] and r["noop"]["code"] == 250, str(r["noop"]))
check("首选连接已释放", r["relays"]["a"]["closed"] is True)

# ② 首选问候慢：等待期满并行起拨备用，备用胜出，首选被取消并关闭
r = scenario("② 首选问候慢 → 并行拨备用", {
    "relay_a": {"greeting_delay": 2.5, "response_delay": 0.1},
    "relay_b": {"greeting_delay": 0.3, "response_delay": 0.1},
    "backup_wait": 1.0, "total_timeout": 6.0})
check("结果为 pass", r["outcome"] == "pass", evts(r))
check("两路都拨号", r["relays"]["a"]["dialed"] and r["relays"]["b"]["dialed"])
check("备用在等待期满后起拨(≈1.0s)",
      abs(r["relays"]["b"]["dial_at"] - 1.0) < 0.4,
      f"dial_at={r['relays']['b']['dial_at']}")
check("备用胜出", r["noop"]["relay"] == "b" and r["noop"]["ok"], str(r["noop"]))
check("首选被取消且连接关闭", r["relays"]["a"]["cancelled"] is True
      and r["relays"]["a"]["closed"] is True, str(r["relays"]["a"]))

# ③ 首选建连即 RST：立即起拨备用（不等到备用等待期满）
r = scenario("③ 首选复位 → 立即拨备用", {
    "relay_a": {"greeting_delay": 0.2, "response_delay": 0.1, "reset": True},
    "relay_b": {"greeting_delay": 0.3, "response_delay": 0.1},
    "backup_wait": 5.0, "total_timeout": 6.0})
check("结果为 pass", r["outcome"] == "pass", evts(r))
check("首选问候失败", r["relays"]["a"]["greeting"]["ok"] is False,
      str(r["relays"]["a"]))
check("备用立即起拨(远早于 5s 等待期)",
      r["relays"]["b"]["dial_at"] < 1.0,
      f"dial_at={r['relays']['b']['dial_at']}")
check("备用胜出且 250", r["noop"]["relay"] == "b" and r["noop"]["ok"])

# ④ 两路问候都慢：到达总时限停止，连接全部释放
r = scenario("④ 两路都慢 → 总时限停止", {
    "relay_a": {"greeting_delay": 10.0, "response_delay": 0.1},
    "relay_b": {"greeting_delay": 10.0, "response_delay": 0.1},
    "backup_wait": 1.0, "total_timeout": 3.0})
check("结果为 timeout", r["outcome"] == "timeout", evts(r))
check("总耗时≈总时限(3s)", abs(r["duration"] - 3.0) < 0.6,
      f"duration={r['duration']}")
check("两路均未收齐问候",
      not (r["relays"]["a"]["greeting"] and r["relays"]["a"]["greeting"]["ok"])
      and not (r["relays"]["b"]["greeting"] and r["relays"]["b"]["greeting"]["ok"]))
check("NOOP 未发送", r["noop"]["sent"] is False)
check("两路连接均已释放", r["relays"]["a"]["closed"] and r["relays"]["b"]["closed"],
      f"a={r['relays']['a']['closed']} b={r['relays']['b']['closed']}")

# ⑤ 问候快但 NOOP 应答超过总时限
r = scenario("⑤ NOOP 应答超时限", {
    "relay_a": {"greeting_delay": 0.2, "response_delay": 3.0},
    "relay_b": {"greeting_delay": 0.2, "response_delay": 0.1},
    "backup_wait": 2.0, "total_timeout": 1.5})
check("结果为 noop_failed", r["outcome"] == "noop_failed", evts(r))
check("NOOP 只发一次且沿首选", r["noop"]["sent"] and r["noop"]["relay"] == "a",
      str(r["noop"]))
check("首选连接已释放", r["relays"]["a"]["closed"] is True)

# ⑥ 回程停顿演练：暂停期间半关闭，恢复后按序收齐应答再读到 EOF
print("\n== ⑥ 回程停顿演练（暂停中半关闭 + 恢复）==")
st, r = api("POST", "/api/drill/end")  # 清理残留
st, r = api("POST", "/api/drill/start", {"response_delay": 0.05})
check("演练启动并经转发器收齐问候",
      st == 200 and r["drill"]["received"][0]["code"] == 220
      and len(r["drill"]["received"][0]["lines"]) >= 3, str(r)[:200])

st, r = api("POST", "/api/drill/pause")
check("暂停回程返回确认", st == 200 and r["paused"] is True)
check("暂停确认事件已记录",
      any("回程已暂停" in e["msg"] for e in r["events"]))

for cmd in ("NOOP", "EHLO", "NOOP"):
    st, _ = api("POST", "/api/drill/send", {"command": cmd})
    check(f"暂停期间发送 {cmd} 成功", st == 200)
time.sleep(0.8)
st, r = api("GET", "/api/drill/status")
d = r["drill"]
check("暂停期间客户端收不到新应答（仅问候）", len(d["received"]) == 1, str(d["received"]))
check("回包进入有界积压", d["backlog_len"] >= 3 and d["backlog_len"] <= d["backlog_limit"])
check("去程命令按序记录",
      [c["command"] for c in d["commands"]] == ["NOOP", "EHLO", "NOOP"])

st, r = api("POST", "/api/drill/half-close")
check("半关闭成功并透传到中继",
      st == 200 and r["client_half_closed_at"] is not None
      and r["relay_half_closed_at"] is not None, str(r)[:200])
st, _ = api("POST", "/api/drill/send", {"command": "NOOP"}, allow_error=True)
check("半关闭后再发命令被 409 拒绝", st == 409, f"got {st}")

st, r = api("POST", "/api/drill/resume")
check("恢复回程成功", st == 200 and r["paused"] is False)
for _ in range(50):  # 等排空与 EOF，最多 10s
    time.sleep(0.2)
    st, r = api("GET", "/api/drill/status")
    d = r["drill"]
    if d["client_eof_at"] is not None:
        break
codes = [x["code"] for x in d["received"]]
check("应答按序收齐（220 + 三个 250）", codes == [220, 250, 250, 250], str(codes))
ts = [x["t"] for x in d["received"]]
check("EOF 排在全部应答之后",
      d["client_eof_at"] is not None and d["client_eof_at"] >= ts[-1], str(d["client_eof_at"]))
check("积压已排空", d["backlog_len"] == 0)
api("POST", "/api/drill/end")
st, r = api("GET", "/api/drill/status")
check("结束后演练状态清空", r == {"state": "none"}, str(r))

# ⑦ 回程积压上限：压满有界队列，验证背压不丢包、恢复后全收齐
print("\n== ⑦ 回程积压上限/背压 ==")
st, r = api("POST", "/api/drill/start", {"response_delay": 0.0})
limit = r["drill"]["backlog_limit"]
api("POST", "/api/drill/pause")
N = limit + 36
for i in range(N):
    st, _ = api("POST", "/api/drill/send", {"command": "NOOP"})
    if st != 200:
        check(f"{N} 条 NOOP 全部发送成功", False, f"第 {i} 条失败 status={st}")
        break
else:
    check(f"{N} 条 NOOP 全部发送成功", True)
time.sleep(1.5)
st, r = api("GET", "/api/drill/status")
d = r["drill"]
check("积压高水位触顶（背压不丢包）", d["backlog_high_water"] >= limit,
      f"high={d['backlog_high_water']} limit={limit}")
check("触顶事件已记录", any("积压达到上限" in e["msg"] for e in d["events"]))
api("POST", "/api/drill/half-close")
api("POST", "/api/drill/resume")
for _ in range(75):
    time.sleep(0.2)
    st, r = api("GET", "/api/drill/status")
    d = r["drill"]
    if d["client_eof_at"] is not None:
        break
codes = [x["code"] for x in d["received"]]
check(f"恢复后 {N+1} 条应答全部按序收齐（无丢包）",
      codes == [220] + [250] * N, f"实得 {len(codes)} 条")
check("EOF 收尾且积压归零",
      d["client_eof_at"] is not None and d["backlog_len"] == 0)
api("POST", "/api/drill/end")

# ⑧ 中继侧计数核对：accepted 与 closed 最终相等（无泄漏）。
# 探测端关闭连接后，中继侧会话协程察觉 EOF/RST 需要一点时间
# （场景④的中继还在 greeting_delay 里睡眠），这里轮询等待其收敛。
def relay_states():
    with urllib.request.urlopen(BASE + "/api/relay-state", timeout=10) as resp:
        return json.loads(resp.read())


print("\n== 中继侧连接计数（轮询等待收敛）==")
settled = {}
for _ in range(40):  # 最多等约 20s
    time.sleep(0.5)
    states = relay_states()
    ok = True
    for key in ("a", "b"):
        s = (states.get(key) or {}).get("stats")
        if not s or s["accepted"] != s["closed"]:
            ok = False
    settled = states
    if ok:
        break
for key, label in (("a", "relay-a"), ("b", "relay-b")):
    s = (settled.get(key) or {}).get("stats")
    print(f"   {label}: {s}")
    check(f"{label} accepted==closed", s is not None and s["accepted"] == s["closed"],
          str(s))

print("\n" + ("全部通过 ✔" if not FAILED else f"有 {len(FAILED)} 项失败: {FAILED}"))
sys.exit(1 if FAILED else 0)
