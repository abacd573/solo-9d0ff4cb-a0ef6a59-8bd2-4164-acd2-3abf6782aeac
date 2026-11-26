"""SMTP 中继探测台（FastAPI）。

探测流程：
1. 先把两路延迟配置下发到两个测试中继的控制口；
2. 先拨首选 relay-a；备用等待期满仍未收齐 220 问候则并行起拨 relay-b，
   首选提前失败（建连失败/被复位/问候中断）则立即起拨备用；
3. 问候可能跨 TCP 分段、跨多行（220-...），必须收齐到 "220 " 行为止；
4. 首条收齐问候的连接胜出：取消落选拨号任务并关掉落选连接，
   只沿胜出连接发一次 NOOP，收到 250 判定通过；
5. 到达探测总时限即停止；探测结束释放所有连接。

回程停顿演练（/api/drill/*）：
应用内置一个 TCP 转发器，模拟客户端先经转发器连到首选中继。问候收齐后，
页面可暂停回程（转发器停止向客户端写新回包，回包进有界队列，队满则对中继
背压）、反复发 NOOP/EHLO、半关闭客户端写端（转发器把半关闭透传给中继），
再恢复回程；客户端按序收齐所有应答，最后读到 EOF。
"""
import asyncio
import os
import uuid
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


RELAYS = {
    "a": {
        "name": _env("RELAY_A_NAME", "relay-a"),
        "host": _env("RELAY_A_HOST", "127.0.0.1"),
        "smtp_port": int(_env("RELAY_A_SMTP_PORT", "2525")),
        "ctrl": _env("RELAY_A_CTRL", "http://127.0.0.1:8081"),
    },
    "b": {
        "name": _env("RELAY_B_NAME", "relay-b"),
        "host": _env("RELAY_B_HOST", "127.0.0.1"),
        "smtp_port": int(_env("RELAY_B_SMTP_PORT", "2526")),
        "ctrl": _env("RELAY_B_CTRL", "http://127.0.0.1:8082"),
    },
}

MAX_REPLY_LINES = 100  # 问候/应答行数上限，防对端刷行

# ---- 回程停顿演练 ----
DRILL_BACKLOG_LIMIT = 64   # 应用内回程积压上限（条数，按行计）；队满即对中继背压
DRILL_GREETING_TIMEOUT = 10.0
DRILL_PAUSE_ACK_TIMEOUT = 5.0
DRILL_HALFCLOSE_TIMEOUT = 3.0


class RelayCfg(BaseModel):
    greeting_delay: float = Field(0.2, ge=0, le=60, description="问候延迟(秒)")
    response_delay: float = Field(0.1, ge=0, le=60, description="应答延迟(秒)")
    reset: bool = Field(False, description="建连后立即 RST，模拟对端失败")


class ProbeReq(BaseModel):
    relay_a: RelayCfg = RelayCfg()
    relay_b: RelayCfg = RelayCfg()
    backup_wait: float = Field(1.0, ge=0, le=120, description="备用起拨前等待(秒)")
    total_timeout: float = Field(5.0, ge=0.2, le=180, description="探测总时限(秒)")


class DrillStartReq(BaseModel):
    response_delay: float = Field(
        0.05, ge=0, le=10, description="演练期间中继每条命令的应答延迟(秒)")


class DrillSendReq(BaseModel):
    command: str = Field(..., description="SMTP 命令，仅允许 NOOP / EHLO")


class DrillSessionError(RuntimeError):
    """演练会话已结束。"""


app = FastAPI(title="SMTP 中继探测台")
INDEX_HTML = Path(__file__).with_name("index.html")
probe_lock = asyncio.Lock()  # 中继配置是全局的，探测串行执行避免互相改配置
active_drill: "DrillSession | None" = None  # 同时只允许一个演练


async def read_smtp_reply(reader: asyncio.StreamReader):
    """读一段 SMTP 应答：跨 TCP 分段缓冲成行，跨 220- 续行直到 '代码+空格' 行。"""
    lines = []
    while True:
        raw = await reader.readline()  # readline 自动跨分段拼行
        if not raw:
            raise EOFError("对端关闭了连接")
        text = raw.decode("utf-8", "replace").rstrip("\r\n")
        lines.append(text)
        if len(text) >= 4 and text[:3].isdigit() and text[3] == " ":
            return int(text[:3]), lines
        if len(text) >= 4 and text[:3].isdigit() and text[3] == "-":
            continue  # 多行续行，继续等
        if len(lines) >= MAX_REPLY_LINES:
            raise ValueError("应答行数超限，判定格式异常")


async def run_probe(req: ProbeReq) -> dict:
    loop = asyncio.get_running_loop()
    t0 = loop.time()
    deadline = t0 + req.total_timeout
    events = []

    def now() -> float:
        return round(loop.time() - t0, 3)

    def log(msg: str) -> None:
        events.append({"t": now(), "msg": msg})

    relays = {
        key: {
            "name": RELAYS[key]["name"],
            "role": "primary" if key == "a" else "backup",
            "dialed": False,
            "dial_at": None,
            "connect": None,    # {ok, at, error?}
            "greeting": None,   # {ok, at, code, lines} 或 {ok: False, at, error}
            "cancelled": False,
            "closed": False,
            "note": "",
        }
        for key in ("a", "b")
    }
    open_writers = {}  # key -> writer，探测结束统一释放

    async def close_writer(key: str, writer) -> None:
        try:
            writer.close()
        except Exception:
            pass
        open_writers.pop(key, None)
        relays[key]["closed"] = True

    async def attempt(key: str):
        """拨号并等收齐问候；成功返回连接，失败抛异常。被取消时自行关闭连接。"""
        info = relays[key]
        cfg = RELAYS[key]
        info["dialed"] = True
        info["dial_at"] = now()
        log(f"{cfg['name']}: 拨号 {cfg['host']}:{cfg['smtp_port']}")
        writer = None
        try:
            reader, writer = await asyncio.open_connection(
                cfg["host"], cfg["smtp_port"])
            open_writers[key] = writer
            info["connect"] = {"ok": True, "at": now()}
            log(f"{cfg['name']}: TCP 建连成功，等待 220 问候")
            code, lines = await read_smtp_reply(reader)
            info["greeting"] = {"ok": True, "at": now(),
                                "code": code, "lines": lines}
            log(f"{cfg['name']}: 问候收齐（代码 {code}，{len(lines)} 行）")
            return {"key": key, "reader": reader, "writer": writer,
                    "code": code, "lines": lines}
        except asyncio.CancelledError:
            info["cancelled"] = True
            log(f"{cfg['name']}: 落选，拨号/等待被取消")
            if writer is not None:
                await close_writer(key, writer)
            raise
        except Exception as e:
            err = f"{type(e).__name__}: {e}"
            if info["connect"] is None:
                info["connect"] = {"ok": False, "at": now(), "error": err}
                log(f"{cfg['name']}: 建连失败（{err}）")
            else:
                info["greeting"] = {"ok": False, "at": now(), "error": err}
                log(f"{cfg['name']}: 问候未收齐（{err}）")
            if writer is not None:
                await close_writer(key, writer)
            raise

    primary = asyncio.create_task(attempt("a"), name="a")
    backup = None
    timer = asyncio.create_task(asyncio.sleep(req.backup_wait), name="timer")
    winner = None
    outcome = None

    def ensure_backup() -> None:
        nonlocal backup
        if backup is None:
            backup = asyncio.create_task(attempt("b"), name="b")
            log(f"{RELAYS['b']['name']}: 起拨备用")

    try:
        while winner is None:
            active = [t for t in (primary, backup) if t is not None and not t.done()]
            wait_set = set(active)
            if not timer.done():
                wait_set.add(timer)
            if not wait_set:
                outcome = "no_greeting"
                log("两路均未收齐问候")
                break
            remaining = deadline - loop.time()
            if remaining <= 0:
                outcome = "timeout"
                log("到达探测总时限，停止")
                break
            done, _ = await asyncio.wait(
                wait_set, timeout=remaining,
                return_when=asyncio.FIRST_COMPLETED)
            if not done:
                outcome = "timeout"
                log("到达探测总时限，停止")
                break
            if timer in done:
                log(f"备用等待 {req.backup_wait}s 期满，首选问候仍未收齐")
                if not primary.done():
                    ensure_backup()
            # 首选优先处理，保证同时完成时首选胜出、结果确定
            for t in sorted(done, key=lambda x: 0 if x is primary else 1):
                if t is timer or t.cancelled():
                    continue
                exc = t.exception()
                if exc is not None:
                    if t is primary:
                        log("首选提前失败，立即起拨备用")
                        ensure_backup()
                    continue
                if winner is None:
                    winner = t.result()
                    relays[t.get_name()]["note"] = "胜出连接"
                else:  # 同一轮里另一路也收齐：落选连接立即关闭
                    other = t.result()
                    relays[t.get_name()]["note"] = "同时收齐但落选，已关闭"
                    await close_writer(t.get_name(), other["writer"])
    finally:
        timer.cancel()
        for t in (primary, backup):
            if t is not None and not t.done():
                t.cancel()
        await asyncio.gather(
            *[t for t in (primary, backup) if t is not None],
            return_exceptions=True)

    noop = {"sent": False}
    if winner is not None:
        key = winner["key"]
        writer = winner["writer"]
        noop.update({"sent": True, "relay": key,
                     "relay_name": RELAYS[key]["name"]})
        try:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TimeoutError("已超过探测总时限")
            log(f"沿 {RELAYS[key]['name']} 发送 NOOP（仅此一次）")
            async def _noop_roundtrip():
                writer.write(b"NOOP\r\n")
                await writer.drain()
                return await read_smtp_reply(winner["reader"])
            code, lines = await asyncio.wait_for(_noop_roundtrip(), remaining)
            noop.update({"ok": code == 250, "code": code, "lines": lines})
            log(f"NOOP 应答 {code}" + ("，判定通过" if code == 250 else "，非 250"))
            outcome = "pass" if code == 250 else "noop_bad_reply"
        except Exception as e:
            noop.update({"ok": False,
                         "error": f"{type(e).__name__}: {e}"})
            log(f"NOOP 失败: {type(e).__name__}: {e}")
            outcome = "noop_failed"
        finally:
            await close_writer(key, writer)

    # 探测结束：释放所有残留连接（落选/超时未关的）
    for key, writer in list(open_writers.items()):
        log(f"释放残留连接 {RELAYS[key]['name']}")
        await close_writer(key, writer)

    return {
        "outcome": outcome,
        "duration": now(),
        "params": req.model_dump(),
        "relays": relays,
        "noop": noop,
        "events": events,
    }


class DrillSession:
    """一次回程停顿演练：模拟客户端 — 应用内 TCP 转发器 — 首选中继。

    转发器用四个泵任务搬运数据：
      * 去程泵：客户端 -> 中继，严格按序；客户端 write_eof 后透传半关闭；
      * 回程泵：中继 -> 有界队列（按行），队满时停读即对中继产生 TCP 背压；
      * 排空泵：队列 -> 客户端；暂停期间不落笔，只在排空泵确认暂停后，
        /api/drill/pause 才返回 ACK（保证暂停确认后不会再向客户端写新回包）；
      * 客户端读泵：把模拟客户端实际读到的应答/EOF 记下来供页面展示。
    """

    def __init__(self, sid: str, t0: float):
        self.sid = sid
        self.t0 = t0
        self.events: list[dict] = []
        # 模拟客户端实际收到的内容（页面展示用）
        self.received: list[dict] = []   # {t, code, lines}
        self.client_eof_at: float | None = None
        # 命令与半关闭状态
        self.commands: list[dict] = []   # {t, command}
        self.client_half_closed_at: float | None = None
        self.relay_half_closed_at: float | None = None
        # 暂停状态
        self.paused = False
        self.pause_acked = asyncio.Event()
        self.resume_evt = asyncio.Event()
        # 有界回程积压
        self.backlog: asyncio.Queue = asyncio.Queue(maxsize=DRILL_BACKLOG_LIMIT)
        self.backlog_bytes = 0
        self.backlog_high_water = 0
        self.saturation_logged = False
        # 连接与任务（回环连接分两端：sim_* 是模拟客户端端，fwd_* 是转发器端）
        self.server: asyncio.Server | None = None
        self.sim_r, self.sim_w = None, None        # 模拟客户端端
        self.fwd_r, self.fwd_w = None, None        # 转发器端（面向客户端）
        self.relay_r, self.relay_w = None, None    # 转发器端（面向中继）
        self.tasks: set[asyncio.Task] = set()
        self.relay_ready = asyncio.Event()
        self.relay_error: str | None = None
        self.greeting_ready = asyncio.Event()
        self.ended = False
        self.end_reason = ""
        self.fatal: str | None = None

    # ---------- 工具 ----------
    def now(self) -> float:
        return round(asyncio.get_running_loop().time() - self.t0, 3)

    def log(self, msg: str) -> None:
        self.events.append({"t": self.now(), "msg": msg})

    def _spawn(self, coro, name: str) -> asyncio.Task:
        task = asyncio.create_task(coro, name=name)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    def _ensure_live(self) -> None:
        if self.ended:
            raise DrillSessionError("演练已结束")
        if self.fatal:
            raise DrillSessionError(f"转发链路已断开：{self.fatal}")

    # ---------- 转发器各泵 ----------
    async def handle_client(self,
                            reader: asyncio.StreamReader,
                            writer: asyncio.StreamWriter) -> None:
        """转发器侧：接受模拟客户端的回环连接，再拨首选中继。"""
        self.fwd_r, self.fwd_w = reader, writer
        cfg = RELAYS["a"]
        try:
            self.relay_r, self.relay_w = await asyncio.open_connection(
                cfg["host"], cfg["smtp_port"])
            self.relay_ready.set()
        except Exception as e:  # 中继拨不通：整个演练失败
            self.relay_error = f"{type(e).__name__}: {e}"
            self.relay_ready.set()
            return
        self.log(f"转发器已连首选中继 {cfg['name']} ({cfg['host']}:{cfg['smtp_port']})")
        self._spawn(self.uplink_pump(), "uplink")
        self._spawn(self.downlink_pump(), "downlink")
        self._spawn(self.flusher(), "flusher")

    async def uplink_pump(self) -> None:
        """去程：按序把客户端字节转发给中继；半关闭透传。"""
        try:
            while True:
                data = await self.fwd_r.read(4096)
                if not data:
                    self.relay_w.write_eof()  # 透传客户端半关闭（FIN）
                    await self.relay_w.drain()
                    self.relay_half_closed_at = self.now()
                    self.log("去程：客户端写端半关闭已透传给中继（FIN）")
                    return
                self.relay_w.write(data)
                await self.relay_w.drain()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.fatal = f"去程转发失败: {type(e).__name__}: {e}"
            self.log(self.fatal)

    async def downlink_pump(self) -> None:
        """回程：从中继读行入有界队列；队满则停读，对中继形成背压。"""
        try:
            while True:
                line = await self.relay_r.readline()
                if not line:  # 中继 EOF：EOF 标记也走同一队列，保证排在回包之后
                    await self.backlog.put(("eof", b""))
                    self.log("回程：中继关闭连接，EOF 已进入积压队列排队")
                    return
                await self.backlog.put(("data", line))
                size = self.backlog.qsize()
                self.backlog_bytes += len(line)
                if size > self.backlog_high_water:
                    self.backlog_high_water = size
                if size >= DRILL_BACKLOG_LIMIT and not self.saturation_logged:
                    self.saturation_logged = True
                    self.log(f"回程积压达到上限 {DRILL_BACKLOG_LIMIT} 条，"
                             "转发器停止读中继（TCP 背压），不丢包")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.fatal = f"回程读取失败: {type(e).__name__}: {e}"
            self.log(self.fatal)

    async def flusher(self) -> None:
        """把队列按序写给客户端；暂停期间只等恢复，保证不丢不乱序。

        每次取队列前先过"暂停闸"：暂停时先置 ACK 再停在 resume 事件上，
        因此暂停确认返回后，本泵不可能再向客户端写任何字节。
        队列空闲时用短轮询取队列，以便及时察觉暂停。
        """
        try:
            while True:
                if self.paused:
                    self.pause_acked.set()
                    await self.resume_evt.wait()
                try:
                    kind, payload = await asyncio.wait_for(
                        self.backlog.get(), timeout=0.05)
                except asyncio.TimeoutError:
                    continue
                if kind == "eof":
                    self.fwd_w.write_eof()  # 排空完所有回包后才给客户端 EOF
                    await self.fwd_w.drain()
                    self.log("回程恢复：应答已按序排空，模拟客户端读到 EOF")
                    return
                self.fwd_w.write(payload)
                await self.fwd_w.drain()
                self.backlog_bytes = max(0, self.backlog_bytes - len(payload))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.fatal = f"回程排空失败: {type(e).__name__}: {e}"
            self.log(self.fatal)

    async def client_reader(self) -> None:
        """模拟客户端实际读到的内容：按 SMTP 续行规则组成应答，并记录 EOF。"""
        lines: list[str] = []
        try:
            while True:
                raw = await self.sim_r.readline()
                if not raw:
                    self.client_eof_at = self.now()
                    self.log("模拟客户端：读到 EOF（对端写端关闭）")
                    return
                text = raw.decode("utf-8", "replace").rstrip("\r\n")
                lines.append(text)
                if len(text) >= 4 and text[:3].isdigit() and text[3] == " ":
                    code = int(text[:3])
                    reply = {"t": self.now(), "code": code, "lines": list(lines)}
                    self.received.append(reply)
                    self.greeting_ready.set()  # 首段应答即 220 问候
                    self.log(f"模拟客户端收到应答 {code}（{len(lines)} 行）")
                    lines = []
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.fatal = f"客户端读取失败: {type(e).__name__}: {e}"
            self.log(self.fatal)

    # ---------- 页面操作 ----------
    async def send_command(self, command: str) -> None:
        self._ensure_live()
        if self.client_half_closed_at is not None:
            raise DrillSessionError("客户端写端已半关闭，不能再发命令")
        verb = command.strip().upper()
        if verb not in ("NOOP", "EHLO"):
            raise DrillSessionError("演练只允许发送 NOOP 或 EHLO")
        payload = (verb if verb == "NOOP" else "EHLO probe.test") + "\r\n"
        self.sim_w.write(payload.encode())
        await self.sim_w.drain()
        self.commands.append({"t": self.now(), "command": verb})
        self.log(f"模拟客户端发送 {verb}（去程仍按序转发）")

    async def pause(self) -> None:
        self._ensure_live()
        if self.paused:
            raise DrillSessionError("回程已经处于暂停状态")
        self.paused = True
        self.pause_acked.clear()
        self.resume_evt.clear()  # 清除上次恢复的置位，保证再次暂停时排空泵会停住
        self.log("请求暂停回程，等待转发器确认（排空泵停在队列前）")
        try:
            await asyncio.wait_for(self.pause_acked.wait(),
                                   DRILL_PAUSE_ACK_TIMEOUT)
        except asyncio.TimeoutError:
            self.paused = False
            raise DrillSessionError("暂停确认超时（排空泵无响应）")
        self.log("回程已暂停：转发器不再向客户端写新回包，新回包进入有界积压")

    async def resume(self) -> None:
        self._ensure_live()
        if not self.paused:
            raise DrillSessionError("回程未处于暂停状态")
        self.paused = False
        self.resume_evt.set()
        self.log("回程恢复：开始按序排空积压回包，EOF 排在最后")

    async def half_close(self) -> None:
        self._ensure_live()
        if self.client_half_closed_at is not None:
            raise DrillSessionError("客户端写端已经半关闭")
        self.sim_w.write_eof()
        await self.sim_w.drain()
        self.client_half_closed_at = self.now()
        self.log("模拟客户端半关闭写端（write_eof，读侧仍开着等回包）")
        # 等待去程泵把半关闭透传到中继，页面即可显示透传状态
        loop = asyncio.get_running_loop()
        end = loop.time() + DRILL_HALFCLOSE_TIMEOUT
        while self.relay_half_closed_at is None and loop.time() < end:
            await asyncio.sleep(0.05)

    async def end(self, reason: str) -> None:
        """结束演练：取消全部泵任务，释放客户端与中继两端连接。"""
        if self.ended:
            return
        self.ended = True
        self.end_reason = reason
        self.log(f"结束演练（{reason}），释放两端连接")
        for task in list(self.tasks):
            task.cancel()
        if self.tasks:
            await asyncio.gather(*list(self.tasks), return_exceptions=True)
        for w in (self.sim_w, self.fwd_w, self.relay_w):
            if w is not None:
                try:
                    w.close()
                    await w.wait_closed()
                except Exception:
                    pass
        if self.server is not None:
            self.server.close()
            try:
                await self.server.wait_closed()
            except Exception:
                pass

    def status(self) -> dict:
        return {
            "id": self.sid,
            "paused": self.paused,
            "ended": self.ended,
            "end_reason": self.end_reason,
            "fatal": self.fatal,
            "backlog_limit": DRILL_BACKLOG_LIMIT,
            "backlog_len": self.backlog.qsize(),
            "backlog_bytes": self.backlog_bytes,
            "backlog_high_water": self.backlog_high_water,
            "commands": self.commands,
            "received": self.received,
            "client_half_closed_at": self.client_half_closed_at,
            "relay_half_closed_at": self.relay_half_closed_at,
            "client_eof_at": self.client_eof_at,
            "events": self.events,
        }


@app.get("/")
async def index():
    return FileResponse(INDEX_HTML)


@app.get("/api/relays")
async def relay_targets():
    return {
        k: {"name": v["name"], "host": v["host"], "smtp_port": v["smtp_port"]}
        for k, v in RELAYS.items()
    }


@app.get("/api/relay-state")
async def relay_state():
    """拉回两路中继的当前配置与连接计数（核对连接释放用）。"""
    out = {}
    async with httpx.AsyncClient(timeout=5.0) as client:
        for key in ("a", "b"):
            try:
                r = await client.get(RELAYS[key]["ctrl"] + "/state")
                out[key] = r.json()
            except Exception as e:
                out[key] = {"error": f"{type(e).__name__}: {e}"}
    return out


@app.post("/api/probe")
async def api_probe(req: ProbeReq):
    if active_drill is not None:
        raise HTTPException(409, "回程停顿演练进行中，请先结束演练再执行探测")
    async with probe_lock:
        # 1) 下发两路延迟配置到中继控制口
        async with httpx.AsyncClient(timeout=5.0) as client:
            for key, cfg in (("a", req.relay_a), ("b", req.relay_b)):
                try:
                    r = await client.post(RELAYS[key]["ctrl"] + "/config",
                                          json=cfg.model_dump())
                    r.raise_for_status()
                except Exception as e:
                    raise HTTPException(
                        502, f"无法配置 {RELAYS[key]['name']}: {e}") from e
            # 2) 执行探测
            result = await run_probe(req)
            # 3) 顺带取回中继侧连接计数，便于核对连接是否释放
            stats = {}
            for key in ("a", "b"):
                try:
                    r = await client.get(RELAYS[key]["ctrl"] + "/state")
                    stats[key] = r.json().get("stats")
                except Exception:
                    stats[key] = None
            result["relay_stats"] = stats
            return result


# ---------------- 回程停顿演练 ----------------

@app.get("/api/drill/status")
async def drill_status():
    if active_drill is None:
        return {"state": "none"}
    return {"state": "active", "drill": active_drill.status()}


@app.post("/api/drill/start")
async def drill_start(req: DrillStartReq):
    global active_drill
    if active_drill is not None and not active_drill.ended:
        raise HTTPException(409, "已有演练在进行中，请先结束")
    async with probe_lock:
        # 演练只走首选 relay-a：下发确定配置，避免上次探测留下的 RST/大延迟
        async with httpx.AsyncClient(timeout=5.0) as client:
            try:
                r = await client.post(
                    RELAYS["a"]["ctrl"] + "/config",
                    json={"greeting_delay": 0.2,
                          "response_delay": req.response_delay,
                          "reset": False})
                r.raise_for_status()
            except Exception as e:
                raise HTTPException(
                    502, f"无法配置 {RELAYS['a']['name']}: {e}") from e

        loop = asyncio.get_running_loop()
        session = DrillSession(uuid.uuid4().hex[:8], loop.time())
        active_drill = session  # 先挂上：启动失败也要能被 /end 清理、且能挡住并发探测
        try:
            session.server = await asyncio.start_server(
                session.handle_client, "127.0.0.1", 0)
            port = session.server.sockets[0].getsockname()[1]
            session.sim_r, session.sim_w = await asyncio.open_connection(
                "127.0.0.1", port)
            session._spawn(session.client_reader(), "client_reader")
        except Exception as e:
            await session.end("启动失败")
            active_drill = None
            raise HTTPException(500, f"演练启动失败: {e}") from e

        # 等转发器拨中继的结果
        try:
            await asyncio.wait_for(session.relay_ready.wait(),
                                   DRILL_GREETING_TIMEOUT)
        except asyncio.TimeoutError:
            await session.end("中继拨号超时")
            active_drill = None
            raise HTTPException(504, "转发器连接首选中继超时")
        if session.relay_error:
            await session.end("中继拨号失败")
            active_drill = None
            raise HTTPException(502, f"转发器无法连接首选中继: {session.relay_error}")

        # 等模拟客户端经转发器收齐 220 问候
        try:
            await asyncio.wait_for(session.greeting_ready.wait(),
                                   DRILL_GREETING_TIMEOUT)
        except asyncio.TimeoutError:
            await session.end("问候超时")
            active_drill = None
            raise HTTPException(504, "经转发器收齐问候超时")
        session.log("问候收齐，演练就绪：可暂停回程 / 发 NOOP·EHLO / 半关闭 / 恢复")
        return {"state": "active", "drill": session.status()}


@app.post("/api/drill/send")
async def drill_send(req: DrillSendReq):
    if active_drill is None or active_drill.ended:
        raise HTTPException(409, "没有进行中的演练")
    try:
        await active_drill.send_command(req.command)
    except DrillSessionError as e:
        raise HTTPException(409, str(e)) from e
    return active_drill.status()


@app.post("/api/drill/pause")
async def drill_pause():
    if active_drill is None or active_drill.ended:
        raise HTTPException(409, "没有进行中的演练")
    try:
        await active_drill.pause()
    except DrillSessionError as e:
        raise HTTPException(409, str(e)) from e
    return active_drill.status()


@app.post("/api/drill/resume")
async def drill_resume():
    if active_drill is None or active_drill.ended:
        raise HTTPException(409, "没有进行中的演练")
    try:
        await active_drill.resume()
    except DrillSessionError as e:
        raise HTTPException(409, str(e)) from e
    return active_drill.status()


@app.post("/api/drill/half-close")
async def drill_half_close():
    if active_drill is None or active_drill.ended:
        raise HTTPException(409, "没有进行中的演练")
    try:
        await active_drill.half_close()
    except DrillSessionError as e:
        raise HTTPException(409, str(e)) from e
    return active_drill.status()


@app.post("/api/drill/end")
async def drill_end():
    global active_drill
    if active_drill is None:
        return {"state": "none"}
    await active_drill.end("页面主动结束")
    active_drill = None
    return {"state": "ended"}
