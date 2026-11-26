# SMTP 中继探测台

告警邮件发不出去时，值班员用这个小工具定位中继卡在哪一步：FastAPI 探测页通过本地 TCP
分别连到两个 SMTP 测试中继，按"首选 → 备用"的竞速策略探测，并沿首条收齐问候的连接
发一次 `NOOP` 验证应答。

## 组成

```
├── docker-compose.yml   # 一键启动：relay-a、relay-b、app
├── relay/               # SMTP 测试中继（纯标准库）
│   └── smtp_relay.py    #   SMTP 口 + HTTP 控制口（动态调延迟/模拟复位）
├── app/                 # FastAPI 探测服务
│   ├── main.py          #   探测编排：竞速拨号、问候收齐、NOOP、总时限、连接释放
│   │                    #   回程停顿演练：应用内 TCP 转发器（暂停/半关闭/恢复/有界积压）
│   └── index.html       #   探测页 + 回程停顿演练面板
└── tests/selftest.py    # 端到端自测（标准库，打 /api/probe 与 /api/drill/*）
```

## 启动（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

端口：探测页 `8000`；relay-a SMTP `2525` / 控制口 `8081`；relay-b SMTP `2526` / 控制口 `8082`。

无 Docker 时本地运行：

```bash
pip install -r app/requirements.txt
RELAY_NAME=relay-a SMTP_PORT=2525 CTRL_PORT=8081 python3 relay/smtp_relay.py &
RELAY_NAME=relay-b SMTP_PORT=2526 CTRL_PORT=8082 python3 relay/smtp_relay.py &
cd app && uvicorn main:app --port 8000
```

## 探测流程（app/main.py）

1. 页面提交两路的问候/应答延迟（可勾选"建连后立即复位"模拟失败）、备用起拨前等待、
   探测总时限；服务先把配置下发到两个中继的控制口。
2. **先拨首选** relay-a。两个触发条件并行监控：
   - 备用等待期满首选仍未收齐 220 问候 → **并行起拨备用**；
   - 首选提前失败（建连失败 / 被 RST / 问候中断）→ **立即起拨备用**。
3. 问候按 SMTP 规则收齐：`readline` 跨 TCP 分段拼行，`220-` 续行读到 `220 ` 终行
   为止（中继会故意把多行问候拆成 4 个分段发送）。
4. 首条收齐问候的连接胜出：**取消落选拨号任务并关掉落选连接**（同一轮都收齐时
   首选优先，落选连接显式关闭）；只沿胜出连接**发一次 NOOP**，收到 `250` 判定通过。
5. **到达总时限即停止**（含 NOOP 等待在内）；探测结束**释放所有连接**。

页面展示：两路各自的拨号时刻、建连结果、问候结果（含问候原文）、结局（胜出/落选取消/
未起拨），NOOP 的应答行或失败原因，带相对时间戳的事件时间线，以及中继侧连接计数
（accepted 与 closed 对齐即无泄漏）。

## 回程停顿演练（/api/drill/*）

模拟告警探针"发完命令就关写端"的场景，验证回程停顿后能否收齐应答。应用内置一个
**TCP 转发器**，链路为：模拟客户端 → 转发器（应用内回环）→ 首选 relay-a。

转发器四个泵任务分工：

| 泵 | 方向 | 职责 |
| --- | --- | --- |
| 去程泵 | 客户端 → 中继 | 字节严格按序转发；客户端 `write_eof` 后把半关闭（FIN）透传给中继 |
| 回程泵 | 中继 → 有界队列 | 按行读入；队列上限 `DRILL_BACKLOG_LIMIT=64` 条，队满即停读，对中继形成 TCP 背压，**不丢包** |
| 排空泵 | 队列 → 客户端 | 暂停期间不落笔；先置"暂停确认"再停住，故 ACK 返回后不会再向客户端写新回包；恢复后按序排空 |
| 客户端读泵 | 模拟客户端读侧 | 按 SMTP 续行规则组成应答、记录实际收到的应答与 EOF，供页面展示 |

页面操作序列（演练面板）：

1. **开始演练**：转发器拨首选中继，模拟客户端经转发器收齐分段多行 220 问候；
2. **暂停回程**：等排空泵确认后返回；此后新回包只进有界积压，客户端读不到新应答；
3. 暂停期间可**反复发 NOOP / EHLO**（去程仍按序送达中继），也可**半关闭客户端写端**
   （转发器立即把 FIN 透传给中继，页面显示两侧半关闭时刻）；
4. **恢复回程**：客户端先按序收齐全部应答，再读到 EOF（EOF 标记与回包走同一队列，
   天然排在最后）；
5. **结束演练**：取消全部泵任务并释放模拟客户端、中继两端连接，可随时执行
   （包括暂停中）。

页面展示：回程暂停/运行状态、当前积压条数/字节数与高水位、已发命令序列、客户端半关闭
与中继透传时刻、客户端实际收到的每条应答（含原文）和 EOF 时刻、完整事件时间线，以及
中继侧计数（新增 `ehlo`、`eof` 计数）。

## 自测

```bash
python3 tests/selftest.py http://127.0.0.1:8000
```

覆盖：① 首选正常胜出（备用不起拨）② 首选问候慢 → 等待期满并行起拨、备用胜出、首选
被取消并关闭 ③ 首选 RST → 立即起拨备用 ④ 两路都慢 → 总时限停止、连接全释放
⑤ NOOP 应答超时限 ⑥ 回程停顿演练：暂停期间发 NOOP/EHLO、半关闭透传、恢复后按序收齐
应答再读 EOF ⑦ 回程积压触顶背压、无丢包 ⑧ 中继侧计数核对无泄漏。页面上的 5 个场景
预置按钮与①~⑤一一对应。

## API

- `GET /` 探测页（含回程停顿演练面板）
- `POST /api/probe` 执行探测，入参 `{relay_a, relay_b, backup_wait, total_timeout}`，
  其中每路 `{greeting_delay, response_delay, reset}`
- `GET /api/relays` 当前两路目标地址
- `GET /api/relay-state` 两路中继的当前配置与连接计数
- 回程停顿演练（同一时刻只允许一个演练，演练期间 `/api/probe` 返回 409）：
  - `POST /api/drill/start` 入参 `{response_delay}`，启动转发并收齐问候
  - `POST /api/drill/pause` / `POST /api/drill/resume` 暂停/恢复回程（pause 等确认）
  - `POST /api/drill/send` 入参 `{command}`，仅允许 `NOOP` / `EHLO`
  - `POST /api/drill/half-close` 半关闭客户端写端并等待透传确认
  - `POST /api/drill/end` 结束演练并释放两端连接
  - `GET /api/drill/status` 演练状态（无演练时返回 `{"state":"none"}`）

中继控制口：`POST /config`（`greeting_delay` / `response_delay` / `reset`）、
`GET /state`（stats 含 `accepted/reset/greeted/noop/ehlo/eof/closed`）、`GET /healthz`。

## 已知限制（余项）

- 中继的"失败"用建连后立即 RST 模拟；真实的"连接拒绝"（端口不通）走同一失败路径
  （`open_connection` 抛错 → 立即起拨备用），但未做场景预置按钮。
- 中继配置是全局的，探测接口用锁串行执行，避免并发探测互相改配置。
- 探测结果为一次性快照（页面不实时推送）；时间线精度到毫秒。
- 仅实现 NOOP 验证，不探测真实发信（MAIL/RCPT/DATA）流程。
- 演练只连首选 relay-a（需求即"首选测试中继"），同一时刻仅一个演练会话；
  页面用 800ms 轮询刷新状态而非推送。
- 演练的积压上限按"应答行"计数（64 条）；暂停期间若长时间不恢复，中继发送缓冲
  被背压顶满后其 `drain` 会挂起，这是有意的反压行为，恢复后自动继续。
- 本环境未安装 Docker，未能实跑 `docker compose up --build`；改动未涉及 Dockerfile
  与 compose 结构，已用等价的本地三进程方式完成端到端验证。
