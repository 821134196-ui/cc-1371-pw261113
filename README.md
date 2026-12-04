# 两层本地代理链：取消传播 · 原身份回查 · 连接复用隔离 · A/B 归档成本实测

一个**真实可运行**的两层本地代理链：

```
客户端 ChainClient
   │  真实 TCP loopback + 自研二进制多路复用帧（CX/1）
   ▼
P1 入口代理 EntryProxy（edge 策略下在此记录权威结果）
   │  Link 监督者：断连自动重连 + 按 req_id 重驱
   ▼
P2 中转代理 MidProxy
   │  Link 监督者：断连自动重连 + 按 req_id 重驱
   ▼
执行端 Backend（分块协作式任务；backend 策略下在此维护权威归档）
```

所有场景都跑在**真实 TCP 套接字、真实帧、真实重连**之上（`asyncio`，Python 3.11 标准库，
无第三方依赖），不是进程内 mock。

## 要回答的问题

长请求经过两层代理。客户端取消时，后端可能还没开始执行，也可能已经产出结果；
代理必须沿请求链传递取消，同时让**已完成的请求能按原始身份 `req_id` 查回结果**；
一条 TCP 连接上复用的其他请求不能被连带终止。在此基础上，对比两种归档策略的
**清理成本**（TTL 记录、周期清扫、关联表回收）与**回查成本**（跳数、帧数、字节、延迟）：

- **策略 A `edge`（入口记录）**：P1 持有 `entry-result` TTL 存档，QUERY 在入口本地应答。
- **策略 B `backend`（只在执行端留档）**：Backend 持有 `backend-result` TTL 存档，
  QUERY 经 P1→P2→Backend 三段转发。

## 三个强制实景场景（两种策略各跑一遍，检查全部通过）

| 场景 | 注入的真实故障/竞态 | 验证点 |
|---|---|---|
| **S1 中途断开 + 取消** | 运行中发 CANCEL，随后 `abort()` 客户端 TCP；同一连接上还有兄弟流 | 取消经 6 个轨迹点到达后端；断开请求按原 `req_id` 回查到 `cancelled`；兄弟流 `ok` 且使用同一客户端连接 |
| **S2 迟到结果** | 每跳注入 0.25s 取消转发延迟，使 0.35s 任务先完成、取消后到；客户端同时断连重连 | 复现 cancel/completion 交叉：后端先产 `ok`（`terminal_t < backend-rx_cancel_t`），迟到取消记 `cancel-after-complete` 且结果保留；重连后按原 id 回查到完整 payload；未知 id 返回 `found=false` |
| **S3 两层相继重连** | 先 abort P1↔P2，重连并 redrive 后再 abort P2↔Backend；期间 3 条流复用客户端连接 | 两层各恰好一次 drop/重连；代理按 `req_id` 重挂（backend `reattach` 去重，不重跑）；重连后发的取消仍到达；3 个身份（含被取消者）全部可查；客户端连接世代恒为 1 |

另有单元/集成测试 9 个（`python3 -m unittest discover -s tests -v`，
含 20 流单连接隔离、取消跨上行重连、TTL 清扫回收），在 unittest 的 debug 事件循环下也连续全绿。

## 关键设计

### 帧协议与多路复用（`chain/protocol.py`, `chain/mux.py`）

- 14 字节定长头 `struct.Struct("!2sBBHII")`：magic `CX`、version=1、type、flags、
  4 字节 `sid`、4 字节 payload 长度；payload 为 JSON 信封。
- 帧类型：`OPEN=1 MSG=2 CANCEL=3 CLOSE=4 PING=5 PONG=6`。
- 一条 TCP 连接上每个逻辑流一个 `StreamHandle`（独立 inbox 队列）；帧按 `sid` 分发，
  CANCEL/CLOSE 只作用于单个 sid，**不会终止同连接的兄弟流**。
- 写路径有 per-session 异步写锁；读循环按帧计数（tx/rx、链路、类型、线字节）。

### 两层身份（`req_id`  vs  `sid`）

- `sid` 是**每条 TCP 连接内**的复用标识（拨号方分配奇数），连接重建即失效。
- `req_id`（`req-<uuid12>`）是 JSON 信封内的**端到端持久身份**，跨流、跨重连、跨跳不变。
- 代理为每个活动 `req_id` 维护 `RouteState`（下游流集合、当前上游世代 `up_gen`、
  取消标志、终态）。重连 hook 对 registry 中所有活动请求在新流上用同一 `run_env`
  重新 OPEN（redrive，世代 +1）；下一跳发现同一 `req_id` 已存在则挂载为 waiter
  （`downstream-reattach` / `backend-reattach`），已完成的 Job 直接回放终态，**不重复执行**。

### 取消传播与竞态兜底（`chain/nodes.py`）

- 正常路径：客户端 CANCEL 帧 → P1 下游读循环 → `_send_cancel_up` → 当前上游世代
  CANCEL 帧 → P2 → Backend 每流读循环 → `Backend.request_cancel`。
- **协作式取消为唯一权威信号**：`Job.cancel_event` 在每个检查点（含任务首步之前）检查；
  不使用 `task.cancel()` 打断尚未首步的任务——Python 3.11 中对未首步任务调用
  `task.cancel()` 会让协程体完全不执行、永不产出终态（本仓库曾由此导致流挂死，
  已由微实验定位并修复）。`_execute` 对取消/异常/关闭都保证产出唯一终态。
- **cancel-only 兜底**：若取消到达某跳时该请求的运行流已随终态拆除（S2 竞态、
  或取消转发延迟期间终态已过），该跳改为开一条 `{kind:"cancel"}` 身份流按 `req_id`
  再传播；Backend 回 `cancel_ack`，对已完成 Job 记 `cancel-after-complete`。
- 取消标志在 `RouteState` 上粘滞：重连后 `_arm_upstream` 发现 `cancel_requested`
  会在新世代上立即补发取消（测试 `test_cancel_survives_uplink_reconnect` 覆盖）。

### 归档、TTL 与关联表回收（`chain/stores.py`, `chain/nodes.py`）

- `ResultStore`：`req_id → (record, expires_at)`，`put/get` O(1)；后台 sweeper
  按 `sweep_interval` 全量扫描，过期记录 `delete-sweep`；`get` 也带惰性过期。
  每次 sweep 记录扫描数/回收数/剩余/耗时。
- 代理侧 `RouteState` 关联表在收到终态时 `registry.pop` + `corr_op(delete)`，
  与 TTL 无关、终态即回收；Backend 的 `Job` 表由 `_job_reaper` 在 `dedup_ttl`
  后删除（用于重连重挂时回放终态的去重窗口）。
- A/B 仅改变 `TopoConfig.mode`：`edge` 时 P1 创建 store 且 `_handle_query` 本地应答；
  `backend` 时 Backend 创建 archive 且 QUERY 逐跳 relay。workload 与计时完全相同。

### 可观测性（`chain/stores.py::Metrics`）

统一计数器与事件流：按 `(direction, link, frame_type)` 的帧计数、按链路的线字节、
`store_ops(node, op)`（put/get-hit/get-miss/delete-sweep…）、`corr_ops(node, op)`
（create/delete/job-delete）、连接事件、六跳取消轨迹（含 `mode=frame|cancel-only`）、
查询日志、sweep 日志、带相对单调时间戳的场景事件。benchmark 用前后快照差分归因。

## 运行

```bash
# 1) 正确性测试（9 个；unittest 的 debug 事件循环，约 15s，需在 /workspace 下）
python3 -m unittest discover -s tests -v

# 2) 三个场景的逐行时间线演示（默认 edge 策略；约 10s）
python3 -m chain.demo
python3 -m chain.demo --mode backend
python3 -m chain.demo --mode both

# 3) A/B 成本基准：场景矩阵(双模式) + 查询成本 + 150 条清扫成本 + 测试子进程
#    产出 results/benchmark.json 与 results/report.md（约 1 分钟）
python3 -m chain.benchmark
python3 -m chain.benchmark --quick   # 跳过测试子进程
```

## 产物

- `results/report.md` — 中文实测对比报告（场景检查表、查询延迟/帧/字节表、
  清扫与关联表回收表、倍率与结论），由 `chain/benchmark.py` 生成。
- `results/benchmark.json` — 全部原始测量数据（每查询样本、计数器差分、
  sweep 记录、场景检查明细、测试输出摘要）。

## 目录

```
chain/
  protocol.py   帧常量/编解码、req_id、envelope、read_frame
  mux.py        MuxSession/StreamHandle/MuxServer（多路复用、读循环、写锁）
  links.py      Link 监督者：拨号、重连、drop 注入、redrive hook
  stores.py     Metrics 证据面 + TTL ResultStore + sweeper
  nodes.py      TopoConfig/RouteState/Job/Backend/ProxyNode(Entry/Mid)/Topology
  client.py     ChainClient/ClientCall：run/cancel/query/drop/reconnect
  scenarios.py  S1/S2/S3 实景脚本 + Check/Report + run_all
  benchmark.py  A/B 成本基准与 report.md/json 生成
  demo.py        verbose 场景演示入口
tests/test_chain.py  9 个 unittest
results/         benchmark 输出（运行后生成）
```

## 边界与可演进点

- 负载是可配置时长/检查粒度的分块协作任务（`duration`、`chunk`），用于确定性地
  制造“未开始/进行中/已完成”三种取消时序；真实执行体可替换 `Backend._execute`。
- 存档为进程内内存 TTL 表（接口即 `put/get`）；生产可替换为 Redis/ SQLite/WAL，
  取消与重连协议无需改动。
- 所有测量在 WSL2 loopback、Python 3.11.2、单进程 asyncio 下取得；延迟绝对值随机器
  变化，但帧/字节/跳数与倍率是协议的结构性属性。
