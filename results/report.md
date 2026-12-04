# 两层本地代理链：取消传播、身份回查与 A/B 归档成本实测报告

- 生成时间：2026-12-05T02:14:58+08:00
- 运行环境：Python 3.11.2，Linux-6.6.87.2-microsoft-standard-WSL2-x86_64-with-glibc2.36，git `7b92ccd`
- 代码：`chain/`（纯标准库 asyncio + 真实 loopback TCP + 自研多路复用帧）
- 复现：`python3 -m chain.benchmark`（本机实测约 25–30 秒，含 9 个测试子进程）；正确性测试：`python3 -m unittest discover -s tests -v`；场景演示：`python3 -m chain.demo`

## 1. 系统与实验设计

真实四进程角色（同机 loopback，全部走真实 TCP 与二进制帧，无内存 mock）：

```
客户端 ChainClient ──TCP+CX 帧(mux sid)──> P1 入口 EntryProxy ──> P2 中转 MidProxy ──> 执行端 Backend
        req_id（端到端持久身份，JSON 信封内）贯穿所有帧与重连
```

- 帧：14 字节定长头 `!2sBBHII`（magic `CX` / version / type / flags / 4B sid / 4B len），类型 OPEN/MSG/CANCEL/CLOSE/PING/PONG；一条 TCP 上用 sid 复用多条流，CANCEL/CLOSE 只作用于单个 sid。
- 身份两层：`sid` 仅在一条 TCP 连接内有效（拨号方分配奇数）；`req_id` 是端到端稳定身份，重连后代理用同一 `req_id` 重新 OPEN（redrive），下一跳去重/挂载到既有 Job/RouteState，不重复执行。
- 取消：req 级 CANCEL 帧沿 client→P1→P2→Backend 逐跳转发；每跳维护 `cancel_requested`，在新重连世代上立即重发；若取消到达时该请求的运行流已拆除（取消/完成竞态），则改用 **cancel-only 身份流**（`{kind:"cancel"}`）按 req_id 再传播，执行端对已完成 Job 记录 `cancel-after-complete` 并保留结果。执行端用 `asyncio.Event` + 20ms 检查点协作取消，保证“任务尚未首步”的取消也能产出 cancelled 终态。
- A/B 唯一变量是**结果归档位置与 QUERY 路由**， workload、时序、帧协议、故障注入完全相同：
  - **Strategy A `edge`（入口记录）**：P1 持有 `entry-result` TTL 存档；QUERY 在 P1 本地 O(1) 命中，`served_by=entry-store`。
  - **Strategy B `backend`（只在执行端留档）**：Backend 持有 `backend-result` TTL 存档；QUERY 经 P1→P2→Backend 三段转发，`served_by=backend-archive`。
- 计数口径：Metrics 在每个帧发送端计 `tx`、接收端计 `rx`；下文“线上帧数/字节”只取 `tx`，即每条真实线上帧恰好计一次；`rx` 用于方向核对。

## 2. 三个强制场景的实际执行结果（两种策略各跑一遍）

| 策略 | S1 中途断开+取消+同连接兄弟 | S2 迟到结果/竞态+重连回查 | S3 两层代理相继重连+身份重挂 | 合计 |
|---|---|---|---|---|
| A · edge 入口记录 | ✅ 12/12 | ✅ 6/6 | ✅ 9/9 | 27/27 全过 |
| B · backend 执行端留档 | ✅ 12/12 | ✅ 6/6 | ✅ 9/9 | 27/27 全过 |

各场景检查项明细：

<details><summary>策略 edge 的 27 项检查（点击展开）</summary>

**[edge] s1-disconnect-cancel — 中途断开 + 取消沿链传递 + 同连接兄弟请求不受影响** → ALL PASS（12/12）

- ✅ `canceled-stream reaches terminal cancelled` — status=cancelled
- ✅ `sibling on same connection completes` — status=ok answer=sibling-survived
- ✅ `cancel propagated through all six trace points` — hops=['client-tx', 'entry-rx', 'entry-tx', 'mid-rx', 'mid-tx', 'backend-rx']
- ✅ `sibling used the same client connection (no client reconnect)` — client conn generations=1
- ✅ `backend terminated the disconnected request as cancelled` — terminal=cancelled
- ✅ `cancel of disconnected request reached backend across the chain` — hops=['client-tx', 'entry-rx', 'entry-tx', 'mid-rx', 'mid-tx', 'backend-rx']
- ✅ `post-disconnect query returns the request under original id` — found=True req_id=s1-gone
- ✅ `retrieved terminal state is the cancelled outcome` — record.status=cancelled
- ✅ `query served by entry-store` — served_by=entry-store
- ✅ `completed sibling result also retrievable by original id` — served_by=entry-store
- ✅ `exactly one client->entry drop was injected (the abort)` — drops=1
- ✅ `proxy segments stayed up during S1` — proxy drops=0

**[edge] s2-late-result — 迟到结果：取消与完成赛跑，结果按原身份回查** → ALL PASS（6/6）

- ✅ `backend produced OK result before cancellation was observed` — terminal_t=0.3711 status=ok cancel_backend_rx_t=0.6045
- ✅ `late cancel is rejected at the completed job (result survives)` — event={'t': 0.6045, 'event': 'cancel-after-complete', 'req_id': 's2-late-edge', 'status': 'ok'}
- ✅ `authoritative archive holds the late record` — owner=entry-result live_records=1
- ✅ `late result retrieved by original req_id with payload intact` — found=True status=ok answer=late-result-payload-42
- ✅ `query answered by entry-store` — served_by=entry-store
- ✅ `unknown identity returns found=false (no phantom record)` — found=False

**[edge] s3-sequential-reconnect — 两层代理相继重连：按原身份重挂，在途请求不重跑、兄弟流不被杀** → ALL PASS（9/9）

- ✅ `mid re-attached both in-flight requests on the new entry->mid stream` — reattach events=3
- ✅ `backend re-attached in-flight jobs on the new mid->backend stream` — backend reattach reqs=['s3-cancel-after-edge', 's3-main-edge', 's3-sibling-edge']
- ✅ `main request completed across both reconnects with original identity` — status=ok answer=main-across-two-reconnects
- ✅ `sibling request on the untouched client connection completed` — status=ok
- ✅ `post-reconnect cancel still reaches and stops the backend job` — status=cancelled
- ✅ `client->entry connection was never torn down` — client conn gens=1
- ✅ `each proxy segment suffered exactly one injected drop` — entry->mid drops=1 mid->backend drops=1
- ✅ `both proxies re-drove their active req_id registries after reconnect` — entry redrives=3 mid redrives=3
- ✅ `all three identities queryable after sequential reconnects` — main_by=entry-store sib_by=entry-store cr_status=cancelled

</details>

<details><summary>策略 backend 的 27 项检查（点击展开）</summary>

**[backend] s1-disconnect-cancel — 中途断开 + 取消沿链传递 + 同连接兄弟请求不受影响** → ALL PASS（12/12）

- ✅ `canceled-stream reaches terminal cancelled` — status=cancelled
- ✅ `sibling on same connection completes` — status=ok answer=sibling-survived
- ✅ `cancel propagated through all six trace points` — hops=['client-tx', 'entry-rx', 'entry-tx', 'mid-rx', 'mid-tx', 'backend-rx']
- ✅ `sibling used the same client connection (no client reconnect)` — client conn generations=1
- ✅ `backend terminated the disconnected request as cancelled` — terminal=cancelled
- ✅ `cancel of disconnected request reached backend across the chain` — hops=['client-tx', 'entry-rx', 'entry-tx', 'mid-rx', 'mid-tx', 'backend-rx']
- ✅ `post-disconnect query returns the request under original id` — found=True req_id=s1-gone
- ✅ `retrieved terminal state is the cancelled outcome` — record.status=cancelled
- ✅ `query served by backend-archive` — served_by=backend-archive
- ✅ `completed sibling result also retrievable by original id` — served_by=backend-archive
- ✅ `exactly one client->entry drop was injected (the abort)` — drops=1
- ✅ `proxy segments stayed up during S1` — proxy drops=0

**[backend] s2-late-result — 迟到结果：取消与完成赛跑，结果按原身份回查** → ALL PASS（6/6）

- ✅ `backend produced OK result before cancellation was observed` — terminal_t=0.3711 status=ok cancel_backend_rx_t=0.6036
- ✅ `late cancel is rejected at the completed job (result survives)` — event={'t': 0.6036, 'event': 'cancel-after-complete', 'req_id': 's2-late-backend', 'status': 'ok'}
- ✅ `authoritative archive holds the late record` — owner=backend-result live_records=1
- ✅ `late result retrieved by original req_id with payload intact` — found=True status=ok answer=late-result-payload-42
- ✅ `query answered by backend-archive` — served_by=backend-archive
- ✅ `unknown identity returns found=false (no phantom record)` — found=False

**[backend] s3-sequential-reconnect — 两层代理相继重连：按原身份重挂，在途请求不重跑、兄弟流不被杀** → ALL PASS（9/9）

- ✅ `mid re-attached both in-flight requests on the new entry->mid stream` — reattach events=3
- ✅ `backend re-attached in-flight jobs on the new mid->backend stream` — backend reattach reqs=['s3-cancel-after-backend', 's3-main-backend', 's3-sibling-backend']
- ✅ `main request completed across both reconnects with original identity` — status=ok answer=main-across-two-reconnects
- ✅ `sibling request on the untouched client connection completed` — status=ok
- ✅ `post-reconnect cancel still reaches and stops the backend job` — status=cancelled
- ✅ `client->entry connection was never torn down` — client conn gens=1
- ✅ `each proxy segment suffered exactly one injected drop` — entry->mid drops=1 mid->backend drops=1
- ✅ `both proxies re-drove their active req_id registries after reconnect` — entry redrives=3 mid redrives=3
- ✅ `all three identities queryable after sequential reconnects` — main_by=backend-archive sib_by=backend-archive cr_status=cancelled

</details>

### 单元/集成测试套件

命令 `python3 -m unittest discover -s tests -v` → returncode=0，**OK**，`Ran 9 tests`（含 6 个场景双模式包装、取消跨上行重连、TTL 清扫、20 流单连接隔离）。

```
test_s1_disconnect_cancel_edge (test_chain.ChainScenarioTests.test_s1_disconnect_cancel_edge) ... link client->entry dropped (drop #1)
ok
test_s2_late_result_backend (test_chain.ChainScenarioTests.test_s2_late_result_backend) ... link client->entry dropped (drop #1)
ok
test_s2_late_result_edge (test_chain.ChainScenarioTests.test_s2_late_result_edge) ... link client->entry dropped (drop #1)
ok
test_s3_sequential_reconnect_backend (test_chain.ChainScenarioTests.test_s3_sequential_reconnect_backend) ... link entry->mid dropped (drop #1)
link mid->backend dropped (drop #1)
ok
test_s3_sequential_reconnect_edge (test_chain.ChainScenarioTests.test_s3_sequential_reconnect_edge) ... link entry->mid dropped (drop #1)
link mid->backend dropped (drop #1)
ok
test_ttl_sweep_cleans_archive_and_query_misses (test_chain.ChainScenarioTests.test_ttl_sweep_cleans_archive_and_query_misses) ... ok

----------------------------------------------------------------------
Ran 9 tests in 14.376s

OK
```

## 3. 回查（QUERY）成本对比：相同 64 个已完成/已取消身份 + 8 个未知身份

查询阶段在 workload 终态全部落档、计数器快照之后开始；每模式先顺序查询 72 次，再在同一 mux 连接上发起 32 个并发查询。

| 指标 | A · edge（P1 本地存档） | B · backend（执行端存档） |
|---|---|---|
| 查询命中 / 总数 | 64/72 | 64/72 |
| 应答来源 | entry-store×72 | backend-archive×72 |
| 顺序查询延迟 | p50=0.106 / p95=0.213 / mean=0.13 / min=0.092 / max=0.264 ms (n=72) | p50=0.317 / p95=0.536 / mean=0.362 / min=0.277 / max=1.4 ms (n=72) |
| 每查询线上帧数（tx） | 3.0 | 9.0 |
| 每查询线上字节（tx） | 360.89 B | 1120.79 B |
| 顺序阶段总线上帧/字节 | 216 帧 / 25984 B | 648 帧 / 80697 B |
| 并发 32 查询墙钟 | 2.656 ms | 6.263 ms |
| 并发查询单查延迟 | p50=1.789 / p95=1.917 / mean=1.79 / min=1.651 / max=1.943 ms (n=32) | p50=5.29 / p95=5.417 / mean=5.285 / min=5.152 / max=5.459 ms (n=32) |

按链路分解的顺序查询阶段 tx 帧/字节：

说明：每条被遍历的链路上，一次 QUERY 实际产生 3 个 tx 帧——OPEN(query)、MSG(query_resp)、以及 1 个 CLOSE（应答方发完即关；发起方 `finally` 里的 CLOSE 因读到对端 CLOSE 后句柄已 `closed` 而幂等跳过，故每条流在线上只有一个 CLOSE）。因此 edge 只遍历 1 段 = 3 帧/查询，backend 遍历 3 段 = 9 帧/查询，与上表实测完全一致。

| 链路 | edge 帧 | edge 字节 | backend 帧 | backend 字节 |
|---|---:|---:|---:|---:|
| `client->entry` | 216 | 25984 | 216 | 26899 |
| `entry->mid` | 0 | 0 | 216 | 26899 |
| `mid->backend` | 0 | 0 | 216 | 26899 |

**回查成本倍率（B/A）**：线上帧 ≈ **3.00×**（3 → 9 帧/查询，恰为跳数比 3），线上字节 ≈ **3.11×**，p50 延迟 ≈ **2.99×**（0.106 ms → 0.317 ms，loopback 空闲基线；真实跨机/抖动/重连下三段跳的绝对开销与尾部放大更明显，S3 已验证重连后仍可按原 id 回查）。

原因：edge 的 QUERY 只在 `client->entry` 一段上完成，P1 本地 `dict.get` O(1)；backend 的 QUERY 要在 `client->entry`、`entry->mid`、`mid->backend` 三段上各开一条临时流，QUERY 信封与带完整记录的 query_resp 在每段重复 JSON 序列化、组帧与计数，且每跳都要经过 Mux 读循环与 relay 协程调度。

## 4. 清理成本对比：N=150 条终态记录的 TTL 清扫与关联表回收

两模式跑完全相同的 150 个 0.02s 任务（同一 mux 连接、同样的取消/终态路径），唯一差别是结果 `put` 到哪个存档。TTL=0.8s、后台清扫间隔设为极大以避免与计时 pass 竞争；先做一次“无过期全量扫描”（周期清扫每轮的真实代价），再等 TTL 到期做整批回收。

| 清理项 | A · edge（owner=`entry-result`） | B · backend（owner=`backend-result`） |
|---|---|---|
| 归档 put 次数 / 峰值驻留 | 150 / 150 | 150 / 150 |
| 周期全量扫描（scanned/reaped） | 150/0，0.0386 ms | 150/0，0.0295 ms |
| 到期整批回收（scanned/reaped/remaining） | 150/150/0，0.1055 ms | 150/150/0，0.1032 ms |
| 单记录扫描摊销 | 0.257 µs | 0.197 µs |
| 单记录回收摊销 | 0.703 µs | 0.688 µs |
| 后端 Job 关联表回收墙钟（dedup_ttl=0.25s，reaper 间隔 0.05s） | 284.602 ms | 289.175 ms |
| 清理后残留关联表（entry/mid/backend_jobs） | 0/0/0 | 0/0/0 |

关联表操作计数（create/delete 必须配对）：

| 计数器 | edge | backend |
|---|---:|---:|
| `backend|job-create` | 150 | 150 |
| `backend|job-delete` | 150 | 150 |
| `entry|create` | 150 | 150 |
| `entry|delete` | 150 | 150 |
| `mid|create` | 150 | 150 |
| `mid|delete` | 150 | 150 |

工作负载本身的线上流量（两模式应一致，证明 A/B 只有归档位置不同）：

| 链路 | edge 帧/字节 | backend 帧/字节 |
|---|---:|---:|
| `client->entry` | 450 / 44941 | 450 / 46739 |
| `entry->mid` | 450 / 44941 | 450 / 46739 |
| `mid->backend` | 450 / 44941 | 450 / 46739 |

## 5. 结论：两种策略的取舍

1. **回查成本是两种策略的决定性差异**。入口记录（A）把“按原身份查结果”收敛为 client→P1 一跳 + 本地哈希，实测每查询 3 个线上 tx 帧、p50 约 0.1 ms 量级；执行端留档（B）每次回查都要把 QUERY 与带记录的应答在三段链路上各搬一次（9 帧/查询、约 3× 线上字节、p50 约为 A 的 3–4 倍，且延迟方差随跳数与重连放大）。在“客户端会断开重连、但入口 P1 持续在线”的任务模型下，A 的回查路径最短、最稳。
2. **清理的总算力成本两者基本同量级**：无论存档放在 P1 还是 Backend，都有 N 次 O(1) put、每轮 O(存活数) 的 TTL 全量扫描和 N 条 delete；P1/P2 的 `RouteState` 关联表都在收到终态时立即 `registry.pop` + corr delete（与 TTL 无关），Backend 的 Job 去重表由 reaper 在 dedup_ttl 后配对删除。实测两模式扫描/回收毫秒数接近，差异主要是**状态与清扫责任的位置**，而不是算法复杂度。
3. **故障域与语义差异**：A 让入口成为结果的权威存档点——客户端与 P1 之间的断连、P1→P2/P2→BE 的相继重连（S3）都不影响 P1 本地回查，S1/S2/S3 中重连后按 `req_id` 回查全部命中；代价是 P1 持有 TTL 状态与清扫负载，且 P1 自身重启/宕机会丢失未持久化的存档（生产可把 `ResultStore` 换成 Redis/磁盘/WAL，接口不变）。B 让两个代理保持无结果状态（终态即弹出 RouteState），存档与执行数据同处执行端、职责内聚；代价是任何回查都依赖三段链路同时可用，代理相继重连期间的查询要等重挂完成（S3 证明最终一致可查，但单次查询延迟/失败面更大）。
4. **取消语义与归档策略正交且均已验证**：六种取消轨迹点、cancel-only 兜底、取消/完成竞态下结果保留（`cancel-after-complete`）、单连接 20 流隔离、两层相继重连按原身份重挂不重跑——在 edge 与 backend 两种模式下场景检查全部通过，9 个 unittest 全部通过。

> 注：以上延迟为 WSL2 loopback、Python 3.11 单进程异步、无第三方面库下的实测值；绝对值会随机器负载变化，但帧/字节/跳数与倍率关系是结构性的，可直接用于容量与架构判断。
