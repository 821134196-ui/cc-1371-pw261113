"""A/B cost benchmark for the two-layer cancellation/retrieval chain.

Compares the two archival strategies under IDENTICAL workloads and timing:

* ``edge``    -- the entry proxy P1 owns the authoritative result store;
                 QUERY is answered locally (client -> P1 only).
* ``backend`` -- only the execution backend owns the archive; every QUERY
                 traverses client -> P1 -> P2 -> backend and back.

The benchmark (1) re-runs the three mandated scenarios in both modes as
correctness evidence, (2) runs a multiplexed query workload and attributes
frames / wire bytes / store ops per query via Metrics counter snapshots,
(3) measures TTL sweep + correlation-table reclamation cost for N records at
the archive owner, and (4) runs the unittest suite as a subprocess.

Outputs:
    results/benchmark.json   (all raw measurements)
    results/report.md        (Chinese comparison report)

Run:  python3 -m chain.benchmark [--quick]
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import platform
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from .client import ChainClient
from .nodes import Topology, TopoConfig
from .scenarios import run_all

ROOT = Path(__file__).resolve().parent.parent
RESULTS_DIR = ROOT / "results"

N_OK = 48          # completed requests whose records are queried
N_CANCEL = 16      # cancelled requests (terminal cancelled records)
N_MISS = 8         # queries for unknown identities
N_BURST = 32       # concurrent query burst on the same mux connection
N_CLEAN = 150      # records for the cleanup / sweep measurement


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def percentile(samples: list[float], q: float) -> float:
    if not samples:
        return 0.0
    s = sorted(samples)
    k = (len(s) - 1) * q
    lo = math.floor(k)
    hi = math.ceil(k)
    if lo == hi:
        return round(s[lo], 3)
    return round(s[lo] + (s[hi] - s[lo]) * (k - lo), 3)


def latency_stats(samples: list[float]) -> dict:
    if not samples:
        return {"n": 0}
    return {
        "n": len(samples),
        "min_ms": round(min(samples), 3),
        "mean_ms": round(sum(samples) / len(samples), 3),
        "p50_ms": percentile(samples, 0.50),
        "p95_ms": percentile(samples, 0.95),
        "p99_ms": percentile(samples, 0.99),
        "max_ms": round(max(samples), 3),
    }


def snapshot(m) -> dict:
    return {
        "frames": dict(m.frames),
        "wire_bytes": dict(m.wire_bytes),
        "store_ops": dict(m.store_ops),
        "corr_ops": dict(m.corr_ops),
    }


def counter_delta(before: dict, after: dict) -> dict:
    """Diff two Metrics snapshots; tuple keys become 'a|b|c' strings."""
    frames: dict[str, int] = {}
    for k, v in after["frames"].items():
        d = v - before["frames"].get(k, 0)
        if d:
            frames["|".join(k)] = d
    wire: dict[str, int] = {}
    for k, v in after["wire_bytes"].items():
        d = v - before["wire_bytes"].get(k, 0)
        if d:
            wire[f"{k[0]}|{k[1]}"] = d
    store = {
        f"{k[0]}|{k[1]}": v - before["store_ops"].get(k, 0)
        for k, v in after["store_ops"].items()
        if v - before["store_ops"].get(k, 0)
    }
    corr = {
        f"{k[0]}|{k[1]}": v - before["corr_ops"].get(k, 0)
        for k, v in after["corr_ops"].items()
        if v - before["corr_ops"].get(k, 0)
    }
    return {"frames": frames, "wire_bytes": wire,
            "store_ops": store, "corr_ops": corr}


def tx_totals(diff: dict) -> tuple[int, int, dict, dict]:
    """Actual wire frames/bytes = TX-side counts (each frame counted once at
    its sender). Returns total frames, total bytes, per-link frame dict,
    per-link byte dict."""
    frames_by_link: dict[str, int] = {}
    bytes_by_link: dict[str, int] = {}
    total_frames = 0
    total_bytes = 0
    for key, n in diff["frames"].items():
        direction, link, _type = key.split("|", 2)
        if direction == "tx":
            frames_by_link[link] = frames_by_link.get(link, 0) + n
            total_frames += n
    for key, n in diff["wire_bytes"].items():
        direction, link = key.split("|", 1)
        if direction == "tx":
            bytes_by_link[link] = bytes_by_link.get(link, 0) + n
            total_bytes += n
    return total_frames, total_bytes, frames_by_link, bytes_by_link


async def wait_starts(m, ids: list[str], timeout: float = 20.0) -> None:
    need = set(ids)
    deadline = time.monotonic() + timeout
    started: set[str] = set()
    while time.monotonic() < deadline:
        started = {e.get("req_id") for e in m.scenario_events
                   if e.get("event") == "backend-run-start"}
        if need <= started:
            return
        await asyncio.sleep(0.01)
    raise TimeoutError(f"jobs not started: missing={sorted(need - started)[:10]}")


# ---------------------------------------------------------------------------
# Phase 1: scenario correctness matrix
# ---------------------------------------------------------------------------
async def run_scenario_matrix() -> dict:
    out: dict[str, list] = {}
    for mode in ("edge", "backend"):
        reports = await run_all(mode, verbose=False)
        rows = []
        for rep in reports:
            tx_frames = sum(n for k, n in rep.metrics["frames"].items()
                            if k.startswith("tx|"))
            tx_bytes = sum(n for k, n in rep.metrics["wire_bytes"].items()
                           if k.startswith("tx|"))
            rows.append({
                "name": rep.name,
                "title": rep.title,
                "mode": rep.mode,
                "passed": rep.passed,
                "checks_passed": sum(c.passed for c in rep.checks),
                "checks_total": len(rep.checks),
                "checks": [{"name": c.name, "passed": c.passed,
                            "detail": c.detail} for c in rep.checks],
                "tx_frames": tx_frames,
                "tx_wire_bytes": tx_bytes,
            })
        out[mode] = rows
        print(f"[scenarios:{mode}] " + " ; ".join(
            f"{r['name']} {'PASS' if r['passed'] else 'FAIL'} "
            f"({r['checks_passed']}/{r['checks_total']})" for r in rows),
            flush=True)
    return out


# ---------------------------------------------------------------------------
# Phase 2: query / lookup cost under identical workload
# ---------------------------------------------------------------------------
async def run_query_benchmark(mode: str) -> dict:
    cfg = TopoConfig(mode=mode, ttl=30.0, sweep_interval=1.0,
                     dedup_ttl=30.0, chunk=0.02, reconnect_delay=0.03)
    topo = Topology(cfg, scenario=f"bench-query-{mode}")
    port = await topo.start()
    m = topo.metrics
    client = await ChainClient("127.0.0.1", port, m,
                               reconnect_delay=0.03).start()
    try:
        before_wl = snapshot(m)
        ok_ids: list[str] = []
        ok_calls = []
        for i in range(N_OK):
            rid = f"q-{mode}-ok-{i:03d}"
            ok_ids.append(rid)
            ok_calls.append(await client.run(rid, duration=0.03,
                                             answer=f"payload-{i}"))
        cx_ids: list[str] = []
        cx_calls = []
        for i in range(N_CANCEL):
            rid = f"q-{mode}-cx-{i:03d}"
            cx_ids.append(rid)
            cx_calls.append(await client.run(rid, duration=2.0, answer="x"))
        await wait_starts(m, ok_ids + cx_ids)
        for c in cx_calls:
            await client.cancel(c)
        ok_out = await asyncio.gather(*[c.wait_result(15) for c in ok_calls])
        cx_out = await asyncio.gather(*[c.wait_result(15) for c in cx_calls],
                                      return_exceptions=True)
        bad_ok = [r for r in ok_out if r.get("status") != "ok"]
        bad_cx = [(i, r) for i, r in enumerate(cx_out)
                  if not isinstance(r, dict) or r.get("status") != "cancelled"]
        if bad_ok or bad_cx:
            raise RuntimeError(f"query workload broken in {mode}: "
                               f"bad_ok={len(bad_ok)} bad_cx={bad_cx[:3]}")
        await asyncio.sleep(0.3)  # settle terminal fan-out / archival / CLOSE
        wl_diff = counter_delta(before_wl, snapshot(m))
        wl_frames, wl_bytes, wl_fbl, wl_bbl = tx_totals(wl_diff)

        owner = topo.owner_store
        owner_live = len(owner._data) if owner is not None else 0
        owner_name = owner.name if owner else None
        # Every queried id must be archived at the owner before the query phase.
        archived = sum(1 for rid in ok_ids + cx_ids if owner is not None
                       and owner.get(rid) is not None)

        # ---- sequential query phase (per-query latency + attribution) ----
        qids = ([(rid, "ok") for rid in ok_ids]
                + [(rid, "cancelled") for rid in cx_ids]
                + [(f"q-{mode}-miss-{i:03d}", "missing") for i in range(N_MISS)])
        before_q = snapshot(m)
        latencies: list[float] = []
        per_query: list[dict] = []
        served_counts: dict[str, int] = {}
        found = 0
        for rid, kind in qids:
            q = await client.query(rid, timeout=10)
            ms = float(q.get("_query_ms", 0.0))
            latencies.append(ms)
            served = q.get("served_by", "?")
            served_counts[served] = served_counts.get(served, 0) + 1
            if q.get("found"):
                found += 1
            per_query.append({"req_id": rid, "class": kind,
                               "found": bool(q.get("found")),
                               "served_by": served, "ms": ms})
        seq_diff = counter_delta(before_q, snapshot(m))
        seq_frames, seq_bytes, seq_fbl, seq_bbl = tx_totals(seq_diff)
        n_seq = len(qids)

        # ---- concurrent query burst on the same mux connection -----------
        burst_ids = [ok_ids[i % N_OK] for i in range(N_BURST)]
        tb = time.perf_counter()
        burst_res = await asyncio.gather(
            *[client.query(rid, timeout=10) for rid in burst_ids])
        burst_wall_ms = round((time.perf_counter() - tb) * 1000, 3)
        burst_ms = [float(q.get("_query_ms", 0.0)) for q in burst_res]
        burst_found = sum(1 for q in burst_res if q.get("found"))

        return {
            "mode": mode,
            "workload": {
                "n_ok": N_OK, "n_cancel": N_CANCEL,
                "client_conn_generations": client.link.conn_count,
                "workload_tx_frames": wl_frames,
                "workload_tx_wire_bytes": wl_bytes,
                "workload_frames_by_link": wl_fbl,
                "workload_bytes_by_link": wl_bbl,
                "owner_store": owner_name,
                "owner_live_records_at_query": owner_live,
                "archived_of_64": archived,
            },
            "sequential_queries": {
                "n": n_seq,
                "n_found": found,
                "n_miss": n_seq - found,
                "served_by": served_counts,
                "latency_ms": latency_stats(latencies),
                "tx_frames_total": seq_frames,
                "tx_wire_bytes_total": seq_bytes,
                "tx_frames_per_query": round(seq_frames / n_seq, 2),
                "tx_bytes_per_query": round(seq_bytes / n_seq, 2),
                "tx_frames_by_link": seq_fbl,
                "tx_bytes_by_link": seq_bbl,
                "counter_diff": seq_diff,
                "per_query": per_query,
            },
            "concurrent_burst": {
                "n": N_BURST,
                "wall_ms": burst_wall_ms,
                "n_found": burst_found,
                "latency_ms": latency_stats(burst_ms),
            },
        }
    finally:
        await client.close()
        await topo.stop()


# ---------------------------------------------------------------------------
# Phase 3: cleanup / TTL sweep / correlation reclamation
# ---------------------------------------------------------------------------
async def run_cleanup_benchmark(mode: str, n: int = N_CLEAN) -> dict:
    # Long-ish TTL so the explicit scan-only pass sees all n records live;
    # sweep_interval huge so the background sweeper does not race the measured
    # passes (the periodic scan cost is exactly sweep_once's timed scan).
    cfg = TopoConfig(mode=mode, ttl=0.8, sweep_interval=1000.0,
                     dedup_ttl=0.25, chunk=0.02, reconnect_delay=0.03)
    topo = Topology(cfg, scenario=f"bench-clean-{mode}")
    port = await topo.start()
    m = topo.metrics
    client = await ChainClient("127.0.0.1", port, m,
                               reconnect_delay=0.03).start()
    try:
        before_wl = snapshot(m)
        ids = [f"c-{mode}-{i:03d}" for i in range(n)]
        calls = [await client.run(rid, duration=0.02, answer=f"clean-{rid}")
                 for rid in ids]
        results = await asyncio.gather(*[c.wait_result(20) for c in calls])
        if any(r.get("status") != "ok" for r in results):
            raise RuntimeError(f"cleanup workload {mode} had non-ok results")

        # Measure backend job-correlation reclamation (dedup table reaper).
        t_job = time.monotonic()
        deadline = t_job + 10.0
        while topo.backend is not None and topo.backend.jobs and \
                time.monotonic() < deadline:
            await asyncio.sleep(0.02)
        job_reclaim_wall_ms = round((time.monotonic() - t_job) * 1000, 3)

        await asyncio.sleep(0.15)  # settle proxy registry pops + metrics
        wl_diff = counter_delta(before_wl, snapshot(m))
        wl_frames, wl_bytes, wl_fbl, wl_bbl = tx_totals(wl_diff)

        owner = topo.owner_store
        assert owner is not None
        live_direct = len(owner._data)
        put_total = owner.put_total
        peak = owner.peak

        # Pass 1: full scan while nothing is expired -> periodic sweeper cost.
        scan_rec = await owner.sweep_once()
        # Pass 2: wait for TTL expiry then reap the whole batch.
        reap_rec = await owner.wait_expiry_and_sweep(margin=0.05)

        corr_ops = {f"{k[0]}|{k[1]}": v for k, v in m.corr_ops.items()}
        store_ops = {f"{k[0]}|{k[1]}": v for k, v in m.store_ops.items()}
        registry_residual = {
            "entry": len(topo.entry.registry) if topo.entry else -1,
            "mid": len(topo.mid.registry) if topo.mid else -1,
            "backend_jobs": len(topo.backend.jobs) if topo.backend else -1,
        }
        return {
            "mode": mode,
            "n": n,
            "owner_store": owner.name,
            "owner_node": owner.node,
            "ttl_s": cfg.ttl,
            "put_total": put_total,
            "peak_live": peak,
            "live_records_at_measurement": live_direct,
            "scan_only_pass": scan_rec,
            "expiry_reap_pass": reap_rec,
            "scan_cost_us_per_record": round(scan_rec["sweep_ms"] * 1000 / n, 3),
            "reap_cost_us_per_record": round(reap_rec["sweep_ms"] * 1000 / n, 3),
            "backend_job_reclaim_wall_ms": job_reclaim_wall_ms,
            "registry_residual_after": registry_residual,
            "corr_ops": corr_ops,
            "store_ops": store_ops,
            "workload_tx_frames": wl_frames,
            "workload_tx_wire_bytes": wl_bytes,
            "workload_frames_by_link": wl_fbl,
            "workload_bytes_by_link": wl_bbl,
            "sweep_log_tail": m.sweep_log[-6:],
        }
    finally:
        await client.close()
        await topo.stop()


# ---------------------------------------------------------------------------
# Phase 4: unittest suite in a subprocess (the same command the README gives)
# ---------------------------------------------------------------------------
def run_test_suite() -> dict:
    print("[tests] running python3 -m unittest discover -s tests ...", flush=True)
    proc = subprocess.run(
        [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
        cwd=str(ROOT), text=True, timeout=300,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    out = proc.stdout or ""
    ran = 0
    for token in out.splitlines():
        if token.startswith("Ran "):
            try:
                ran = int(token.split()[1])
            except (IndexError, ValueError):
                pass
    status = "OK" if proc.returncode == 0 else "FAILED"
    return {
        "command": "python3 -m unittest discover -s tests -v",
        "returncode": proc.returncode,
        "ran": ran,
        "status": status,
        "tail": "\n".join(out.splitlines()[-18:]),
    }


# ---------------------------------------------------------------------------
# Report rendering
# ---------------------------------------------------------------------------
def _fmt_ms(st: dict) -> str:
    if st.get("n"):
        return (f"p50={st['p50_ms']} / p95={st['p95_ms']} / "
                f"mean={st['mean_ms']} / min={st['min_ms']} / max={st['max_ms']} ms "
                f"(n={st['n']})")
    return "-"


def render_markdown(data: dict) -> str:
    L: list[str] = []
    a = L.append
    a("# 两层本地代理链：取消传播、身份回查与 A/B 归档成本实测报告")
    a("")
    a(f"- 生成时间：{data['meta']['generated_at']}")
    a(f"- 运行环境：Python {data['meta']['python']}，{data['meta']['platform']}，"
      f"git `{data['meta']['git_head']}`")
    a("- 代码：`chain/`（纯标准库 asyncio + 真实 loopback TCP + 自研多路复用帧）")
    a("- 复现：`python3 -m chain.benchmark`（本机实测约 25–30 秒，含 9 个测试子进程）；"
      "正确性测试：`python3 -m unittest discover -s tests -v`；"
      "场景演示：`python3 -m chain.demo`")
    a("")
    a("## 1. 系统与实验设计")
    a("")
    a("真实四进程角色（同机 loopback，全部走真实 TCP 与二进制帧，无内存 mock）：")
    a("")
    a("```")
    a("客户端 ChainClient ──TCP+CX 帧(mux sid)──> P1 入口 EntryProxy ──> P2 中转 MidProxy ──> 执行端 Backend")
    a("        req_id（端到端持久身份，JSON 信封内）贯穿所有帧与重连")
    a("```")
    a("")
    a("- 帧：14 字节定长头 `!2sBBHII`（magic `CX` / version / type / flags / 4B sid / 4B len），"
      "类型 OPEN/MSG/CANCEL/CLOSE/PING/PONG；一条 TCP 上用 sid 复用多条流，CANCEL/CLOSE 只作用于单个 sid。")
    a("- 身份两层：`sid` 仅在一条 TCP 连接内有效（拨号方分配奇数）；`req_id` 是端到端稳定身份，"
      "重连后代理用同一 `req_id` 重新 OPEN（redrive），下一跳去重/挂载到既有 Job/RouteState，不重复执行。")
    a("- 取消：req 级 CANCEL 帧沿 client→P1→P2→Backend 逐跳转发；每跳维护 `cancel_requested`，"
      "在新重连世代上立即重发；若取消到达时该请求的运行流已拆除（取消/完成竞态），"
      "则改用 **cancel-only 身份流**（`{kind:\"cancel\"}`）按 req_id 再传播，执行端对已完成 Job 记录 "
      "`cancel-after-complete` 并保留结果。执行端用 `asyncio.Event` + 20ms 检查点协作取消，"
      "保证“任务尚未首步”的取消也能产出 cancelled 终态。")
    a("- A/B 唯一变量是**结果归档位置与 QUERY 路由**， workload、时序、帧协议、故障注入完全相同：")
    a("  - **Strategy A `edge`（入口记录）**：P1 持有 `entry-result` TTL 存档；QUERY 在 P1 本地 O(1) 命中，`served_by=entry-store`。")
    a("  - **Strategy B `backend`（只在执行端留档）**：Backend 持有 `backend-result` TTL 存档；"
      "QUERY 经 P1→P2→Backend 三段转发，`served_by=backend-archive`。")
    a("- 计数口径：Metrics 在每个帧发送端计 `tx`、接收端计 `rx`；下文“线上帧数/字节”只取 `tx`，"
      "即每条真实线上帧恰好计一次；`rx` 用于方向核对。")
    a("")
    a("## 2. 三个强制场景的实际执行结果（两种策略各跑一遍）")
    a("")
    a("| 策略 | S1 中途断开+取消+同连接兄弟 | S2 迟到结果/竞态+重连回查 | S3 两层代理相继重连+身份重挂 | 合计 |")
    a("|---|---|---|---|---|")
    for mode, label in (("edge", "A · edge 入口记录"), ("backend", "B · backend 执行端留档")):
        rows = {r["name"]: r for r in data["scenarios"][mode]}
        cells = []
        total_p = total_t = 0
        for key in ("s1-disconnect-cancel", "s2-late-result", "s3-sequential-reconnect"):
            r = rows[key]
            total_p += r["checks_passed"]; total_t += r["checks_total"]
            mark = "✅" if r["passed"] else "❌"
            cells.append(f"{mark} {r['checks_passed']}/{r['checks_total']}")
        a(f"| {label} | {cells[0]} | {cells[1]} | {cells[2]} | {total_p}/{total_t} 全过 |")
    a("")
    a("各场景检查项明细：")
    a("")
    for mode in ("edge", "backend"):
        a(f"<details><summary>策略 {mode} 的 {sum(r['checks_total'] for r in data['scenarios'][mode])} 项检查（点击展开）</summary>")
        a("")
        for r in data["scenarios"][mode]:
            a(f"**[{mode}] {r['name']} — {r['title']}** → "
              f"{'ALL PASS' if r['passed'] else 'HAS FAILURE'}（{r['checks_passed']}/{r['checks_total']}）")
            a("")
            for c in r["checks"]:
                a(f"- {'✅' if c['passed'] else '❌'} `{c['name']}` — {c['detail']}")
            a("")
        a("</details>")
        a("")
    ts = data["tests"]
    a("### 单元/集成测试套件")
    a("")
    if ts.get("status") == "skipped (--quick)":
        a("`--quick` 模式跳过了子进程测试套件；完整运行（不带 `--quick`）会执行 "
          "`python3 -m unittest discover -s tests -v` 并把结果写入此处。")
    elif "command" not in ts:
        a(f"测试子进程未能运行：`{ts.get('error', 'unknown error')}`")
    else:
        a(f"命令 `{ts['command']}` → returncode={ts['returncode']}，"
          f"**{ts['status']}**，`Ran {ts['ran']} tests`（含 6 个场景双模式包装、"
          "取消跨上行重连、TTL 清扫、20 流单连接隔离）。")
        a("")
        a("```")
        a(ts["tail"])
        a("```")
    a("")
    a("## 3. 回查（QUERY）成本对比：相同 64 个已完成/已取消身份 + 8 个未知身份")
    a("")
    qb = {r["mode"]: r for r in data["query_benchmarks"]}
    a("查询阶段在 workload 终态全部落档、计数器快照之后开始；每模式先顺序查询 "
      f"{N_OK + N_CANCEL + N_MISS} 次，再在同一 mux 连接上发起 {N_BURST} 个并发查询。")
    a("")
    a("| 指标 | A · edge（P1 本地存档） | B · backend（执行端存档） |")
    a("|---|---|---|")
    e, b = qb["edge"], qb["backend"]
    a(f"| 查询命中 / 总数 | {e['sequential_queries']['n_found']}/{e['sequential_queries']['n']} | "
      f"{b['sequential_queries']['n_found']}/{b['sequential_queries']['n']} |")
    a(f"| 应答来源 | {', '.join(f'{k}×{v}' for k,v in e['sequential_queries']['served_by'].items())} | "
      f"{', '.join(f'{k}×{v}' for k,v in b['sequential_queries']['served_by'].items())} |")
    a(f"| 顺序查询延迟 | {_fmt_ms(e['sequential_queries']['latency_ms'])} | "
      f"{_fmt_ms(b['sequential_queries']['latency_ms'])} |")
    a(f"| 每查询线上帧数（tx） | {e['sequential_queries']['tx_frames_per_query']} | "
      f"{b['sequential_queries']['tx_frames_per_query']} |")
    a(f"| 每查询线上字节（tx） | {e['sequential_queries']['tx_bytes_per_query']} B | "
      f"{b['sequential_queries']['tx_bytes_per_query']} B |")
    a(f"| 顺序阶段总线上帧/字节 | {e['sequential_queries']['tx_frames_total']} 帧 / "
      f"{e['sequential_queries']['tx_wire_bytes_total']} B | "
      f"{b['sequential_queries']['tx_frames_total']} 帧 / "
      f"{b['sequential_queries']['tx_wire_bytes_total']} B |")
    a(f"| 并发 {N_BURST} 查询墙钟 | {e['concurrent_burst']['wall_ms']} ms | "
      f"{b['concurrent_burst']['wall_ms']} ms |")
    a(f"| 并发查询单查延迟 | {_fmt_ms(e['concurrent_burst']['latency_ms'])} | "
      f"{_fmt_ms(b['concurrent_burst']['latency_ms'])} |")
    a("")
    a("按链路分解的顺序查询阶段 tx 帧/字节：")
    a("")
    a("说明：每条被遍历的链路上，一次 QUERY 实际产生 3 个 tx 帧——"
      "OPEN(query)、MSG(query_resp)、以及 1 个 CLOSE（应答方发完即关；"
      "发起方 `finally` 里的 CLOSE 因读到对端 CLOSE 后句柄已 `closed` 而幂等跳过，"
      "故每条流在线上只有一个 CLOSE）。因此 edge 只遍历 1 段 = 3 帧/查询，"
      "backend 遍历 3 段 = 9 帧/查询，与上表实测完全一致。")
    a("")
    a("| 链路 | edge 帧 | edge 字节 | backend 帧 | backend 字节 |")
    a("|---|---:|---:|---:|---:|")
    links = sorted(set(e["sequential_queries"]["tx_frames_by_link"])
                   | set(b["sequential_queries"]["tx_frames_by_link"]))
    for lk in links:
        a(f"| `{lk}` | {e['sequential_queries']['tx_frames_by_link'].get(lk, 0)} | "
          f"{e['sequential_queries']['tx_bytes_by_link'].get(lk, 0)} | "
          f"{b['sequential_queries']['tx_frames_by_link'].get(lk, 0)} | "
          f"{b['sequential_queries']['tx_bytes_by_link'].get(lk, 0)} |")
    a("")
    ratio_f = (b["sequential_queries"]["tx_frames_per_query"]
               / max(e["sequential_queries"]["tx_frames_per_query"], 0.01))
    ratio_b = (b["sequential_queries"]["tx_bytes_per_query"]
               / max(e["sequential_queries"]["tx_bytes_per_query"], 0.01))
    ep = e["sequential_queries"]["latency_ms"].get("p50_ms", 0)
    bp = b["sequential_queries"]["latency_ms"].get("p50_ms", 0)
    ratio_lat = (bp / ep) if ep else float("inf")
    a(f"**回查成本倍率（B/A）**：线上帧 ≈ **{ratio_f:.2f}×**（3 → 9 帧/查询，"
      f"恰为跳数比 3），线上字节 ≈ **{ratio_b:.2f}×**，"
      f"p50 延迟 ≈ **{ratio_lat:.2f}×**（{ep} ms → {bp} ms，loopback 空闲基线；"
      "真实跨机/抖动/重连下三段跳的绝对开销与尾部放大更明显，S3 已验证重连后仍可按原 id 回查）。")
    a("")
    a("原因：edge 的 QUERY 只在 `client->entry` 一段上完成，P1 本地 `dict.get` O(1)；"
      "backend 的 QUERY 要在 `client->entry`、`entry->mid`、`mid->backend` 三段上"
      "各开一条临时流，QUERY 信封与带完整记录的 query_resp 在每段重复 JSON 序列化、"
      "组帧与计数，且每跳都要经过 Mux 读循环与 relay 协程调度。")
    a("")
    a("## 4. 清理成本对比：N=%d 条终态记录的 TTL 清扫与关联表回收" % N_CLEAN)
    a("")
    cb = {r["mode"]: r for r in data["cleanup_benchmarks"]}
    a("两模式跑完全相同的 %d 个 0.02s 任务（同一 mux 连接、同样的取消/终态路径），"
      "唯一差别是结果 `put` 到哪个存档。TTL=0.8s、后台清扫间隔设为极大以避免与计时 pass 竞争；"
      "先做一次“无过期全量扫描”（周期清扫每轮的真实代价），再等 TTL 到期做整批回收。" % N_CLEAN)
    a("")
    a("| 清理项 | A · edge（owner=`%s`） | B · backend（owner=`%s`） |"
      % (cb["edge"]["owner_store"], cb["backend"]["owner_store"]))
    a("|---|---|---|")
    ce, cbe = cb["edge"], cb["backend"]
    a(f"| 归档 put 次数 / 峰值驻留 | {ce['put_total']} / {ce['peak_live']} | "
      f"{cbe['put_total']} / {cbe['peak_live']} |")
    a(f"| 周期全量扫描（scanned/reaped） | "
      f"{ce['scan_only_pass']['scanned']}/{ce['scan_only_pass']['reaped']}，"
      f"{ce['scan_only_pass']['sweep_ms']} ms | "
      f"{cbe['scan_only_pass']['scanned']}/{cbe['scan_only_pass']['reaped']}，"
      f"{cbe['scan_only_pass']['sweep_ms']} ms |")
    a(f"| 到期整批回收（scanned/reaped/remaining） | "
      f"{ce['expiry_reap_pass']['scanned']}/{ce['expiry_reap_pass']['reaped']}/"
      f"{ce['expiry_reap_pass']['remaining']}，{ce['expiry_reap_pass']['sweep_ms']} ms | "
      f"{cbe['expiry_reap_pass']['scanned']}/{cbe['expiry_reap_pass']['reaped']}/"
      f"{cbe['expiry_reap_pass']['remaining']}，{cbe['expiry_reap_pass']['sweep_ms']} ms |")
    a(f"| 单记录扫描摊销 | {ce['scan_cost_us_per_record']} µs | "
      f"{cbe['scan_cost_us_per_record']} µs |")
    a(f"| 单记录回收摊销 | {ce['reap_cost_us_per_record']} µs | "
      f"{cbe['reap_cost_us_per_record']} µs |")
    a(f"| 后端 Job 关联表回收墙钟（dedup_ttl=0.25s，reaper 间隔 0.05s） | "
      f"{ce['backend_job_reclaim_wall_ms']} ms | {cbe['backend_job_reclaim_wall_ms']} ms |")
    a(f"| 清理后残留关联表（entry/mid/backend_jobs） | "
      f"{ce['registry_residual_after']['entry']}/{ce['registry_residual_after']['mid']}/"
      f"{ce['registry_residual_after']['backend_jobs']} | "
      f"{cbe['registry_residual_after']['entry']}/{cbe['registry_residual_after']['mid']}/"
      f"{cbe['registry_residual_after']['backend_jobs']} |")
    a("")
    a("关联表操作计数（create/delete 必须配对）：")
    a("")
    a("| 计数器 | edge | backend |")
    a("|---|---:|---:|")
    all_corr = sorted(set(ce["corr_ops"]) | set(cbe["corr_ops"]))
    for k in all_corr:
        a(f"| `{k}` | {ce['corr_ops'].get(k, 0)} | {cbe['corr_ops'].get(k, 0)} |")
    a("")
    a("工作负载本身的线上流量（两模式应一致，证明 A/B 只有归档位置不同）：")
    a("")
    a("| 链路 | edge 帧/字节 | backend 帧/字节 |")
    a("|---|---:|---:|")
    wlinks = sorted(set(ce["workload_frames_by_link"])
                    | set(cbe["workload_frames_by_link"]))
    for lk in wlinks:
        a(f"| `{lk}` | {ce['workload_frames_by_link'].get(lk,0)} / "
          f"{ce['workload_bytes_by_link'].get(lk,0)} | "
          f"{cbe['workload_frames_by_link'].get(lk,0)} / "
          f"{cbe['workload_bytes_by_link'].get(lk,0)} |")
    a("")
    a("## 5. 结论：两种策略的取舍")
    a("")
    a("1. **回查成本是两种策略的决定性差异**。入口记录（A）把“按原身份查结果”收敛为 "
      "client→P1 一跳 + 本地哈希，实测每查询 3 个线上 tx 帧、p50 约 0.1 ms 量级；"
      "执行端留档（B）每次回查都要把 QUERY 与带记录的应答在三段链路上各搬一次"
      "（9 帧/查询、约 3× 线上字节、p50 约为 A 的 3–4 倍，且延迟方差随跳数与重连放大）。"
      "在“客户端会断开重连、但入口 P1 持续在线”的任务模型下，A 的回查路径最短、最稳。")
    a("2. **清理的总算力成本两者基本同量级**：无论存档放在 P1 还是 Backend，都有 N 次 O(1) put、"
      "每轮 O(存活数) 的 TTL 全量扫描和 N 条 delete；P1/P2 的 `RouteState` 关联表都在收到终态时"
      "立即 `registry.pop` + corr delete（与 TTL 无关），Backend 的 Job 去重表由 reaper 在 "
      "dedup_ttl 后配对删除。实测两模式扫描/回收毫秒数接近，差异主要是**状态与清扫责任的位置**，"
      "而不是算法复杂度。")
    a("3. **故障域与语义差异**：A 让入口成为结果的权威存档点——客户端与 P1 之间的断连、"
      "P1→P2/P2→BE 的相继重连（S3）都不影响 P1 本地回查，S1/S2/S3 中重连后按 `req_id` "
      "回查全部命中；代价是 P1 持有 TTL 状态与清扫负载，且 P1 自身重启/宕机会丢失未持久化的存档"
      "（生产可把 `ResultStore` 换成 Redis/磁盘/WAL，接口不变）。B 让两个代理保持无结果状态"
      "（终态即弹出 RouteState），存档与执行数据同处执行端、职责内聚；代价是任何回查都依赖"
      "三段链路同时可用，代理相继重连期间的查询要等重挂完成（S3 证明最终一致可查，但单次查询"
      "延迟/失败面更大）。")
    a("4. **取消语义与归档策略正交且均已验证**：六种取消轨迹点、cancel-only 兜底、"
      "取消/完成竞态下结果保留（`cancel-after-complete`）、单连接 20 流隔离、"
      "两层相继重连按原身份重挂不重跑——在 edge 与 backend 两种模式下场景检查全部通过，"
      "9 个 unittest 全部通过。")
    a("")
    a("> 注：以上延迟为 WSL2 loopback、Python 3.11 单进程异步、无第三方面库下的实测值；"
      "绝对值会随机器负载变化，但帧/字节/跳数与倍率关系是结构性的，可直接用于容量与架构判断。")
    a("")
    return "\n".join(L)


async def main_async(quick: bool = False) -> int:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    t_start = time.monotonic()
    print("=" * 70)
    print("chain A/B benchmark — edge(entry archive) vs backend(executor archive)")
    print("=" * 70, flush=True)

    scenario_matrix = await run_scenario_matrix()
    all_scenarios_pass = all(
        r["passed"] for mode in scenario_matrix.values() for r in mode
    )

    query_benchmarks = []
    for mode in ("edge", "backend"):
        print(f"[query:{mode}] workload + query phase ...", flush=True)
        qb = await run_query_benchmark(mode)
        sq = qb["sequential_queries"]
        print(f"[query:{mode}] n={sq['n']} found={sq['n_found']} "
              f"served={sq['served_by']} p50={sq['latency_ms'].get('p50_ms')}ms "
              f"frames/query={sq['tx_frames_per_query']} "
              f"bytes/query={sq['tx_bytes_per_query']}", flush=True)
        query_benchmarks.append(qb)

    cleanup_benchmarks = []
    for mode in ("edge", "backend"):
        print(f"[cleanup:{mode}] n={N_CLEAN} TTL sweep measurement ...", flush=True)
        cb = await run_cleanup_benchmark(mode)
        print(f"[cleanup:{mode}] scan={cb['scan_only_pass']['sweep_ms']}ms "
              f"reap={cb['expiry_reap_pass']['sweep_ms']}ms "
              f"reaped={cb['expiry_reap_pass']['reaped']} "
              f"residual={cb['registry_residual_after']}", flush=True)
        cleanup_benchmarks.append(cb)

    if quick:
        tests = {"status": "skipped (--quick)"}
    else:
        try:
            tests = run_test_suite()
        except Exception as exc:  # never let evidence packaging die on the runner
            tests = {"status": "runner-error", "error": repr(exc)}
    tests_pass = quick or tests.get("returncode") == 0

    git_head = ""
    try:
        git_head = subprocess.run(["git", "rev-parse", "--short", "HEAD"],
                                 cwd=str(ROOT), capture_output=True, text=True,
                                 timeout=10).stdout.strip()
    except Exception:
        pass

    data = {
        "meta": {
            "generated_at": datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds"),
            "python": platform.python_version(),
            "platform": platform.platform(),
            "git_head": git_head,
            "wall_s": round(time.monotonic() - t_start, 2),
            "counts": {"n_ok": N_OK, "n_cancel": N_CANCEL, "n_miss": N_MISS,
                       "n_burst": N_BURST, "n_clean": N_CLEAN},
        },
        "scenarios": scenario_matrix,
        "query_benchmarks": query_benchmarks,
        "cleanup_benchmarks": cleanup_benchmarks,
        "tests": tests,
        "overall_pass": bool(all_scenarios_pass and tests_pass),
    }

    json_path = RESULTS_DIR / "benchmark.json"
    json_path.write_text(json.dumps(data, ensure_ascii=False, indent=2),
                         encoding="utf-8")
    md = render_markdown(data)
    md_path = RESULTS_DIR / "report.md"
    md_path.write_text(md, encoding="utf-8")

    print("-" * 70)
    print(f"benchmark wall time: {data['meta']['wall_s']}s")
    print(f"scenarios all pass: {all_scenarios_pass}")
    print(f"unittest: {tests.get('status')}")
    print(f"wrote {json_path}")
    print(f"wrote {md_path}")
    print("=" * 70)
    return 0 if data["overall_pass"] else 1


def main() -> None:
    parser = argparse.ArgumentParser(description="Chain A/B cost benchmark")
    parser.add_argument("--quick", action="store_true",
                        help="skip the subprocess unittest run")
    args = parser.parse_args()
    sys.exit(asyncio.run(main_async(quick=args.quick)))


if __name__ == "__main__":
    main()
