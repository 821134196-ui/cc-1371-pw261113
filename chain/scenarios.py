"""The three mandated real-run scenarios, executed for any archival mode.

S1 ``disconnect-cancel``  : mid-flight explicit cancel + hard client disconnect;
                             a sibling stream on the SAME connection finishes.
S2 ``late-result``         : cancel and completion cross (cancel path impaired
                             by an injected per-hop delay); the backend has
                             already produced the result when cancel arrives;
                             client reconnects and queries by original id.
S3 ``sequential-reconnect``: entry->mid drops and reconnects first, then
                             mid->backend drops and reconnects; in-flight
                             requests are re-attached by req_id and complete;
                             the client connection (and its streams) never dies.

Every scenario drives real TCP sockets, real frames and real reconnects.
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Any

from .client import ChainClient
from .nodes import Topology, TopoConfig


@dataclass
class Check:
    name: str
    passed: bool
    detail: str = ""


@dataclass
class ScenarioReport:
    name: str
    title: str
    mode: str
    passed: bool
    checks: list[Check] = field(default_factory=list)
    timeline: list[str] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)

    def check(self, name: str, passed: bool, detail: str = "") -> bool:
        self.checks.append(Check(name, bool(passed), detail))
        self.timeline.append(f"[{'PASS' if passed else 'FAIL'}] {name} — {detail}")
        return bool(passed)

    def line(self, msg: str) -> None:
        self.timeline.append(f"  t={time.monotonic() - self._t0:6.3f}s {msg}")

    _t0: float = 0.0


async def _wait_event(metrics, event_name: str, req_id: str | None = None,
                       timeout: float = 6.0, **match) -> dict:
    """Poll metrics.scenario_events until a matching event appears."""
    deadline = time.monotonic() + timeout
    seen = 0
    while time.monotonic() < deadline:
        events = metrics.scenario_events
        while seen < len(events):
            ev = events[seen]
            seen += 1
            if ev.get("event") != event_name:
                continue
            if req_id and ev.get("req_id") != req_id:
                continue
            if all(ev.get(k) == v for k, v in match.items()):
                return ev
        await asyncio.sleep(0.01)
    raise TimeoutError(f"event {event_name} req={req_id} match={match} not seen")


def _cancel_hops(metrics, req_id: str) -> list[str]:
    return [e["hop"] for e in metrics.cancel_events if e["req_id"] == req_id]


# ---------------------------------------------------------------------------
# S1: mid-run disconnect + cancel propagation + mux sibling isolation
# ---------------------------------------------------------------------------
async def scenario_s1_disconnect(mode: str, verbose: bool = False) -> ScenarioReport:
    rep = ScenarioReport(
        name="s1-disconnect-cancel",
        title="中途断开 + 取消沿链传递 + 同连接兄弟请求不受影响",
        mode=mode, passed=False,
    )
    rep._t0 = time.monotonic()
    cfg = TopoConfig(mode=mode, ttl=3.0, reconnect_delay=0.03, chunk=0.02)
    topo = Topology(cfg, scenario=f"s1-{mode}")
    port = await topo.start()
    client = await ChainClient("127.0.0.1", port, topo.metrics,
                               reconnect_delay=0.03).start()
    try:
        m = topo.metrics
        rep.line("chain up: client -> entry(P1) -> mid(P2) -> backend")

        # --- Phase A: two streams multiplexed on ONE client connection ------
        iso_cancel = await client.run("s1-iso-cancel", duration=1.0, answer="x")
        iso_ok = await client.run("s1-iso-ok", duration=0.30, answer="sibling-survived")
        rep.line("opened two streams on one TCP connection: "
                 f"{iso_cancel.req_id} (long) and {iso_ok.req_id} (0.3s)")
        await asyncio.sleep(0.08)
        await client.cancel(iso_cancel)
        rep.line(f"sent CANCEL for {iso_cancel.req_id} only (sid={iso_cancel.stream.sid})")

        rc = await iso_cancel.wait_result(5)
        rb = await iso_ok.wait_result(5)
        rep.check("canceled-stream reaches terminal cancelled",
                  rc.get("status") == "cancelled", f"status={rc.get('status')}")
        rep.check("sibling on same connection completes",
                  rb.get("status") == "ok" and rb.get("answer") == "sibling-survived",
                  f"status={rb.get('status')} answer={rb.get('answer')}")
        hops = _cancel_hops(m, iso_cancel.req_id)
        rep.check("cancel propagated through all six trace points",
                  all(h in hops for h in ("client-tx", "entry-rx", "entry-tx",
                                          "mid-rx", "mid-tx", "backend-rx")),
                  f"hops={hops}")
        rep.check("sibling used the same client connection (no client reconnect)",
                  client.link.conn_count == 1 and not iso_ok.transport_closed,
                  f"client conn generations={client.link.conn_count}")

        # --- Phase B: cancel then HARD disconnect mid-flight ---------------
        gone = await client.run("s1-gone", duration=1.0, answer="gone-request-result")
        await asyncio.sleep(0.10)
        await client.cancel(gone)
        rep.line(f"canceled {gone.req_id}, then aborting client TCP at t≈0.12s")
        await asyncio.sleep(0.02)
        await client.drop_connection()
        # wait for backend terminal of the gone request
        term = await _wait_event(m, "backend-terminal", gone.req_id, timeout=5)
        rep.check("backend terminated the disconnected request as cancelled",
                  term.get("status") == "cancelled", f"terminal={term.get('status')}")
        gone_hops = _cancel_hops(m, gone.req_id)
        rep.check("cancel of disconnected request reached backend across the chain",
                  "backend-rx" in gone_hops and "mid-tx" in gone_hops, f"hops={gone_hops}")

        # Client link auto-reconnects; now query by ORIGINAL identity.
        await asyncio.sleep(0.35)
        q = await client.query(gone.req_id)
        rep.line(f"post-reconnect QUERY {gone.req_id} -> found={q.get('found')} "
                 f"served_by={q.get('served_by')} {q.get('_query_ms')}ms")
        rep.check("post-disconnect query returns the request under original id",
                  q.get("found") is True and q.get("req_id") == gone.req_id,
                  f"found={q.get('found')} req_id={q.get('req_id')}")
        rec = q.get("record") or {}
        rep.check("retrieved terminal state is the cancelled outcome",
                  rec.get("status") == "cancelled", f"record.status={rec.get('status')}")
        expected_owner = "entry-store" if mode == "edge" else "backend-archive"
        rep.check(f"query served by {expected_owner}",
                  q.get("served_by") == expected_owner, f"served_by={q.get('served_by')}")

        q_iso = await client.query(iso_ok.req_id)
        rep.check("completed sibling result also retrievable by original id",
                  q_iso.get("found") and (q_iso.get("record") or {}).get("answer") == "sibling-survived",
                  f"served_by={q_iso.get('served_by')}")

        client_drops = [e for e in m.connection_events
                        if e["link"] == "client->entry" and e["event"] == "drop"]
        rep.check("exactly one client->entry drop was injected (the abort)",
                  len(client_drops) == 1, f"drops={len(client_drops)}")
        proxy_drops = [e for e in m.connection_events
                       if e["link"] in ("entry->mid", "mid->backend") and e["event"] == "drop"]
        rep.check("proxy segments stayed up during S1", len(proxy_drops) == 0,
                  f"proxy drops={len(proxy_drops)}")

        rep.passed = all(c.passed for c in rep.checks)
    finally:
        await client.close()
        await topo.stop()
    rep.metrics = topo.metrics.to_dict()
    if verbose:
        _print_report(rep)
    return rep


# ---------------------------------------------------------------------------
# S2: late result -- cancel races completion; result is archived and queried
# ---------------------------------------------------------------------------
async def scenario_s2_late_result(mode: str, verbose: bool = False) -> ScenarioReport:
    rep = ScenarioReport(
        name="s2-late-result",
        title="迟到结果：取消与完成赛跑，结果按原身份回查",
        mode=mode, passed=False,
    )
    rep._t0 = time.monotonic()
    # cancel_delay makes each proxy hold CANCEL forwarding for 0.25s, so the
    # 0.35s job finishes before the cancel reaches the executor. Deterministic
    # reproduction of the real cancel/completion race.
    cfg = TopoConfig(mode=mode, ttl=3.0, reconnect_delay=0.03, chunk=0.02,
                     cancel_delay=0.25)
    topo = Topology(cfg, scenario=f"s2-{mode}")
    port = await topo.start()
    client = await ChainClient("127.0.0.1", port, topo.metrics,
                               reconnect_delay=0.03).start()
    try:
        m = topo.metrics
        rid = "s2-late-" + mode
        call = await client.run(rid, duration=0.35, answer="late-result-payload-42")
        rep.line(f"started {rid} duration=0.35s (cancel path impaired +0.25s/hop)")
        await asyncio.sleep(0.10)
        await client.cancel(call)
        rep.line("CANCEL sent at t≈0.10s")
        await asyncio.sleep(0.06)
        await client.drop_connection()
        rep.line("client connection aborted at t≈0.16s; no live waiter remains")

        term = await _wait_event(m, "backend-terminal", rid, timeout=6)
        # Wait for the delayed cancel to actually land and hit the finished job.
        try:
            after = await _wait_event(m, "cancel-after-complete", rid, timeout=4)
        except TimeoutError:
            after = None
        cb = next((e for e in m.cancel_events if e["req_id"] == rid and e["hop"] == "backend-rx"), None)
        rep.check("backend produced OK result before cancellation was observed",
                  term.get("status") == "ok" and cb is not None and term["t"] < cb["t"],
                  f"terminal_t={term['t']} status={term.get('status')} "
                  f"cancel_backend_rx_t={cb['t'] if cb else None}")
        rep.check("late cancel is rejected at the completed job (result survives)",
                  after is not None, f"event={after}")
        rep.line(f"backend terminal at t={term['t']}s; cancel reached backend at "
                 f"t={cb['t'] if cb else '?'}s -> crossing race reproduced")

        # Give the result time to be archived at the owner after traveling back.
        await asyncio.sleep(0.35)
        owner = topo.owner_store
        owner_has = owner is not None and owner.get(rid) is not None
        owner_size = len(owner) if owner is not None else 0
        rep.check("authoritative archive holds the late record",
                  owner_has,
                  f"owner={owner.name if owner else None} live_records={owner_size}")

        await asyncio.sleep(0.5)  # client has auto-reconnected; settle
        q = await client.query(rid)
        rep.line(f"reconnect QUERY -> found={q.get('found')} by={q.get('served_by')} "
                 f"{q.get('_query_ms')}ms")
        rec = q.get("record") or {}
        rep.check("late result retrieved by original req_id with payload intact",
                  q.get("found") is True and rec.get("status") == "ok"
                  and rec.get("answer") == "late-result-payload-42",
                  f"found={q.get('found')} status={rec.get('status')} answer={rec.get('answer')}")
        expected_owner = "entry-store" if mode == "edge" else "backend-archive"
        rep.check(f"query answered by {expected_owner}",
                  q.get("served_by") == expected_owner, f"served_by={q.get('served_by')}")
        qmiss = await client.query("s2-does-not-exist")
        rep.check("unknown identity returns found=false (no phantom record)",
                  qmiss.get("found") is False, f"found={qmiss.get('found')}")

        rep.passed = all(c.passed for c in rep.checks)
    finally:
        await client.close()
        await topo.stop()
    rep.metrics = topo.metrics.to_dict()
    if verbose:
        _print_report(rep)
    return rep


# ---------------------------------------------------------------------------
# S3: two proxy layers reconnect one after another; re-attach by identity
# ---------------------------------------------------------------------------
async def scenario_s3_reconnect(mode: str, verbose: bool = False) -> ScenarioReport:
    rep = ScenarioReport(
        name="s3-sequential-reconnect",
        title="两层代理相继重连：按原身份重挂，在途请求不重跑、兄弟流不被杀",
        mode=mode, passed=False,
    )
    rep._t0 = time.monotonic()
    cfg = TopoConfig(mode=mode, ttl=3.0, reconnect_delay=0.03, chunk=0.02)
    topo = Topology(cfg, scenario=f"s3-{mode}")
    port = await topo.start()
    client = await ChainClient("127.0.0.1", port, topo.metrics,
                               reconnect_delay=0.03).start()
    try:
        m = topo.metrics
        r_main = "s3-main-" + mode
        r_sib = "s3-sibling-" + mode
        r_cr = "s3-cancel-after-" + mode
        main = await client.run(r_main, duration=1.6, answer="main-across-two-reconnects")
        sib = await client.run(r_sib, duration=1.4, answer="sibling-on-client-conn")
        cr = await client.run(r_cr, duration=2.0, answer="should-be-cancelled")
        rep.line("three streams multiplexed on client->entry; jobs running downstream")
        await asyncio.sleep(0.30)

        # Phase A: break P1<->P2 (entry uplink).
        rep.line("FAULT A: abort entry->mid TCP connection (first proxy layer link)")
        gen_a = await topo.entry.uplink.drop_and_wait_reconnect(timeout=6)
        rep.line(f"entry->mid reconnected (generation {gen_a}) and redrove registry")
        await asyncio.sleep(0.15)
        reatt_mid = [e for e in m.scenario_events
                     if e.get("event") == "downstream-reattach" and e.get("node") == "mid"]
        rep.check("mid re-attached both in-flight requests on the new entry->mid stream",
                  len({e["req_id"] for e in reatt_mid}) >= 2,
                  f"reattach events={len(reatt_mid)}")

        # Phase B: break P2<->Backend (mid uplink) -- second layer, after A settled.
        rep.line("FAULT B: abort mid->backend TCP connection (second proxy layer link)")
        gen_b = await topo.mid.uplink.drop_and_wait_reconnect(timeout=6)
        rep.line(f"mid->backend reconnected (generation {gen_b}) and redrove registry")
        await asyncio.sleep(0.15)
        reatt_be = [e for e in m.scenario_events
                    if e.get("event") == "backend-reattach"]
        rep.check("backend re-attached in-flight jobs on the new mid->backend stream",
                  len({e["req_id"] for e in reatt_be}) >= 2,
                  f"backend reattach reqs={sorted({e['req_id'] for e in reatt_be})}")

        # Cancel the third request AFTER both segments are reconnected: proves
        # cancel works on the new generations end-to-end.
        await client.cancel(cr)
        rep.line(f"sent CANCEL for {r_cr} after both reconnects")

        rmain = await main.wait_result(8)
        rsib = await sib.wait_result(8)
        rcr = await cr.wait_result(8)
        rep.check("main request completed across both reconnects with original identity",
                  rmain.get("status") == "ok" and rmain.get("answer") == "main-across-two-reconnects",
                  f"status={rmain.get('status')} answer={rmain.get('answer')}")
        rep.check("sibling request on the untouched client connection completed",
                  rsib.get("status") == "ok" and rsib.get("answer") == "sibling-on-client-conn",
                  f"status={rsib.get('status')}")
        rep.check("post-reconnect cancel still reaches and stops the backend job",
                  rcr.get("status") == "cancelled", f"status={rcr.get('status')}")

        rep.check("client->entry connection was never torn down",
                  client.link.conn_count == 1 and not main.transport_closed
                  and not sib.transport_closed and not cr.transport_closed,
                  f"client conn gens={client.link.conn_count}")
        e_drops = [e for e in m.connection_events
                   if e["link"] == "entry->mid" and e["event"] == "drop"]
        b_drops = [e for e in m.connection_events
                   if e["link"] == "mid->backend" and e["event"] == "drop"]
        rep.check("each proxy segment suffered exactly one injected drop",
                  len(e_drops) == 1 and len(b_drops) == 1,
                  f"entry->mid drops={len(e_drops)} mid->backend drops={len(b_drops)}")
        redrive_entry = [e for e in m.scenario_events
                         if e.get("event") == "redrive" and e.get("node") == "entry"]
        redrive_mid = [e for e in m.scenario_events
                       if e.get("event") == "redrive" and e.get("node") == "mid"]
        rep.check("both proxies re-drove their active req_id registries after reconnect",
                  len(redrive_entry) >= 2 and len(redrive_mid) >= 2,
                  f"entry redrives={len(redrive_entry)} mid redrives={len(redrive_mid)}")

        # Identity retrieval after the chaos.
        qm = await client.query(r_main)
        qs = await client.query(r_sib)
        qc = await client.query(r_cr)
        rep.check("all three identities queryable after sequential reconnects",
                  qm.get("found") and qs.get("found") and qc.get("found")
                  and (qm["record"] or {}).get("answer") == "main-across-two-reconnects"
                  and (qc["record"] or {}).get("status") == "cancelled",
                  f"main_by={qm.get('served_by')} sib_by={qs.get('served_by')} "
                  f"cr_status={(qc.get('record') or {}).get('status')}")
        rep.passed = all(c.passed for c in rep.checks)
    finally:
        await client.close()
        await topo.stop()
    rep.metrics = topo.metrics.to_dict()
    if verbose:
        _print_report(rep)
    return rep


def _print_report(rep: ScenarioReport) -> None:
    print("=" * 78)
    print(f"[{rep.mode.upper()}] {rep.name} — {rep.title}")
    print("-" * 78)
    for line in rep.timeline:
        print(line)
    print("-" * 78)
    print(f"RESULT: {'ALL CHECKS PASSED' if rep.passed else 'CHECKS FAILED'} "
          f"({sum(c.passed for c in rep.checks)}/{len(rep.checks)})")
    print("=" * 78)


SCENARIOS = [
    ("s1", scenario_s1_disconnect),
    ("s2", scenario_s2_late_result),
    ("s3", scenario_s3_reconnect),
]


async def run_all(mode: str, verbose: bool = False) -> list[ScenarioReport]:
    reports = []
    for _key, fn in SCENARIOS:
        reports.append(await fn(mode, verbose=verbose))
    return reports
