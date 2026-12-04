"""Instrumentation and TTL result archives.

Everything is asyncio single-threaded, so plain counter increments between
``await`` points are safe. ``Metrics`` is the single evidence surface for the
A/B cost comparison; ``ResultStore`` is the archive used by the entry proxy
(edge mode) or the backend (backend mode).
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Any


class Metrics:
    def __init__(self, scenario: str = ""):
        self.scenario = scenario
        # frames[(direction, link, type_name)] = count
        self.frames: dict[tuple[str, str, str], int] = {}
        self.wire_bytes: dict[tuple[str, str], int] = {}
        # store_ops[(node, op)] = count  (put / get-hit / get-miss / delete / sweep-scan)
        self.store_ops: dict[tuple[str, str], int] = {}
        # corr_ops[(node, op)] = count  (route-table create / delete)
        self.corr_ops: dict[tuple[str, str], int] = {}
        self.unknown_frames = 0
        self.connection_events: list[dict[str, Any]] = []
        self.cancel_events: list[dict[str, Any]] = []
        self.query_log: list[dict[str, Any]] = []
        self.sweep_log: list[dict[str, Any]] = []
        self.scenario_events: list[dict[str, Any]] = []
        self.started_at = time.monotonic()

    # ---- counters -------------------------------------------------------
    def frame(self, direction: str, link: str, ftype: int, wire_len: int):
        from .protocol import TYPE_NAMES
        key = (direction, link, TYPE_NAMES.get(ftype, str(ftype)))
        self.frames[key] = self.frames.get(key, 0) + 1
        bk = (direction, link)
        self.wire_bytes[bk] = self.wire_bytes.get(bk, 0) + wire_len

    def store_op(self, node: str, op: str, n: int = 1):
        key = (node, op)
        self.store_ops[key] = self.store_ops.get(key, 0) + n

    def corr_op(self, node: str, op: str, n: int = 1):
        key = (node, op)
        self.corr_ops[key] = self.corr_ops.get(key, 0) + n

    def conn_event(self, link: str, event: str, conn_count: int, detail: str = ""):
        self.connection_events.append({
            "t": round(time.monotonic() - self.started_at, 4),
            "link": link, "event": event, "conn": conn_count, "detail": detail,
        })

    def event(self, name: str, **kw):
        rec = {"t": round(time.monotonic() - self.started_at, 4), "event": name}
        rec.update(kw)
        self.scenario_events.append(rec)

    def cancel_trace(self, req_id: str, hop: str, at: float, **kw):
        rec = {"req_id": req_id, "hop": hop, "t": round(at - self.started_at, 4)}
        rec.update(kw)
        self.cancel_events.append(rec)

    def query(self, rec: dict):
        self.query_log.append(rec)

    def sweep(self, rec: dict):
        self.sweep_log.append(rec)

    # ---- aggregation -----------------------------------------------------
    def frame_total(self, direction: str | None = None, link: str | None = None) -> int:
        total = 0
        for (d, l, _t), n in self.frames.items():
            if direction and d != direction:
                continue
            if link and l != link:
                continue
            total += n
        return total

    def to_dict(self) -> dict[str, Any]:
        return {
            "scenario": self.scenario,
            "elapsed_s": round(time.monotonic() - self.started_at, 4),
            "frames": {f"{d}|{l}|{t}": n for (d, l, t), n in sorted(self.frames.items())},
            "wire_bytes": {f"{d}|{l}": n for (d, l), n in sorted(self.wire_bytes.items())},
            "store_ops": {f"{n}|{op}": c for (n, op), c in sorted(self.store_ops.items())},
            "corr_ops": {f"{n}|{op}": c for (n, op), c in sorted(self.corr_ops.items())},
            "unknown_frames": self.unknown_frames,
            "connection_events": self.connection_events,
            "cancel_events": self.cancel_events,
            "query_log": self.query_log,
            "sweep_log": self.sweep_log,
            "scenario_events": self.scenario_events,
        }


@dataclass
class _Entry:
    record: dict
    expires_at: float


class ResultStore:
    """In-memory TTL archive keyed by the stable ``req_id``.

    ``put``/``get`` are O(1); the periodic sweeper scans all live entries,
    which is the cleanup cost being compared (edge vs backend owner).
    """

    def __init__(self, name: str, node: str, ttl: float = 2.0,
                 sweep_interval: float = 0.1, metrics: Metrics | None = None):
        self.name = name
        self.node = node
        self.ttl = ttl
        self.sweep_interval = sweep_interval
        self.metrics = metrics
        self._data: dict[str, _Entry] = {}
        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None
        self.reaped_total = 0
        self.sweep_rounds = 0
        self.peak = 0
        self.put_total = 0

    async def start(self):
        self._task = asyncio.create_task(self._sweeper(), name=f"sweep-{self.name}")

    async def stop(self):
        self._stop.set()
        if self._task:
            try:
                await asyncio.wait_for(self._task, timeout=1.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._task.cancel()

    def put(self, req_id: str, record: dict) -> None:
        now = time.monotonic()
        self._data[req_id] = _Entry(record=record, expires_at=now + self.ttl)
        self.put_total += 1
        self.peak = max(self.peak, len(self._data))
        if self.metrics:
            self.metrics.store_op(self.node, "put")

    def get(self, req_id: str) -> dict | None:
        entry = self._data.get(req_id)
        if entry is None:
            if self.metrics:
                self.metrics.store_op(self.node, "get-miss")
            return None
        if entry.expires_at <= time.monotonic():
            del self._data[req_id]
            if self.metrics:
                self.metrics.store_op(self.node, "delete-expired")
            return None
        if self.metrics:
            self.metrics.store_op(self.node, "get-hit")
        return entry.record

    def __len__(self) -> int:
        self._expire_lazy()
        return len(self._data)

    def _expire_lazy(self) -> None:
        now = time.monotonic()
        dead = [k for k, e in self._data.items() if e.expires_at <= now]
        for k in dead:
            del self._data[k]
            if self.metrics:
                self.metrics.store_op(self.node, "delete-expired")
        if dead:
            self.reaped_total += len(dead)

    async def sweep_once(self) -> dict:
        """One full scan-and-reap pass; returns timing + counts."""
        t0 = time.perf_counter()
        now = time.monotonic()
        scanned = len(self._data)
        dead = [k for k, e in self._data.items() if e.expires_at <= now]
        for k in dead:
            del self._data[k]
            if self.metrics:
                self.metrics.store_op(self.node, "delete-sweep")
        dt = (time.perf_counter() - t0) * 1000
        self.reaped_total += len(dead)
        self.sweep_rounds += 1
        rec = {
            "store": self.name, "node": self.node, "round": self.sweep_rounds,
            "scanned": scanned, "reaped": len(dead), "remaining": len(self._data),
            "sweep_ms": round(dt, 4),
        }
        if self.metrics:
            self.metrics.sweep(rec)
        return rec

    async def wait_expiry_and_sweep(self, margin: float = 0.05) -> dict:
        """Wait until every current entry has expired, then run one sweep."""
        if self._data:
            latest = max(e.expires_at for e in self._data.values())
            wait = max(0.0, latest - time.monotonic() + margin)
            await asyncio.sleep(wait)
        return await self.sweep_once()

    async def _sweeper(self):
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.sweep_interval)
            except asyncio.TimeoutError:
                pass
            if self._stop.is_set():
                break
            try:
                await self.sweep_once()
            except Exception:  # pragma: no cover - sweeper must never die
                pass
