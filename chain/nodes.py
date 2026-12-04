"""Chain nodes: Backend (executor + optional archive), MidProxy (P2),
EntryProxy (P1, optional ingress archive), and the Topology that wires them.

Identity model
--------------
* ``req_id`` is the durable request identity carried in every envelope.
* Each proxy keeps a ``RouteState`` per active ``req_id``: the downstream
  stream(s) (toward the client / previous proxy) and the current upstream
  generation (toward the next hop).
* A broken segment kills only the TCP connection and its sids. The reconnecting
  Link re-drives every active RouteState with the SAME ``req_id`` on a fresh
  stream; the next hop deduplicates/attaches instead of restarting execution.
* Cancellation is a req-level flag + CANCEL frame. It is forwarded on the
  current upstream generation and re-sent immediately on a re-attached stream,
  so a cancel that races a reconnect still reaches the executor.
"""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field

from .links import Link
from .mux import MuxServer, StreamHandle
from .protocol import CANCEL, OPEN, ConnectionClosed, envelope
from .stores import Metrics, ResultStore

log = logging.getLogger("chain.nodes")


@dataclass
class TopoConfig:
    mode: str = "edge"            # "edge" = entry records results; "backend" = executor archive only
    host: str = "127.0.0.1"
    ttl: float = 2.0              # authoritative archive TTL (seconds)
    sweep_interval: float = 0.1
    dedup_ttl: float = 0.8         # backend retention of terminal job state for re-attach replay
    link_delay: float = 0.0        # one-way per-frame delay injected on every segment
    cancel_delay: float = 0.0      # extra delay each proxy adds when forwarding CANCEL (race knob)
    chunk: float = 0.02            # executor checkpoint granularity
    reconnect_delay: float = 0.03


@dataclass
class RouteState:
    req_id: str
    run_env: dict
    down_streams: set[StreamHandle] = field(default_factory=set)
    up_stream: StreamHandle | None = None
    up_gen: int = 0
    up_reader_task: asyncio.Task | None = None
    cancel_requested: bool = False
    terminal: dict | None = None


@dataclass
class Job:
    req_id: str
    env: dict
    status: str = "queued"         # queued | running | cancelling | ok | cancelled
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task | None = None
    waiters: set[StreamHandle] = field(default_factory=set)
    record: dict | None = None
    finished: bool = False
    finished_at: float = 0.0
    cancel_reason: str = "cancel-frame"
    progress: int = 0


async def relay_query(uplink: Link, env: dict, metrics: Metrics | None,
                      hop: str = "") -> dict:
    """Forward a QUERY envelope over a fresh upstream stream and await answer."""
    up = await uplink.open_stream_async()
    await up.send_open(env)
    try:
        while True:
            f = await up.next_frame()
            if f is None:
                return envelope("query_resp", env["req_id"], found=False,
                                error=f"upstream-eof at {hop}", served_by="none")
            if f.type == 2:  # MSG
                msg = f.json()
                if msg.get("kind") in ("query_resp", "result"):
                    return msg
    finally:
        await up.send_close()


async def relay_cancel(uplink: Link, req_id: str, metrics: Metrics | None,
                       hop: str, cancel_delay: float = 0.0) -> dict:
    """Re-propagate a cancellation by stable ``req_id`` on a fresh stream.

    Used when the CANCEL frame reaches a proxy after that request's run stream
    has already been torn down (the cancel/completion race): instead of
    dropping the cancel, the proxy opens a cancel-only identity stream that
    every hop understands and the executor answers with a cancel ack.
    """
    if cancel_delay:
        await asyncio.sleep(cancel_delay)
    up = await uplink.open_stream_async()
    await up.send_open(envelope("cancel", req_id, via=hop))
    if metrics:
        metrics.cancel_trace(req_id, f"{hop}-tx", time.monotonic(), mode="cancel-only")
    ack: dict = {"kind": "cancel_ack", "req_id": req_id, "status": "no-ack"}
    try:
        f = await asyncio.wait_for(up.next_frame(), timeout=3.0)
        if f is not None and f.type == 2:
            ack = f.json()
    except (asyncio.TimeoutError, ConnectionClosed):
        pass
    finally:
        await up.send_close()
    return ack


class Backend:
    """Executor: runs chunked long jobs, honors cancellation, and (in backend
    mode) owns the authoritative result archive."""

    def __init__(self, cfg: TopoConfig, metrics: Metrics, archive: ResultStore | None):
        self.cfg = cfg
        self.metrics = metrics
        self.archive = archive
        self.jobs: dict[str, Job] = {}
        self.server = MuxServer(
            "backend", cfg.host, 0, self.on_open,
            metrics=metrics, link_name="mid->backend", write_delay=cfg.link_delay,
        )
        self._reaper: asyncio.Task | None = None
        self._stop = asyncio.Event()

    @property
    def port(self) -> int:
        return self.server.actual_port

    async def start(self) -> int:
        port = await self.server.start()
        self._reaper = asyncio.create_task(self._job_reaper(), name="backend-job-reaper")
        return port

    async def stop(self) -> None:
        self._stop.set()
        if self._reaper:
            self._reaper.cancel()
        for job in self.jobs.values():
            if job.task:
                job.task.cancel()
        await self.server.close()
        if self.archive:
            await self.archive.stop()

    async def _job_reaper(self) -> None:
        """Drop terminal job execution-state after dedup_ttl (cleanup cost)."""
        while not self._stop.is_set():
            await asyncio.sleep(0.05)
            now = time.monotonic()
            dead = [rid for rid, j in self.jobs.items()
                    if j.finished and now - j.finished_at > self.cfg.dedup_ttl]
            for rid in dead:
                self.jobs.pop(rid, None)
                self.metrics.corr_op("backend", "job-delete")

    def request_cancel(self, job: Job, reason: str = "cancel-frame") -> None:
        if job.finished:
            self.metrics.event("cancel-after-complete", req_id=job.req_id,
                               status=job.status)
            return
        # Cooperative cancellation is the single source of truth: the job
        # checks cancel_event at every checkpoint (including before its first
        # chunk). We deliberately do NOT call job.task.cancel() here -- a
        # task.cancel() delivered before the job task's first step would kill
        # the coroutine body before it can emit a terminal record, hanging
        # every waiter on the stream.
        job.cancel_reason = reason
        job.cancel_event.set()
        job.status = "cancelling"
        self.metrics.event("backend-cancel", req_id=job.req_id)

    async def on_open(self, stream: StreamHandle, frame) -> None:
        env = frame.json()
        req_id = env.get("req_id", "?")
        if env.get("kind") == "cancel":
            # Cancel-only identity stream (late cancel that outlived the run
            # stream at an intermediate proxy).
            self.metrics.cancel_trace(req_id, "backend-rx", time.monotonic(),
                                      mode="cancel-only")
            job = self.jobs.get(req_id)
            if job is not None:
                self.request_cancel(job, reason="cancel-only-propagation")
                status = job.status
            else:
                self.metrics.event("cancel-unknown-job", req_id=req_id)
                status = "unknown-job"
            await stream.send_env(envelope("cancel_ack", req_id, status=status))
            await stream.send_close()
            return
        if env.get("kind") == "query":
            rec = None
            served = "backend-archive"
            if self.archive is not None:
                rec = self.archive.get(req_id)
            else:
                # Edge topology: backend keeps only short-lived job state.
                job = self.jobs.get(req_id)
                rec = job.record if job and job.finished else None
                served = "backend-dedup"
            resp = envelope("query_resp", req_id, found=rec is not None,
                            record=rec, served_by=served)
            await stream.send_env(resp)
            await stream.send_close()
            return

        # ---- run ----------------------------------------------------------
        job = self.jobs.get(req_id)
        if job is None:
            job = Job(req_id=req_id, env=env)
            self.jobs[req_id] = job
            self.metrics.corr_op("backend", "job-create")
            job.waiters.add(stream)
            job.task = asyncio.create_task(self._execute(job), name=f"job-{req_id}")
            self.metrics.event("backend-run-start", req_id=req_id,
                               duration=float(env.get("duration", 0.5)))
        else:
            self.metrics.event("backend-reattach", req_id=req_id,
                               status=job.status, waiters=len(job.waiters))
            job.waiters.add(stream)
            if job.finished and job.record is not None:
                await stream.send_env(job.record)
                await stream.send_close()
                return

        # Consume control frames on this inbound stream until it ends.
        try:
            while True:
                f = await stream.next_frame()
                if f is None:
                    break
                if f.type == CANCEL:
                    self.metrics.cancel_trace(req_id, "backend-rx", time.monotonic())
                    self.request_cancel(job)
                # MSG frames from proxies carry nothing for runs.
        finally:
            job.waiters.discard(stream)

    async def _execute(self, job: Job) -> None:
        env = job.env
        duration = float(env.get("duration", 0.5))
        chunk = max(0.005, self.cfg.chunk)
        steps = max(1, int(round(duration / chunk)))
        job.status = "running"
        cancelled = False
        try:
            # Cooperative checkpoints: the cancel event may already be set
            # before this task's first step (CANCEL processed inline while the
            # job task was only scheduled). Checking before the first sleep
            # makes that race resolve as a proper cancelled terminal.
            for i in range(1, steps + 1):
                if job.cancel_event.is_set():
                    cancelled = True
                    break
                await asyncio.sleep(chunk)
                job.progress = i
                if job.cancel_event.is_set():
                    cancelled = True
                    break
            if cancelled:
                record = envelope(
                    "result", job.req_id, status="cancelled",
                    reason=job.cancel_reason, progress=job.progress,
                    produced_at=round(time.monotonic() - self.metrics.started_at, 4),
                )
            else:
                record = envelope(
                    "result", job.req_id, status="ok",
                    answer=env.get("answer", f"answer-for-{job.req_id}"),
                    duration=duration, steps=steps,
                    produced_at=round(time.monotonic() - self.metrics.started_at, 4),
                )
            await self._finish(job, record)
        except asyncio.CancelledError:
            # Only shutdown/teardown cancels the task itself now. Emit a
            # terminal best-effort, then let the cancellation propagate.
            if not job.finished:
                try:
                    await self._finish(job, envelope(
                        "result", job.req_id, status="cancelled",
                        reason="shutdown", progress=job.progress,
                        produced_at=round(time.monotonic() - self.metrics.started_at, 4),
                    ))
                except Exception:
                    pass
            raise
        except Exception as exc:  # pragma: no cover - defensive terminal guarantee
            self.metrics.event("backend-job-error", req_id=job.req_id, error=repr(exc))
            if not job.finished:
                await self._finish(job, envelope(
                    "result", job.req_id, status="error", error=repr(exc),
                    progress=job.progress,
                    produced_at=round(time.monotonic() - self.metrics.started_at, 4),
                ))

    async def _finish(self, job: Job, record: dict) -> None:
        if job.finished:
            return
        job.finished = True
        job.record = record
        job.status = record.get("status", "ok")
        job.finished_at = time.monotonic()
        self.metrics.event("backend-terminal", req_id=job.req_id, status=job.status,
                           progress=job.progress)
        if self.archive is not None:
            self.archive.put(job.req_id, record)
        # Fan the terminal outcome out to every currently attached upstream stream.
        for w in list(job.waiters):
            try:
                await w.send_env(record)
                await w.send_close()
            except ConnectionClosed:
                job.waiters.discard(w)


class ProxyNode:
    """Shared P1/P2 forwarding + correlation + cancel propagation."""

    def __init__(self, name: str, cfg: TopoConfig, metrics: Metrics,
                 uplink: Link, server_link: str, store: ResultStore | None = None):
        self.name = name                 # "entry" or "mid"
        self.cfg = cfg
        self.metrics = metrics
        self.uplink = uplink
        self.store = store
        self.registry: dict[str, RouteState] = {}
        self.server = MuxServer(
            name, cfg.host, 0, self.on_inbound_open,
            metrics=metrics, link_name=server_link, write_delay=cfg.link_delay,
        )
        self.uplink.set_reconnect_hook(self._redrive_all)

    @property
    def port(self) -> int:
        return self.server.actual_port

    async def start(self) -> int:
        return await self.server.start()

    async def stop(self) -> None:
        await self.server.close()
        await self.uplink.stop()
        if self.store:
            await self.store.stop()

    # ---- inbound (downstream) side ----------------------------------------
    async def on_inbound_open(self, stream: StreamHandle, frame) -> None:
        env = frame.json()
        kind = env.get("kind")
        if kind == "cancel":
            await self._handle_cancel_only(stream, env)
            return
        if kind == "query":
            await self._handle_query(stream, env)
            return
        if kind != "run":
            log.warning("%s: unknown envelope kind %r", self.name, kind)
            return

        req_id = env["req_id"]
        st = self.registry.get(req_id)
        if st is None:
            st = RouteState(req_id=req_id, run_env=env)
            self.registry[req_id] = st
            self.metrics.corr_op(self.name, "create")
            st.down_streams.add(stream)
            await self._arm_upstream(st, await self.uplink.open_stream_async(), env)
        else:
            self.metrics.event("downstream-reattach", node=self.name, req_id=req_id,
                               downs=len(st.down_streams))
            st.down_streams.add(stream)
            if st.up_stream is None or st.up_stream.closed:
                await self._arm_upstream(st, await self.uplink.open_stream_async(), st.run_env)
            elif st.cancel_requested:
                await self._send_cancel_up(st)

        await self._downstream_reader(st, stream)

    async def _handle_query(self, stream: StreamHandle, env: dict) -> None:
        req_id = env["req_id"]
        # Edge mode: the entry archive answers locally -- no chain traversal.
        if self.name == "entry" and self.store is not None:
            rec = self.store.get(req_id)
            resp = envelope("query_resp", req_id, found=rec is not None,
                            record=rec, served_by="entry-store")
            self.metrics.event("query-local", node=self.name, req_id=req_id,
                               found=rec is not None)
            await stream.send_env(resp)
            await stream.send_close()
            return
        # Backend mode (or mid proxy): forward the query one hop upstream.
        resp = await relay_query(self.uplink, env, self.metrics, hop=self.name)
        self.metrics.event("query-forwarded", node=self.name, req_id=req_id,
                           served_by=resp.get("served_by"), found=resp.get("found"))
        await stream.send_env(resp)
        await stream.send_close()

    async def _downstream_reader(self, st: RouteState, stream: StreamHandle) -> None:
        try:
            while True:
                f = await stream.next_frame()
                if f is None:
                    break
                if f.type == CANCEL:
                    st.cancel_requested = True
                    self.metrics.cancel_trace(st.req_id, f"{self.name}-rx",
                                              time.monotonic())
                    self.metrics.event("proxy-cancel-rx", node=self.name,
                                       req_id=st.req_id)
                    await self._send_cancel_up(st)
                # OPEN was consumed by on_inbound_open; other MSG ignored.
        finally:
            st.down_streams.discard(stream)
            self.metrics.event("downstream-eof", node=self.name, req_id=st.req_id,
                               live_downstreams=len(st.down_streams))
            # NOTE: we deliberately do NOT tear down the upstream here. A
            # late result must still be accepted and archived/forwarded.

    # ---- upstream side -----------------------------------------------------
    async def _arm_upstream(self, st: RouteState, up: StreamHandle, env: dict) -> None:
        st.up_gen += 1
        gen = st.up_gen
        st.up_stream = up
        await up.send_open(env)
        self.metrics.event("upstream-open", node=self.name, req_id=st.req_id, gen=gen)
        if st.cancel_requested:
            await self._send_cancel_up(st, gen)
        st.up_reader_task = asyncio.create_task(
            self._upstream_reader(st, up, gen),
            name=f"upread-{self.name}-{st.req_id}-g{gen}",
        )

    async def _handle_cancel_only(self, stream: StreamHandle, env: dict) -> None:
        rid = env["req_id"]
        self.metrics.cancel_trace(rid, f"{self.name}-rx", time.monotonic(),
                                  mode="cancel-only")
        self.metrics.event("proxy-cancel-only-rx", node=self.name, req_id=rid)
        ack = await relay_cancel(self.uplink, rid, self.metrics, self.name,
                                 cancel_delay=self.cfg.cancel_delay)
        self.metrics.event("proxy-cancel-only-tx", node=self.name, req_id=rid,
                           ack_status=ack.get("status"))
        try:
            await stream.send_env(ack)
            await stream.send_close()
        except ConnectionClosed:
            pass

    async def _send_cancel_up(self, st: RouteState, gen: int | None = None) -> None:
        if self.cfg.cancel_delay:
            await asyncio.sleep(self.cfg.cancel_delay)
        up = st.up_stream
        if up is not None and not up.closed:
            try:
                await up.send_cancel({"req_id": st.req_id, "at": time.monotonic()})
                self.metrics.cancel_trace(st.req_id, f"{self.name}-tx",
                                          time.monotonic(), gen=gen or st.up_gen,
                                          mode="frame")
                self.metrics.event("proxy-cancel-tx", node=self.name, req_id=st.req_id)
                return
            except ConnectionClosed:
                pass
        # The run stream is gone (terminal already passed this hop, or the
        # segment died). Propagate the cancellation by original identity on a
        # fresh cancel-only stream instead of dropping it.
        st.cancel_requested = True
        self.metrics.event("proxy-cancel-refallback", node=self.name,
                           req_id=st.req_id)
        await relay_cancel(self.uplink, st.req_id, self.metrics, self.name)

    async def _upstream_reader(self, st: RouteState, up: StreamHandle, gen: int) -> None:
        try:
            while True:
                f = await up.next_frame()
                if f is None:
                    if st.up_gen == gen and st.terminal is None:
                        self.metrics.event("upstream-eof", node=self.name,
                                           req_id=st.req_id, gen=gen)
                    return
                if f.type != 2:  # MSG only carries envelopes
                    continue
                msg = f.json()
                if msg.get("kind") == "result":
                    await self._handle_terminal(st, msg, gen)
                    return
                for d in list(st.down_streams):  # progress etc.
                    try:
                        await d.send_env(msg)
                    except ConnectionClosed:
                        st.down_streams.discard(d)
        finally:
            if st.up_stream is up:
                st.up_stream = None

    async def _handle_terminal(self, st: RouteState, msg: dict, gen: int) -> None:
        if st.terminal is not None:
            return
        st.terminal = msg
        self.metrics.event("terminal-at-proxy", node=self.name, req_id=st.req_id,
                           status=msg.get("status"), gen=gen)
        # Strategy A: the entry is the archive of record.
        if self.name == "entry" and self.store is not None:
            self.store.put(st.req_id, msg)
        # Deliver to every currently attached downstream (best effort; a
        # disconnected client simply has no live stream -- the store covers it).
        for d in list(st.down_streams):
            try:
                await d.send_env(msg)
                await d.send_close()
            except ConnectionClosed:
                st.down_streams.discard(d)
        self.registry.pop(st.req_id, None)
        self.metrics.corr_op(self.name, "delete")
        try:
            await st.up_stream.send_close() if st.up_stream else None
        except ConnectionClosed:
            pass

    async def _redrive_all(self, sess) -> None:
        """Re-attach every active request onto a freshly reconnected uplink."""
        for st in list(self.registry.values()):
            self.metrics.event("redrive", node=self.name, req_id=st.req_id,
                               cancel_pending=st.cancel_requested)
            try:
                up = self.uplink.open_stream()
                await self._arm_upstream(st, up, st.run_env)
            except Exception:
                log.exception("redrive failed at %s for %s", self.name, st.req_id)


class EntryProxy(ProxyNode):
    def __init__(self, cfg: TopoConfig, metrics: Metrics, mid_port: int):
        self.uplink = Link("entry->mid", cfg.host, mid_port, metrics=metrics,
                           reconnect_delay=cfg.reconnect_delay,
                           write_delay=cfg.link_delay)
        store = None
        if cfg.mode == "edge":
            store = ResultStore("entry-result", "entry", ttl=cfg.ttl,
                                sweep_interval=cfg.sweep_interval, metrics=metrics)
        super().__init__("entry", cfg, metrics, self.uplink,
                         server_link="client->entry", store=store)

    async def start(self) -> int:
        if self.store:
            await self.store.start()
        port = await super().start()
        await self.uplink.start()
        return port


class MidProxy(ProxyNode):
    def __init__(self, cfg: TopoConfig, metrics: Metrics, backend_port: int):
        self.uplink = Link("mid->backend", cfg.host, backend_port, metrics=metrics,
                           reconnect_delay=cfg.reconnect_delay,
                           write_delay=cfg.link_delay)
        super().__init__("mid", cfg, metrics, self.uplink,
                         server_link="entry->mid", store=None)

    async def start(self) -> int:
        port = await super().start()
        await self.uplink.start()
        return port


class Topology:
    """Builds and owns the full client-facing chain for one run."""

    def __init__(self, cfg: TopoConfig | None = None, scenario: str = ""):
        self.cfg = cfg or TopoConfig()
        self.metrics = Metrics(scenario)
        self.backend: Backend | None = None
        self.mid: MidProxy | None = None
        self.entry: EntryProxy | None = None
        self.entry_port = 0

    async def start(self) -> int:
        backend_archive = None
        if self.cfg.mode == "backend":
            backend_archive = ResultStore("backend-result", "backend", ttl=self.cfg.ttl,
                                          sweep_interval=self.cfg.sweep_interval,
                                          metrics=self.metrics)
        self.backend = Backend(self.cfg, self.metrics, backend_archive)
        be_port = await self.backend.start()
        if backend_archive:
            await backend_archive.start()

        self.mid = MidProxy(self.cfg, self.metrics, be_port)
        mid_port = await self.mid.start()

        self.entry = EntryProxy(self.cfg, self.metrics, mid_port)
        self.entry_port = await self.entry.start()
        return self.entry_port

    async def stop(self) -> None:
        if self.entry:
            await self.entry.stop()
        if self.mid:
            await self.mid.stop()
        if self.backend:
            await self.backend.stop()

    @property
    def owner_store(self) -> ResultStore | None:
        """The authoritative result archive for the configured mode."""
        if self.cfg.mode == "edge":
            return self.entry.store if self.entry else None
        return self.backend.archive if self.backend else None
