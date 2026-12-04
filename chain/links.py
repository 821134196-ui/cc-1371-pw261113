"""Reconnecting upstream link between two chain nodes.

A ``Link`` is the active dialer side of one hop (P1->P2 or P2->Backend, and
the client->P1 connection used by the test client). It supervises its
``MuxSession``: when the TCP connection drops (EOF/reset or an explicit
``force_drop``), it dials again after ``reconnect_delay`` and invokes a
re-drive hook so in-flight requests are re-attached by their stable
``req_id`` instead of being re-executed under a new identity.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Callable

from .mux import MuxSession, StreamHandle
from .protocol import ConnectionClosed

log = logging.getLogger("chain.links")

ReconnectHook = Callable[[MuxSession], "asyncio.Future | None"]


class Link:
    def __init__(self, name: str, host: str, port: int, *,
                 metrics=None, reconnect_delay: float = 0.05,
                 write_delay: float = 0.0, on_open=None):
        self.name = name
        self.host = host
        self.port = port
        self.metrics = metrics
        self.reconnect_delay = reconnect_delay
        self.write_delay = write_delay
        self.on_open = on_open

        self.session: MuxSession | None = None
        self.conn_count = 0
        self.drop_count = 0
        self._stop = asyncio.Event()
        self._supervisor: asyncio.Task | None = None
        self.connected = asyncio.Event()
        self.reconnected = asyncio.Event()      # set after every connect+redrive
        self._redrive_done: asyncio.Event | None = None
        self._hook: Callable[[MuxSession], "asyncio.Future | None"] | None = None

    def set_reconnect_hook(self, hook) -> None:
        self._hook = hook

    async def start(self) -> None:
        self._supervisor = asyncio.create_task(self._supervise(), name=f"link-super-{self.name}")
        await asyncio.wait_for(self.connected.wait(), timeout=5.0)

    async def stop(self) -> None:
        self._stop.set()
        if self.session is not None:
            await self.session.aclose()
        if self._supervisor is not None:
            try:
                await asyncio.wait_for(self._supervisor, timeout=2.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._supervisor.cancel()

    async def _supervise(self) -> None:
        while not self._stop.is_set():
            try:
                reader, writer = await asyncio.open_connection(self.host, self.port)
            except OSError as exc:
                if self.metrics:
                    self.metrics.conn_event(self.name, "connect-failed", self.conn_count, str(exc))
                await self._delay()
                continue

            self.conn_count += 1
            sess = MuxSession(
                reader, writer, label=self.name, metrics=self.metrics,
                link_name=self.name, write_delay=self.write_delay,
                on_open=self.on_open,
            )
            self.session = sess
            sess.start_reader()
            self.connected.set()
            self._redrive_done = asyncio.Event()
            if self.metrics:
                self.metrics.conn_event(self.name, "connect", self.conn_count)
            log.info("link %s connected (generation %d)", self.name, self.conn_count)

            if self._hook is not None:
                try:
                    res = self._hook(sess)
                    if asyncio.iscoroutine(res):
                        await res
                except Exception:
                    log.exception("reconnect redrive hook for %s failed", self.name)
                finally:
                    self._redrive_done.set()
            self.reconnected.set()

            # Stay until this session dies.
            await sess.ended.wait()
            self.connected.clear()
            self.session = None
            if self._stop.is_set():
                break  # orderly shutdown, not a fault drop
            self.drop_count += 1
            if self.metrics:
                self.metrics.conn_event(self.name, "drop", self.drop_count,
                                        f"gen={self.conn_count}")
            log.warning("link %s dropped (drop #%d)", self.name, self.drop_count)
            await self._delay()

    async def _delay(self) -> None:
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=self.reconnect_delay)
        except asyncio.TimeoutError:
            pass

    # ---- use by callers ---------------------------------------------------
    async def wait_connected(self, timeout: float = 5.0) -> None:
        await asyncio.wait_for(self.connected.wait(), timeout=timeout)

    def open_stream(self) -> StreamHandle:
        if self.session is None or self.session.closed:
            raise ConnectionClosed(f"link {self.name} has no live session")
        return self.session.open_stream()

    async def open_stream_async(self, timeout: float = 5.0) -> StreamHandle:
        await self.wait_connected(timeout)
        return self.open_stream()

    async def force_drop(self) -> None:
        """Abort the current TCP connection immediately (fault injection)."""
        sess = self.session
        if sess is not None:
            await sess.aclose(abort=True)
        # Give the supervisor a tick to notice and start reconnecting.
        await asyncio.sleep(0)

    async def drop_and_wait_reconnect(self, timeout: float = 5.0) -> int:
        """Drop the live connection and wait for reconnect + redrive."""
        gen_before = self.conn_count
        self.reconnected.clear()
        redrive = self._redrive_done
        await self.force_drop()
        await asyncio.wait_for(self.reconnected.wait(), timeout=timeout)
        if redrive is not None and not redrive.is_set():
            await asyncio.wait_for(redrive.wait(), timeout=timeout)
        return self.conn_count if self.conn_count > gen_before else self.conn_count

    @property
    def redrive_done(self) -> asyncio.Event | None:
        return self._redrive_done
