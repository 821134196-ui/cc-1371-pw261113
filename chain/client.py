"""Test client: opens multiplexed run streams, sends req-scoped cancels,
issues identity-based QUERY after reconnects, and can drop/reconnect its own
TCP connection without touching any other request."""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field

from .links import Link
from .protocol import CANCEL, ConnectionClosed, envelope, new_req_id

log = logging.getLogger("chain.client")


@dataclass
class ClientCall:
    req_id: str
    stream: object
    env: dict
    result: dict | None = None
    status: str | None = None
    cancel_sent: bool = False
    transport_closed: bool = False   # abnormal EOF BEFORE a terminal result
    eof: bool = False                # reader reached end of stream (any cause)
    done: asyncio.Event = field(default_factory=asyncio.Event)
    reader_task: asyncio.Task | None = None

    async def wait_result(self, timeout: float = 10.0) -> dict:
        await asyncio.wait_for(self.done.wait(), timeout=timeout)
        if self.result is not None:
            return self.result
        raise ConnectionClosed(
            f"call {self.req_id} ended without result (transport_closed={self.transport_closed})"
        )


class ChainClient:
    def __init__(self, host: str, port: int, metrics=None, reconnect_delay: float = 0.05):
        self.host = host
        self.port = port
        self.metrics = metrics
        self.link = Link("client->entry", host, port, metrics=metrics,
                         reconnect_delay=reconnect_delay)
        self.calls: dict[str, ClientCall] = {}

    async def start(self) -> "ChainClient":
        await self.link.start()
        return self

    async def close(self) -> None:
        for call in self.calls.values():
            if call.reader_task:
                call.reader_task.cancel()
        await self.link.stop()

    # ---- request lifecycle ------------------------------------------------
    async def run(self, req_id: str | None = None, *, duration: float = 0.5,
                  answer: str | None = None, **extra) -> ClientCall:
        req_id = req_id or new_req_id()
        await self.link.wait_connected()
        stream = self.link.open_stream()
        env = envelope("run", req_id, duration=duration,
                       answer=answer or f"answer-for-{req_id}", **extra)
        call = ClientCall(req_id=req_id, stream=stream, env=env)
        self.calls[req_id] = call
        await stream.send_open(env)
        call.reader_task = asyncio.create_task(self._read_call(call),
                                              name=f"client-read-{req_id}")
        return call

    async def _read_call(self, call: ClientCall) -> None:
        try:
            while True:
                f = await call.stream.next_frame()
                if f is None:
                    call.eof = True
                    # Orderly CLOSE after a terminal result is normal; an EOF
                    # with no result means the connection/stream died early.
                    if call.result is None:
                        call.transport_closed = True
                    call.done.set()
                    return
                if f.type == 2:  # MSG
                    msg = f.json()
                    if msg.get("kind") == "result":
                        call.result = msg
                        call.status = msg.get("status")
                        call.done.set()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("client reader failed for %s", call.req_id)
            call.transport_closed = True
            call.done.set()

    async def cancel(self, call: ClientCall | str) -> None:
        req_id = call.req_id if isinstance(call, ClientCall) else call
        call_obj = call if isinstance(call, ClientCall) else self.calls.get(req_id)
        if call_obj is None:
            # Cancel for a request whose call handle is gone: still send on the
            # current connection using a fresh... cancellation must target the
            # stream; in our scenarios cancel always follows a live call.
            raise KeyError(req_id)
        call_obj.cancel_sent = True
        if self.metrics:
            self.metrics.cancel_trace(req_id, "client-tx", time.monotonic())
        try:
            await call_obj.stream.send_cancel({"req_id": req_id})
        except ConnectionClosed:
            log.info("cancel for %s hit closed client stream", req_id)

    async def drop_connection(self) -> None:
        """Abort the client->entry TCP connection (mid-flight disconnect).

        The Link supervisor reconnects automatically; the old call streams are
        terminated at transport level but req_id state survives in the chain.
        """
        await self.link.force_drop()

    async def wait_reconnected(self, timeout: float = 5.0) -> int:
        return await self.link.drop_and_wait_reconnect(timeout=timeout) \
            if not self.link.connected.is_set() else self.link.conn_count

    async def query(self, req_id: str, *, timeout: float = 5.0) -> dict:
        """Look up a request by its ORIGINAL identity over a fresh stream."""
        await self.link.wait_connected(timeout)
        stream = await self.link.open_stream_async(timeout)
        env = envelope("query", req_id)
        t0 = time.perf_counter()
        await stream.send_open(env)
        try:
            while True:
                f = await asyncio.wait_for(stream.next_frame(), timeout=timeout)
                if f is None:
                    return {"kind": "query_resp", "req_id": req_id, "found": False,
                            "error": "connection closed before answer"}
                if f.type == 2:
                    msg = f.json()
                    if msg.get("kind") == "query_resp":
                        msg["_query_ms"] = round((time.perf_counter() - t0) * 1000, 3)
                        return msg
        finally:
            await stream.send_close()
