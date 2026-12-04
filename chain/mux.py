"""Multiplexed framed sessions over a single TCP connection.

One ``MuxSession`` carries many independent ``StreamHandle`` streams. Frames
are dispatched by ``sid``; a CANCEL or CLOSE on one sid only touches that
stream. When the TCP connection dies every stream on it reaches end-of-input,
but the connection itself is the only casualty -- sibling requests on other
sids are unaffected until their own connection segment is torn down.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Awaitable, Callable

from .protocol import (
    CANCEL, CLOSE, MSG, OPEN, PING, PONG, Frame, ConnectionClosed,
    encode_frame, read_frame,
)

log = logging.getLogger("chain.mux")

OpenHandler = Callable[["StreamHandle", Frame], Awaitable[None]]
EndHandler = Callable[["MuxSession", str], Awaitable[None]]


class StreamHandle:
    """A logical multiplexed stream. ``inbox`` yields ``Frame`` objects and
    ``None`` when the stream (or its underlying connection) has ended."""

    def __init__(self, sid: int, session: "MuxSession", is_active: bool):
        self.sid = sid
        self.session = session
        self.is_active = is_active
        self.inbox: asyncio.Queue[Frame | None] = asyncio.Queue(maxsize=512)
        self.closed = False

    async def send_raw(self, ftype: int, payload: bytes = b"") -> None:
        await self.session.write_frame(ftype, self.sid, payload)

    async def send_open(self, obj: dict) -> None:
        import json
        raw = json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode()
        await self.send_raw(OPEN, raw)

    async def send_env(self, obj: dict) -> None:
        import json
        raw = json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode()
        await self.send_raw(MSG, raw)

    async def send_cancel(self, payload: dict | bytes | None = None) -> None:
        if payload is None:
            raw = b""
        elif isinstance(payload, (bytes, bytearray)):
            raw = bytes(payload)
        else:
            import json
            raw = json.dumps(payload, separators=(",", ":")).encode()
        await self.send_raw(CANCEL, raw)

    async def send_close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            await self.send_raw(CLOSE, b"")
        except ConnectionClosed:
            pass

    async def next_frame(self) -> Frame | None:
        return await self.inbox.get()

    def _push(self, frame: Frame | None) -> None:
        try:
            self.inbox.put_nowait(frame)
        except asyncio.QueueFull:
            log.warning("stream %s inbox full, dropping frame", self.sid)


def _json_frame(ftype: int, obj: dict) -> tuple[int, bytes]:
    import json
    return ftype, json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode()


class MuxSession:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                 *, label: str = "", metrics=None, link_name: str = "",
                 write_delay: float = 0.0, on_open: OpenHandler | None = None,
                 on_session_end: EndHandler | None = None):
        self.reader = reader
        self.writer = writer
        self.label = label or link_name or "mux"
        self.metrics = metrics
        self.link_name = link_name or self.label
        self.write_delay = write_delay
        self.on_open = on_open
        self.on_session_end = on_session_end

        self.streams: dict[int, StreamHandle] = {}
        self._wlock = asyncio.Lock()
        self._next_sid = 1  # active/dialer side allocates odd sids
        self._reader_task: asyncio.Task | None = None
        self.closed = False
        self.ended = asyncio.Event()

    # ---- active side -----------------------------------------------------
    def open_stream(self) -> StreamHandle:
        sid = self._next_sid
        self._next_sid += 2
        h = StreamHandle(sid, self, is_active=True)
        self.streams[sid] = h
        return h

    async def write_frame(self, ftype: int, sid: int, payload: bytes = b"") -> None:
        if self.closed and ftype != CLOSE:
            raise ConnectionClosed(f"session {self.label} closed")
        frame = encode_frame(ftype, sid, payload)
        async with self._wlock:
            if self.write_delay:
                await asyncio.sleep(self.write_delay)
            try:
                self.writer.write(frame)
                await self.writer.drain()
            except (ConnectionError, BrokenPipeError, RuntimeError) as exc:
                self.closed = True
                raise ConnectionClosed(f"write failed on {self.label}: {exc}") from exc
        if self.metrics:
            self.metrics.frame("tx", self.link_name, ftype, len(frame))

    # ---- lifecycle --------------------------------------------------------
    def start_reader(self) -> None:
        self._reader_task = asyncio.create_task(self._read_loop(), name=f"mux-read-{self.label}")

    async def aclose(self, *, abort: bool = True) -> None:
        self.closed = True
        for h in list(self.streams.values()):
            h._push(None)
        if abort:
            try:
                self.writer.transport.abort()
            except Exception:
                pass
        else:
            try:
                self.writer.close()
                await self.writer.wait_closed()
            except Exception:
                pass
        self.ended.set()

    async def _read_loop(self) -> None:
        reason = "eof"
        try:
            while not self.closed:
                frame = await read_frame(self.reader)
                if self.metrics:
                    self.metrics.frame("rx", self.link_name, frame.type,
                                        14 + len(frame.payload))
                if frame.type == PING:
                    await self.write_frame(PONG, 0, b"")
                    continue
                if frame.type == PONG:
                    continue
                if frame.type == OPEN:
                    # The OPEN frame is handed to on_open directly; it is not
                    # also queued, so the handler's first next_frame() is the
                    # first post-OPEN control/data frame.
                    h = StreamHandle(frame.sid, self, is_active=False)
                    self.streams[frame.sid] = h
                    if self.on_open is not None:
                        asyncio.create_task(self._run_open_handler(h, frame))
                    continue
                h = self.streams.get(frame.sid)
                if h is None:
                    if self.metrics:
                        self.metrics.unknown_frames += 1
                    log.debug("frame for unknown sid %s on %s", frame.sid, self.label)
                    continue
                if frame.type == CLOSE:
                    h.closed = True
                    h._push(None)
                else:
                    h._push(frame)
        except ConnectionClosed as exc:
            reason = str(exc)
        except Exception as exc:  # protocol / reset / etc.
            reason = f"{type(exc).__name__}: {exc}"
        finally:
            self.closed = True
            for h in list(self.streams.values()):
                h._push(None)
            try:
                self.writer.close()
            except Exception:
                pass
            self.ended.set()
            if self.on_session_end is not None:
                try:
                    await self.on_session_end(self, reason)
                except Exception:  # pragma: no cover
                    log.exception("on_session_end handler raised")

    async def _run_open_handler(self, h: StreamHandle, frame: Frame) -> None:
        try:
            await self.on_open(h, frame)  # type: ignore[misc]
        except Exception:
            log.exception("open handler for sid %s on %s failed", h.sid, self.label)
        finally:
            # Handler is responsible for closing its stream; make sure the
            # handle is unblocked if it forgot.
            if not h.closed:
                h._push(None)


class MuxServer:
    """TCP listener that accepts one MuxSession per connection."""

    def __init__(self, label: str, host: str, port: int,
                 on_open: OpenHandler, *, metrics=None, link_name: str | None = None,
                 write_delay: float = 0.0):
        self.label = label
        self.host = host
        self.port = port
        self.on_open = on_open
        self.metrics = metrics
        self.link_name = link_name or label
        self.write_delay = write_delay
        self.server: asyncio.AbstractServer | None = None
        self.sessions: list[MuxSession] = []

    @property
    def actual_port(self) -> int:
        assert self.server is not None
        return self.server.sockets[0].getsockname()[1]  # type: ignore[union-attr]

    async def start(self) -> int:
        self.server = await asyncio.start_server(self._accept, self.host, self.port)
        return self.actual_port

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        sess = MuxSession(
            reader, writer, label=f"{self.label}-conn{len(self.sessions) + 1}",
            metrics=self.metrics, link_name=self.link_name,
            write_delay=self.write_delay, on_open=self.on_open,
        )
        self.sessions.append(sess)
        sess.start_reader()

    async def close(self) -> None:
        if self.server is not None:
            self.server.close()
            try:
                await self.server.wait_closed()
            except Exception:
                pass
        for sess in list(self.sessions):
            await sess.aclose()
