"""Framed multiplexed wire protocol.

Frame layout (all integers big-endian, 14-byte header)::

    magic  2B  = b"CX"
    ver    1B  = 1
    type   1B  (see OPEN/MSG/CANCEL/CLOSE/PING/PONG)
    flags  2B  (reserved)
    sid    4B  multiplexed stream id, scoped to ONE tcp connection
    len    4B  payload length
    payload len B  UTF-8 JSON envelope

The durable request identity is ``req_id`` *inside* the JSON envelope. It is
stable across stream ids, TCP reconnects and both proxy hops. ``sid`` only
demultiplexes concurrent requests sharing one connection, so cancelling one
stream never affects another stream on the same connection.
"""
from __future__ import annotations

import asyncio
import json
import struct
import time
import uuid
from dataclasses import dataclass

MAGIC = b"CX"
VERSION = 1
HEADER = struct.Struct("!2sBBHII")
HEADER_SIZE = HEADER.size  # 14
MAX_PAYLOAD = 8 * 1024 * 1024

OPEN = 1     # first frame of a stream; payload = request envelope (run/query)
MSG = 2      # envelope on an established stream (result / status / progress)
CANCEL = 3   # cancellation for this stream's request (payload may carry req_id)
CLOSE = 4    # normal end of stream
PING = 5
PONG = 6

TYPE_NAMES = {
    OPEN: "OPEN", MSG: "MSG", CANCEL: "CANCEL",
    CLOSE: "CLOSE", PING: "PING", PONG: "PONG",
}


class ProtocolError(Exception):
    """Malformed frame or protocol violation."""


class ConnectionClosed(Exception):
    """The underlying TCP connection is gone (EOF / reset / abort)."""


def new_req_id() -> str:
    return "req-" + uuid.uuid4().hex[:12]


def encode_frame(ftype: int, sid: int, payload: bytes | str | dict | None = None,
                 flags: int = 0) -> bytes:
    if payload is None:
        raw = b""
    elif isinstance(payload, (bytes, bytearray)):
        raw = bytes(payload)
    else:
        raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if len(raw) > MAX_PAYLOAD:
        raise ProtocolError(f"payload too large: {len(raw)}")
    return HEADER.pack(MAGIC, VERSION, ftype, flags, sid, len(raw)) + raw


@dataclass
class Frame:
    type: int
    sid: int
    payload: bytes

    def json(self) -> dict:
        return json.loads(self.payload.decode("utf-8"))


async def _read_exact(reader: asyncio.StreamReader, n: int) -> bytes:
    try:
        return await reader.readexactly(n)
    except asyncio.IncompleteReadError as exc:
        raise ConnectionClosed("peer closed mid-frame") from exc


async def read_frame(reader: asyncio.StreamReader) -> Frame:
    """Read one frame. Raises ConnectionClosed on clean EOF / reset."""
    header = await _read_exact(reader, HEADER_SIZE)
    magic, ver, ftype, _flags, sid, plen = HEADER.unpack(header)
    if magic != MAGIC:
        raise ProtocolError(f"bad magic: {magic!r}")
    if ver != VERSION:
        raise ProtocolError(f"unsupported version: {ver}")
    if plen > MAX_PAYLOAD:
        raise ProtocolError(f"payload length exceeds limit: {plen}")
    payload = await _read_exact(reader, plen) if plen else b""
    return Frame(ftype, sid, payload)


def envelope(kind: str, req_id: str, **kw) -> dict:
    """Build a JSON envelope carrying the stable request identity."""
    out = {"kind": kind, "req_id": req_id, "mono": time.monotonic()}
    out.update(kw)
    return out
