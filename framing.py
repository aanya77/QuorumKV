from __future__ import annotations

import asyncio
import json
import struct
from typing import Any

_HEADER_STRUCT = struct.Struct("!I")
_MAX_FRAME_BYTES = 1_048_576  # 1 MiB guard against corrupted headers


def encode_message(message: dict[str, Any]) -> bytes:
    payload = json.dumps(message, separators=(",", ":")).encode("utf-8")
    if len(payload) > _MAX_FRAME_BYTES:
        raise ValueError(f"Frame exceeds max size ({len(payload)} > {_MAX_FRAME_BYTES})")
    return _HEADER_STRUCT.pack(len(payload)) + payload


async def read_message(reader: asyncio.StreamReader) -> dict[str, Any]:
    header = await reader.readexactly(_HEADER_STRUCT.size)
    (length,) = _HEADER_STRUCT.unpack(header)
    if length == 0 or length > _MAX_FRAME_BYTES:
        raise ValueError(f"Invalid frame length: {length}")
    payload = await reader.readexactly(length)
    data = json.loads(payload.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Framed message must be a JSON object")
    return data
