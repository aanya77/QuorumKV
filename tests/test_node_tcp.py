import asyncio
import pytest

from framing import encode_message, read_message
from node import KVNodeServer


@pytest.mark.asyncio
async def test_tcp_put_get_delete_and_disconnect(tmp_path):
    server = KVNodeServer("127.0.0.1", 0, tmp_path / "n1.db")
    await server.start()
    assert server._server is not None
    port = server._server.sockets[0].getsockname()[1]

    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)

        writer.write(encode_message({"op": "ping"}))
        await writer.drain()
        pong = await asyncio.wait_for(read_message(reader), timeout=2.0)
        assert pong == {"ok": True, "pong": True}

        writer.write(encode_message({"op": "put", "key": "env", "value": "prod"}))
        await writer.drain()
        put_resp = await asyncio.wait_for(read_message(reader), timeout=2.0)
        assert put_resp["ok"] is True
        assert put_resp["version"] == 1

        writer.write(encode_message({"op": "get", "key": "env"}))
        await writer.drain()
        get_resp = await asyncio.wait_for(read_message(reader), timeout=2.0)
        assert get_resp["found"] is True
        assert get_resp["value"] == "prod"

        writer.write(encode_message({"op": "delete", "key": "env"}))
        await writer.drain()
        del_resp = await asyncio.wait_for(read_message(reader), timeout=2.0)
        assert del_resp["deleted"] is True

        writer.close()
        await writer.wait_closed()
    finally:
        await server.stop()
