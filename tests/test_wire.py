"""Frames over a real socket. What they may say is tested in Rust: `crates/crossing/tests`."""

import pyarrow as pa
import websockets
from helpers import hello, recv
from n6k_protocol import pack_frame, protocol


async def test_text_without_a_handler_is_ignored(server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send("a text message")
        await ws.send(pack_frame({"t": 9, "id": 1}))
        assert (await recv(ws))[0] == {"t": 10, "id": 1}


async def test_sql_is_run_as_the_client(host: str) -> None:
    async with websockets.connect(f"ws://{host}/ann/1/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": protocol.FT_OPEN, "ns": 1, "catalog": "db"}))
        assert (await recv(ws))[0]["t"] == protocol.FT_OPEN_ACK
        await ws.send(
            pack_frame({"t": protocol.FT_REQ, "id": 1, "ns": 1, "op": protocol.OP_QUERY, "sql": "SELECT 1 AS n"})
        )
        arrow = b""
        while (frame := await recv(ws))[0]["t"] != protocol.FT_RESP_END:
            arrow += frame[1]
        assert pa.ipc.open_stream(arrow).read_all().to_pylist() == [{"n": 1}]
