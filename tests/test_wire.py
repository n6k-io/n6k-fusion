"""Frames over a real socket. What they may say is tested in Rust: `crates/crossing/tests`."""

import pytest
import websockets
from helpers import SCAN, hello, recv, run_plan
from n6k_fusion import PythonDatabase, _core
from n6k_protocol import pack_frame, protocol
from n6k_protocol.protocol import N6K_PROTOCOL_VERSION
from providers import table_of


def test_constants_match_protocol() -> None:
    assert _core.PROTOCOL_VERSION == N6K_PROTOCOL_VERSION
    for name, value in _core.FRAME_TYPES.items():
        assert value == getattr(protocol, f"FT_{name}"), name
    for name, value in _core.OPS.items():
        assert value == getattr(protocol, f"OP_{name}"), name


async def test_captured_plan_is_served(database: PythonDatabase, server_url: str) -> None:
    database.table("main.items", lambda: table_of([(1, "served", 1.0, "x")]))
    end, seen = await run_plan(server_url, SCAN)
    assert "exception_type" not in end, end
    assert b"served" in seen


@pytest.mark.parametrize("junk", [b"", pack_frame({"t": 4, "id": 1, "ns": 1})])
async def test_junk_closes_only_its_own_socket(server_url: str, junk: bytes | str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as other, websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(other)
        await hello(ws)
        await ws.send(junk)
        with pytest.raises(websockets.ConnectionClosed):
            await recv(ws)
        await other.send(pack_frame({"t": 9, "id": 1}))
        assert (await recv(other))[0] == {"t": 10, "id": 1}


async def test_text_without_a_handler_is_ignored(server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send("a text message")
        await ws.send(pack_frame({"t": 9, "id": 1}))
        assert (await recv(ws))[0] == {"t": 10, "id": 1}


def test_times_match_protocol() -> None:
    assert protocol.OPEN_PENDING_INTERVAL_MS == _core.PENDING_INTERVAL_MS
