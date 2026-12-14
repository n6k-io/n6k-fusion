from typing import Any

import pyarrow as pa
import pytest
import websockets
from n6k_protocol import pack_frame, unpack_frame, validate_header
from n6k_protocol.protocol import N6K_PROTOCOL_VERSION

from n6k_fusion import Server

ITEMS = pa.table({"id": pa.array([1, 2], pa.int64()), "name": ["a", "b"]})


async def recv(ws: Any) -> tuple[dict[str, Any], bytes]:
    header, body = unpack_frame(await ws.recv())
    validate_header(header)
    return header, bytes(body)


async def hello(ws: Any) -> None:
    await ws.send(pack_frame({"t": 11, "token": "", "protocol_version": N6K_PROTOCOL_VERSION, "capabilities": ["crossing", "jsonrpc"]}))
    header, _ = await recv(ws)
    assert header == {"t": 12, "protocol_version": N6K_PROTOCOL_VERSION, "capabilities": ["crossing"]}


async def open_ns(ws: Any) -> None:
    await ws.send(pack_frame({"t": 15, "ns": 1, "catalog": "db", "capabilities": ["has_function"]}))
    header, _ = await recv(ws)
    assert header["t"] == 16 and header["ns"] == 1 and header["capabilities"] == []


@pytest.fixture
def served(server: Server) -> Server:
    server.table("main", "items", lambda: ITEMS, primary_keys=["id"])
    return server


async def test_catalog_ops(served: Server, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)

        await ws.send(pack_frame({"t": 1, "id": 1, "op": 1, "ns": 1}))
        assert (await recv(ws))[0] == {"t": 3, "id": 1, "ns": 1, "schemas": ["main"]}
        assert (await recv(ws))[0] == {"t": 4, "id": 1, "ns": 1}

        await ws.send(pack_frame({"t": 1, "id": 2, "op": 2, "ns": 1, "table_functions": True}))
        chunk, _ = await recv(ws)
        assert [(t["schema"], t["name"], t["primary_keys"], t["row_ids"]) for t in chunk["tables"]] == [
            ("main", "items", ["id"], False)
        ]
        assert chunk["table_functions"] == []
        assert (await recv(ws))[0] == {"t": 4, "id": 2, "ns": 1}

        await ws.send(pack_frame({"t": 1, "id": 3, "op": 3, "ns": 1, "schema": "main", "table": "items"}))
        header, body = await recv(ws)
        assert header == {"t": 2, "id": 3, "ns": 1}
        assert pa.ipc.read_schema(pa.py_buffer(body)) == ITEMS.schema
        assert (await recv(ws))[0] == {"t": 4, "id": 3, "ns": 1}


async def test_unknown_table_is_catalog_error(served: Server, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 1, "id": 1, "op": 3, "ns": 1, "schema": "main", "table": "nope"}))
        header, _ = await recv(ws)
        assert header["t"] == 5 and header["id"] == 1 and header["exception_type"] == "CatalogException"


async def test_unsupported_op_is_err(served: Server, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 1, "id": 7, "op": 7, "ns": 1, "sql": "SELECT 1"}))
        header, _ = await recv(ws)
        assert header["t"] == 5 and header["id"] == 7 and header["ns"] == 1


async def test_first_frame_must_be_hello(served: Server, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await ws.send(pack_frame({"t": 15, "ns": 1, "catalog": "db"}))
        header, _ = await recv(ws)
        assert header["t"] == 13


async def test_protocol_version_mismatch(served: Server, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await ws.send(pack_frame({"t": 11, "token": "", "protocol_version": N6K_PROTOCOL_VERSION + 1}))
        header, _ = await recv(ws)
        assert header["t"] == 13


async def test_ping_gets_pong(served: Server, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 9, "id": 4}))
        assert (await recv(ws))[0] == {"t": 10, "id": 4}


async def test_cancel_and_credit_get_no_reply(served: Server, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 6, "id": 0, "ns": 1}))
        await ws.send(pack_frame({"t": 7, "id": 1, "ns": 1, "n": 1}))
        await ws.send(pack_frame({"t": 9, "id": 1}))
        assert (await recv(ws))[0] == {"t": 10, "id": 1}


async def test_link_is_refused_and_its_frames_dropped(served: Server, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 20, "ns": 1, "link": 1}))
        header, _ = await recv(ws)
        assert header["t"] == 23 and header["ns"] == 1 and header["link"] == 1
        assert header["exception_type"] == "NotImplementedException"
        await ws.send(pack_frame({"t": 24, "ns": 1, "link": 1, "stream": 0, "fin": True}, b"x"))
        await ws.send(pack_frame({"t": 22, "ns": 1, "link": 1}))
        await ws.send(pack_frame({"t": 9, "id": 2}))
        assert (await recv(ws))[0] == {"t": 10, "id": 2}


async def test_server_frame_from_client_closes_socket(served: Server, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 4, "id": 1, "ns": 1}))
        with pytest.raises(websockets.ConnectionClosed) as closed:
            await ws.recv()
        assert closed.value.rcvd is not None and closed.value.rcvd.code == 1002
