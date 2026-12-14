import asyncio
import struct
import threading
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
import websockets
from n6k_protocol import pack_frame, protocol, unpack_frame, validate_header
from n6k_protocol.protocol import N6K_PROTOCOL_VERSION

from n6k_fusion import Database, _core

ITEMS = pa.table({"id": pa.array([1, 2], pa.int64()), "name": ["a", "b"]})


RECV_TIMEOUT_S = 5


async def recv(ws: Any) -> tuple[dict[str, Any], bytes]:
    header, body = unpack_frame(await asyncio.wait_for(ws.recv(), RECV_TIMEOUT_S))
    validate_header(header)
    return header, bytes(body)


async def hello(ws: Any) -> None:
    await ws.send(pack_frame({"t": 11, "token": "", "protocol_version": N6K_PROTOCOL_VERSION, "capabilities": ["crossing", "jsonrpc"]}))
    header, _ = await recv(ws)
    assert header == {"t": 12, "protocol_version": N6K_PROTOCOL_VERSION, "capabilities": ["crossing"]}


async def open_ns(ws: Any) -> None:
    await ws.send(pack_frame({"t": 15, "ns": 1, "catalog": "db", "capabilities": ["has_function"]}))
    header, _ = await recv(ws)
    assert header["t"] == 16 and header["ns"] == 1 and header["capabilities"] == ["has_function"]


def test_constants_match_protocol() -> None:
    assert _core.PROTOCOL_VERSION == N6K_PROTOCOL_VERSION
    for name, value in _core.FRAME_TYPES.items():
        assert value == getattr(protocol, f"FT_{name}"), name
    for name, value in _core.OPS.items():
        assert value == getattr(protocol, f"OP_{name}"), name


@pytest.fixture
def served(database: Database) -> Database:
    database.table("main.items", lambda: ITEMS, primary_keys=["id"])
    return database


async def test_catalog_ops(served: Database, server_url: str) -> None:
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


async def test_unknown_table_is_catalog_error(served: Database, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 1, "id": 1, "op": 3, "ns": 1, "schema": "main", "table": "nope"}))
        header, _ = await recv(ws)
        assert header["t"] == 5 and header["id"] == 1 and header["exception_type"] == "CatalogException"


async def test_unsupported_op_is_err(served: Database, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 1, "id": 7, "op": 7, "ns": 1, "sql": "SELECT 1"}))
        header, _ = await recv(ws)
        assert header["t"] == 5 and header["id"] == 7 and header["ns"] == 1


async def test_first_frame_must_be_hello(served: Database, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await ws.send(pack_frame({"t": 15, "ns": 1, "catalog": "db"}))
        header, _ = await recv(ws)
        assert header["t"] == 13


async def test_protocol_version_mismatch(served: Database, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await ws.send(pack_frame({"t": 11, "token": "", "protocol_version": N6K_PROTOCOL_VERSION + 1}))
        header, _ = await recv(ws)
        assert header["t"] == 13


@pytest.mark.parametrize(
    "name, args, exists",
    [
        ("*", ["DOUBLE", "DOUBLE"], True),
        ("count_star", [], True),
        ("sum", ["DOUBLE"], True),
        ("avg", ["DOUBLE"], True),
        ("MIN", ["VARCHAR"], True),
        ("~~", ["VARCHAR", "VARCHAR"], True),
        ("upper", ["VARCHAR"], True),
        ("!~~", ["VARCHAR", "VARCHAR"], False),
        # DuckDB's `/` on integers is float division; DataFusion's truncates.
        ("/", ["INTEGER", "INTEGER"], False),
        # DuckDB sums integers into HUGEINT and never overflows; DataFusion sums into BIGINT.
        ("sum", ["BIGINT"], False),
        ("no_such_function", [], False),
    ],
)
async def test_has_function(served: Database, server_url: str, name: str, args: list[str], exists: bool) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 15, "ns": 1, "catalog": "db", "capabilities": ["has_function"]}))
        header, _ = await recv(ws)
        assert header["capabilities"] == ["has_function"]
        await ws.send(pack_frame({"t": 1, "id": 1, "op": 23, "ns": 1, "name": name, "args": args}))
        assert (await recv(ws))[0] == {"t": 4, "id": 1, "ns": 1, "exists": exists}


async def test_has_function_refuses_empty_name(served: Database, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 1, "id": 1, "op": 23, "ns": 1, "name": "", "args": []}))
        header, _ = await recv(ws)
        assert header["t"] == 5 and header["exception_type"] == "InvalidInputException"


async def test_cancel_running_rpc_ends_it_cancelled(database: Database, server_url: str) -> None:
    release = threading.Event()

    def slow(n: int) -> pa.Table:
        release.wait(RECV_TIMEOUT_S * 2)
        return ITEMS

    database.rpc("main.slow", slow, returns=ITEMS.schema)
    try:
        async with websockets.connect(f"ws://{server_url}/ws") as ws:
            await hello(ws)
            await open_ns(ws)
            await ws.send(pack_frame({"t": 1, "id": 5, "op": 8, "ns": 1, "function": "slow", "args": [1]}))
            await ws.send(pack_frame({"t": 6, "id": 5, "ns": 1}))
            assert (await recv(ws))[0] == {"t": 4, "id": 5, "ns": 1, "cancelled": True}
    finally:
        release.set()


async def test_cancel_id_zero_closes_session(served: Database, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 6, "id": 0, "ns": 1}))
        await ws.send(pack_frame({"t": 1, "id": 1, "op": 1, "ns": 1}))
        header, _ = await recv(ws)
        assert header["t"] == 5 and "not open" in header["exception_message"]


async def test_ping_gets_pong(served: Database, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 9, "id": 4}))
        assert (await recv(ws))[0] == {"t": 10, "id": 4}


async def test_cancel_and_credit_get_no_reply(served: Database, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 6, "id": 0, "ns": 1}))
        await ws.send(pack_frame({"t": 7, "id": 1, "ns": 1, "n": 1}))
        await ws.send(pack_frame({"t": 9, "id": 1}))
        assert (await recv(ws))[0] == {"t": 10, "id": 1}


def control_frame(header: str) -> bytes:
    encoded = header.encode()
    return struct.pack("<I", len(encoded)) + encoded


async def test_bad_plan_ends_link_with_error(served: Database, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 20, "ns": 1, "link": 1}))
        plan = control_frame("PLAN\n1\n1\n0\n{not json")
        await ws.send(pack_frame({"t": 24, "ns": 1, "link": 1, "stream": 0, "fin": True}, plan))
        header, _ = await recv(ws)
        while header["t"] != 23:
            header, _ = await recv(ws)
        assert header["ns"] == 1 and header["link"] == 1 and "exception_message" in header
        await ws.send(pack_frame({"t": 22, "ns": 1, "link": 1}))
        await ws.send(pack_frame({"t": 9, "id": 2}))
        assert (await recv(ws))[0] == {"t": 10, "id": 2}


SCAN_PLAN = (Path(__file__).parent / "fixtures" / "plans" / "scan.json").read_text()
SCAN_ITEMS = pa.table(
    {"id": pa.array([1], pa.int64()), "name": ["a"], "price": [1.5], "cat": ["x"]},
)


async def test_link_cancel_interrupts_running_statement(database: Database, server_url: str) -> None:
    release = threading.Event()

    def slow() -> pa.Table:
        release.wait(RECV_TIMEOUT_S * 2)
        return SCAN_ITEMS

    database.table("main.items", slow, arrow_schema=SCAN_ITEMS.schema)
    try:
        async with websockets.connect(f"ws://{server_url}/ws") as ws:
            await hello(ws)
            await open_ns(ws)
            await ws.send(pack_frame({"t": 20, "ns": 1, "link": 1}))
            plan = control_frame(f"PLAN\n1\n11\n0\n{SCAN_PLAN}")
            await ws.send(pack_frame({"t": 24, "ns": 1, "link": 1, "stream": 0, "fin": True}, plan))
            await ws.send(pack_frame({"t": 21, "ns": 1, "link": 1}))
            header, _ = await recv(ws)
            while header["t"] != 23:
                header, _ = await recv(ws)
            assert header["exception_type"] == "INTERRUPT"
    finally:
        release.set()


@pytest.mark.parametrize("verb", ["COMMIT", "ROLLBACK"])
async def test_bare_transaction_end_is_done(served: Database, server_url: str, verb: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 20, "ns": 1, "link": 1}))
        await ws.send(pack_frame({"t": 24, "ns": 1, "link": 1, "stream": 0, "fin": True}, control_frame(verb)))
        header, body = await recv(ws)
        assert header == {"t": 24, "ns": 1, "link": 1, "stream": 0, "fin": True}
        assert body == control_frame("DONE")
        assert (await recv(ws))[0] == {"t": 25, "ns": 1, "link": 1, "stream": 0}
        assert (await recv(ws))[0] == {"t": 23, "ns": 1, "link": 1}


async def test_frame_for_unopened_link_closes_socket(served: Database, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 22, "ns": 1, "link": 9}))
        with pytest.raises(websockets.ConnectionClosed) as closed:
            await asyncio.wait_for(ws.recv(), RECV_TIMEOUT_S)
        assert closed.value.rcvd is not None and closed.value.rcvd.code == 1002


async def test_server_frame_from_client_closes_socket(served: Database, server_url: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 4, "id": 1, "ns": 1}))
        with pytest.raises(websockets.ConnectionClosed) as closed:
            await asyncio.wait_for(ws.recv(), RECV_TIMEOUT_S)
        assert closed.value.rcvd is not None and closed.value.rcvd.code == 1002
