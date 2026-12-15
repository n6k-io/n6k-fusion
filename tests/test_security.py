"""The server is a security boundary: hostile plans and requests from a client are refused by n6k-fusion itself."""

import copy
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import websockets
from n6k_protocol import pack_frame

from n6k_fusion import Database

from test_wire import SCAN_ITEMS, control_frame, hello, open_ns, recv

SCAN = json.loads((Path(__file__).parent / "fixtures" / "plans" / "scan.json").read_text())
SECRET = "TOPSECRET-7f3a"
REFUSED = "n6k-fusion refuses"


def read_rel(plan: dict[str, Any]) -> dict[str, Any]:
    node = plan["relations"][0]["root"]["input"]["extensionSingle"]["input"]
    while "read" not in node:
        node = node["project"]["input"]
    return node["read"]


def with_read(source: dict[str, Any]) -> dict[str, Any]:
    plan = copy.deepcopy(SCAN)
    read = read_rel(plan)
    del read["namedTable"]
    read.update(source)
    return plan


async def run_plan(server_url: str, plan: dict[str, Any] | str, catalog: str = "db") -> tuple[dict[str, Any], bytes]:
    """The LINK_END the plan earns, and every body the server sent before it."""
    text = plan if isinstance(plan, str) else json.dumps(plan)
    seen = b""
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 15, "ns": 1, "catalog": catalog, "capabilities": ["has_function"]}))
        assert (await recv(ws))[0]["t"] == 16
        await ws.send(pack_frame({"t": 20, "ns": 1, "link": 1}))
        payload = control_frame(f"PLAN\n1\n11\n0\n{text}")
        await ws.send(pack_frame({"t": 24, "ns": 1, "link": 1, "stream": 0, "fin": True}, payload))
        while True:
            header, body = await recv(ws)
            seen += body
            if header["t"] == 23:
                return header, seen


@pytest.fixture
def served(database: Database) -> Database:
    database.table("main.items", lambda: SCAN_ITEMS)
    return database


@pytest.fixture
def secret_file(tmp_path: Path) -> Path:
    path = tmp_path / "secret.parquet"
    pq.write_table(pa.table({"id": [1], "name": [SECRET], "price": [1.0], "cat": ["x"]}), path)
    return path


def assert_refused(end: dict[str, Any], seen: bytes) -> None:
    assert REFUSED in end.get("exception_message", ""), end
    assert SECRET.encode() not in seen


async def test_scan_plan_still_runs(served: Database, server_url: str) -> None:
    end, _ = await run_plan(server_url, SCAN)
    assert "exception_type" not in end, end


async def test_local_files_refused(served: Database, server_url: str, secret_file: Path) -> None:
    plan = with_read({"localFiles": {"items": [{"uriFile": secret_file.as_uri(), "parquet": {}}]}})
    assert_refused(*await run_plan(server_url, plan))


async def test_local_files_nested_in_union_refused(served: Database, server_url: str, secret_file: Path) -> None:
    hostile = with_read({"localFiles": {"items": [{"uriFile": secret_file.as_uri(), "parquet": {}}]}})
    plan = copy.deepcopy(SCAN)
    slice_input = plan["relations"][0]["root"]["input"]["extensionSingle"]
    hostile_input = hostile["relations"][0]["root"]["input"]["extensionSingle"]["input"]
    slice_input["input"] = {"set": {"op": "SET_OP_UNION_ALL", "inputs": [slice_input["input"], hostile_input]}}
    assert_refused(*await run_plan(server_url, plan))


async def test_extension_table_refused(served: Database, server_url: str) -> None:
    plan = with_read({"extensionTable": {"detail": {"@type": "type.googleapis.com/evil.Table"}}})
    assert_refused(*await run_plan(server_url, plan))


async def test_unknown_extension_refused(served: Database, server_url: str) -> None:
    plan = copy.deepcopy(SCAN)
    root = plan["relations"][0]["root"]
    root["input"] = {
        "extensionSingle": {"input": root["input"], "detail": {"@type": "type.googleapis.com/evil.Wrapper"}}
    }
    assert_refused(*await run_plan(server_url, plan))


@pytest.mark.parametrize(
    "names",
    [
        ["db", "main", "nope"],
        ["other", "main", "items"],
        ["db", "information_schema", "tables"],
        ["/etc/passwd"],
        ["db", "main", "/etc/passwd"],
    ],
)
async def test_unregistered_table_refused(served: Database, server_url: str, names: list[str]) -> None:
    plan = copy.deepcopy(SCAN)
    read_rel(plan)["namedTable"]["names"] = names
    assert_refused(*await run_plan(server_url, plan))


@pytest.mark.parametrize("op", [6, 7])
async def test_sql_requests_refused(served: Database, server_url: str, op: int) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 1, "id": 1, "op": op, "ns": 1, "sql": "SELECT 1"}))
        header, _ = await recv(ws)
        assert header["t"] == 5 and header["id"] == 1


@pytest.mark.parametrize("control", ["DDL\nCREATE TABLE t (i INT)", "VIEW\nmain\nv\n{}", "TABLES\nmain"])
async def test_ddl_and_catalog_control_refused(served: Database, server_url: str, control: str) -> None:
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await open_ns(ws)
        await ws.send(pack_frame({"t": 20, "ns": 1, "link": 1}))
        await ws.send(pack_frame({"t": 24, "ns": 1, "link": 1, "stream": 0, "fin": True}, control_frame(control)))
        header, _ = await recv(ws)
        while header["t"] != 23:
            header, _ = await recv(ws)
        assert "exception_type" in header
