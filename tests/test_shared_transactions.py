"""`txn` on `LINK_OPEN`: links of one client transaction share its Postgres transaction. Spoken frame by frame,
so that each link's part is exact."""

import copy
import json
import struct
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import msgpack
import psycopg
import pyarrow as pa
import pytest
import websockets
from n6k_protocol import pack_frame

from n6k_fusion import Database, Server

from test_postgres import pg_tables, postgres  # noqa: F401  (pg_tables is a fixture)
from test_postgres_transactions import GRANTS as READS
from test_postgres_transactions import admin, in_transaction, settles  # noqa: F401  (admin is a fixture)
from test_security import SCAN, read_rel
from test_wire import control_frame, hello, recv

DB, PG_NS = 1, 2
PLANS = Path(__file__).parent / "fixtures" / "plans"
GRANTS = {**READS, "public__users": {"select": True, "insert": True}}


def users_plan() -> str:
    """Every row of pg.public.users."""
    plan = copy.deepcopy(SCAN)
    read = read_rel(plan)
    read["namedTable"]["names"] = ["pg", "public", "users"]
    read["baseSchema"]["names"] = ["id", "name", "tenant"]
    i64, text = read["baseSchema"]["struct"]["types"][:2]
    read["baseSchema"]["struct"]["types"] = [i64, text, i64]
    del read["projection"]
    root = plan["relations"][0]["root"]
    root["input"]["extensionSingle"]["input"] = {"read": read}
    root["names"] = ["c0", "c1", "c2"]
    return json.dumps(plan)


def frame_with(header: dict[str, Any]) -> bytes:
    """`pack_frame`, whose schema may predate `txn`."""
    packed = msgpack.packb(header, use_bin_type=True)
    assert isinstance(packed, bytes)
    return packed


def insert_plan(table: str, catalog: str = "") -> str:
    """INSERT INTO pg.public.<table>, its row sent on the first seam."""
    plan = json.loads((PLANS / "insert.json").read_text())
    write = plan["relations"][0]["root"]["input"]["extensionSingle"]["input"]["extensionSingle"]
    columns = ["id", "name", "tenant"]
    write["detail"].update(catalog=catalog, schema="public", table=table, targetColumns=columns, setColumns=columns, sourceWidth=3)
    i64, text = write["input"]["extensionLeaf"]["detail"]["types"][:2]
    write["input"]["extensionLeaf"]["detail"]["types"] = [i64, text, i64]
    return json.dumps(plan)


class Client:
    """One socket with `db` and `pg` open, each on its own ns."""

    def __init__(self, ws: Any) -> None:
        self.ws = ws
        self.links = 0

    async def link(self, ns: int, txn: str | None) -> tuple[int, int]:
        self.links += 1
        frame: dict[str, Any] = {"t": 20, "ns": ns, "link": self.links}
        await self.ws.send(frame_with(frame if txn is None else {**frame, "txn": txn}))
        return ns, self.links

    async def control(self, link: tuple[int, int], text: str) -> None:
        header = {"t": 24, "ns": link[0], "link": link[1], "stream": 0, "fin": True}
        await self.ws.send(pack_frame(header, control_frame(text)))

    async def reply(self, link: tuple[int, int]) -> tuple[int, str | None]:
        """The rows `link` sends until its statement or transaction is over, and any error."""
        rows = 0
        while True:
            header, body = await recv(self.ws)
            assert (header["ns"], header["link"]) == link, header
            if header["t"] == 23:
                return rows, header.get("exception_message")
            if header["t"] == 24:
                [length] = struct.unpack("<I", body[:4])
                text, arrow = body[4 : 4 + length].decode(), body[4 + length :]
                if header["stream"] == 0:
                    return rows, None if text == "DONE" else text
                rows += pa.ipc.open_stream(arrow).read_all().num_rows if arrow else 0

    async def users(self, link: tuple[int, int], ends: bool = False) -> tuple[int, str | None]:
        await self.control(link, f"PLAN\n{int(ends)}\n1\n0\n{users_plan()}")
        return await self.reply(link)

    async def insert_user(self, link: tuple[int, int], ends: bool = False, table: str = "users", catalog: str = "") -> str | None:
        rows = pa.record_batch([pa.array([4], pa.int64()), pa.array(["dee"]), pa.array([1], pa.int64())], names=["c0", "c1", "c2"])
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, rows.schema) as writer:
            writer.write_batch(rows)
        await self.control(link, f"PLAN\n{int(ends)}\n1\n0\n{insert_plan(table, catalog)}")
        at: dict[str, Any] = {"ns": link[0], "link": link[1], "stream": 1 + (1 << 16)}
        await self.ws.send(pack_frame({"t": 24, **at, "fin": True}, control_frame("0 0 0 0") + sink.getvalue().to_pybytes()))
        await self.ws.send(pack_frame({"t": 25, **at}))
        return (await self.reply(link))[1]

    async def end(self, link: tuple[int, int], verb: str) -> str | None:
        await self.control(link, verb)
        _, error = await self.reply(link)
        if error is None:
            while (await recv(self.ws))[0]["t"] != 23:
                pass
        return error


@pytest.fixture
async def client(admin: psycopg.Connection, server: Server, database: Database, server_url: str) -> AsyncIterator[Client]:
    server.add("pg", postgres(**GRANTS))
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        for ns, catalog in ((DB, "db"), (PG_NS, "pg")):
            await ws.send(pack_frame({"t": 15, "ns": ns, "catalog": catalog, "capabilities": ["catalog_plans"]}))
            assert (await recv(ws))[0]["t"] == 16
        yield Client(ws)


def add_user(admin: psycopg.Connection) -> None:
    admin.execute("INSERT INTO public.users VALUES (4, 'dee', 1)")


async def test_links_of_one_transaction_share_a_snapshot(client: Client, admin: psycopg.Connection) -> None:
    on_pg, on_db = await client.link(PG_NS, "a"), await client.link(DB, "a")
    assert await client.users(on_pg) == (3, None)
    add_user(admin)
    assert await client.users(on_db) == (3, None)
    assert in_transaction(admin) == 1
    assert await client.end(on_db, "COMMIT") is None
    assert await client.end(on_pg, "COMMIT") is None
    assert settles(admin)


async def test_other_transactions_on_the_socket_are_apart(client: Client, admin: psycopg.Connection) -> None:
    first = await client.link(PG_NS, "a")
    assert await client.users(first) == (3, None)
    add_user(admin)
    for txn in ("b", None):
        assert await client.users(await client.link(DB, txn)) == (4, None)
    assert await client.users(first) == (3, None)
    assert in_transaction(admin) == 3


async def test_same_id_on_another_socket_is_apart(client: Client, admin: psycopg.Connection, server_url: str) -> None:
    assert await client.users(await client.link(PG_NS, "a")) == (3, None)
    add_user(admin)
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 15, "ns": PG_NS, "catalog": "pg", "capabilities": []}))
        assert (await recv(ws))[0]["t"] == 16
        other = Client(ws)
        assert await other.users(await other.link(PG_NS, "a")) == (4, None)


async def test_rollback_on_one_link_ends_it_for_all(client: Client, admin: psycopg.Connection) -> None:
    on_pg, on_db = await client.link(PG_NS, "a"), await client.link(DB, "a")
    await client.users(on_pg)
    await client.users(on_db)
    assert await client.end(on_db, "ROLLBACK") is None
    assert settles(admin)
    error = await client.end(on_pg, "COMMIT")
    assert error and "rolled back" in error


async def test_statement_after_the_rollback_is_refused(client: Client, admin: psycopg.Connection) -> None:
    on_pg, on_db = await client.link(PG_NS, "a"), await client.link(DB, "a")
    await client.users(on_pg)
    await client.ws.send(pack_frame({"t": 21, "ns": PG_NS, "link": on_pg[1]}))
    assert (await client.reply(on_pg))[1] == "cancelled"
    assert settles(admin)
    rows, error = await client.users(on_db)
    assert rows == 0 and error and "rolled back" in error


async def test_closing_one_link_unfinished_rolls_back(client: Client, admin: psycopg.Connection) -> None:
    on_pg, on_db = await client.link(PG_NS, "a"), await client.link(DB, "a")
    await client.users(on_pg)
    await client.users(on_db)
    await client.ws.send(pack_frame({"t": 22, "ns": PG_NS, "link": on_pg[1]}))
    assert settles(admin)


async def test_single_statement_does_not_end_the_others(client: Client, admin: psycopg.Connection) -> None:
    """A link whose only statement ends it, as an autocommit write's reads may be."""
    on_pg, on_db = await client.link(PG_NS, "a"), await client.link(DB, "a")
    assert await client.users(on_pg) == (3, None)
    add_user(admin)
    assert await client.users(on_db, ends=True) == (3, None)
    assert in_transaction(admin) == 1
    assert await client.users(on_pg) == (3, None)
    assert await client.end(on_pg, "COMMIT") is None
    assert settles(admin)


async def test_last_statement_can_commit(client: Client, admin: psycopg.Connection) -> None:
    link = await client.link(PG_NS, "a")
    assert await client.users(link) == (3, None)
    assert await client.users(link, ends=True) == (3, None)
    assert settles(admin)


def users(admin: psycopg.Connection) -> int:
    [count] = admin.execute("SELECT count(*) FROM public.users").fetchone() or (None,)
    assert isinstance(count, int)
    return count


async def test_insert_is_seen_by_the_other_link(client: Client, admin: psycopg.Connection) -> None:
    on_pg, on_db = await client.link(PG_NS, "a"), await client.link(DB, "a")
    assert await client.insert_user(on_pg) is None
    assert await client.users(on_db) == (4, None)
    assert await client.users(await client.link(DB, "b")) == (3, None)
    assert users(admin) == 3
    assert await client.end(on_pg, "COMMIT") is None
    assert users(admin) == 4


async def test_rollback_on_the_other_link_undoes_an_insert(client: Client, admin: psycopg.Connection) -> None:
    on_pg, on_db = await client.link(PG_NS, "a"), await client.link(DB, "a")
    assert await client.insert_user(on_pg) is None
    assert await client.end(on_db, "ROLLBACK") is None
    assert await client.end(on_pg, "COMMIT")
    assert settles(admin) and users(admin) == 3


@pytest.mark.parametrize("txn", ["a", None])
async def test_insert_that_ends_its_transaction_commits(client: Client, admin: psycopg.Connection, txn: str | None) -> None:
    assert await client.insert_user(await client.link(PG_NS, txn), ends=True) is None
    assert settles(admin) and users(admin) == 4


@pytest.mark.parametrize(
    ("table", "refusal"), [("readable", "does not take inserts"), ("secret", "no table"), ("nope", "no table")]
)
async def test_ungranted_insert_is_refused_by_the_server(
    admin: psycopg.Connection, server: Server, server_url: str, table: str, refusal: str
) -> None:
    """The client reads the grants and would not send it."""
    admin.execute("DROP TABLE IF EXISTS public.readable; CREATE TABLE public.readable (LIKE public.users)")
    server.add("pg", postgres(public__readable={"select": True}))
    async with websockets.connect(f"ws://{server_url}/ws") as ws:
        await hello(ws)
        await ws.send(pack_frame({"t": 15, "ns": PG_NS, "catalog": "pg", "capabilities": []}))
        assert (await recv(ws))[0]["t"] == 16
        client = Client(ws)
        error = await client.insert_user(await client.link(PG_NS, "a"), table=table)
    assert error and refusal in error
    for name in ("readable", "secret"):
        assert admin.execute(f"SELECT count(*) FROM public.{name} WHERE id = 4".encode()).fetchone() == (0,)
