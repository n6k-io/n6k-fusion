"""`Server.session`: SQL from the host, run as a client with its context would run it. Planning and what is refused is
tested in Rust: `crates/host-sql`."""

import asyncio
import json
import sys
import threading
from collections.abc import Awaitable, Callable
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import n6k_fusion
import psycopg
import pyarrow as pa
import pytest
from helpers import HANGS_S, PG, PG_DATABASE, Told, run_within
from n6k_fusion import DuckDB, Event, PythonDatabase, Server
from providers import Provider, Row

ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y"), (3, "cy", 3.0, "x")]
ALL = {"select": True, "insert": True, "update": True, "delete": True}
READ = {"select": True}


Serving = Callable[..., Awaitable[Server]]


@pytest.fixture
def serving(make_server: Callable[..., Server]) -> Serving:
    async def serving(provider: n6k_fusion.Provider, verbs: dict[str, bool] = ALL, **options: Any) -> Server:
        server = make_server(**options)
        provider.set_grants({"main.items": verbs})
        server.add("d", provider)
        await server.wait_until_open()
        return server

    return serving


def python_database(name: str, table: pa.Table) -> PythonDatabase:
    database = PythonDatabase()
    database.table(name, lambda: table)
    return database


def rows_of(rows: n6k_fusion.Rows) -> list[tuple[Any, ...]]:
    return [tuple(row.values()) for row in rows.to_pylist()]


async def test_reads_and_writes(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        assert rows_of(await s.query("SELECT * FROM d.main.items ORDER BY id")) == ROWS
        # A database without transactions takes one write in each.
        assert await s.execute("INSERT INTO d.main.items VALUES (4, 'dee', 4.0, 'y')") == 1
        await s.commit()
        assert await s.execute("UPDATE d.main.items SET price = price + 10 WHERE cat = 'x'") == 2
        await s.commit()
        assert await s.execute("DELETE FROM d.main.items WHERE id = 2") == 1
        await s.commit()
    assert provider.stored() == [(1, "ann", 11.0, "x"), (3, "cy", 13.0, "x"), (4, "dee", 4.0, "y")]


async def test_dialect() -> None:
    last = "SELECT x FROM (VALUES (1), (NULL), (2)) t(x) ORDER BY x DESC LIMIT 1"
    async with Server().session() as s:
        assert rows_of(await s.query(last)) == [(2,)]
        assert rows_of(await s.query(last, dialect="duckdb")) == [(2,)]
        assert rows_of(await s.query(last, dialect="datafusion")) == [(None,)]
        for dialect, first in (("duckdb", 2), ("datafusion", None)):
            _, rows = await s.run(f"SELECT 1; {last}", dialect=dialect)  # type: ignore[arg-type]
            assert isinstance(rows, n6k_fusion.Rows) and rows_of(rows) == [(first,)]
        for ask in (s.query, s.execute, s.run):
            with pytest.raises(ValueError, match="mysql.* is not duckdb or datafusion"):
                await ask(last, dialect="mysql")  # type: ignore[arg-type]


async def test_functions_of_the_dialect() -> None:
    month = "SELECT to_char(DATE '2024-02-29', '%Y-%m') AS m"
    async with Server().session() as s:
        with pytest.raises(ValueError, match="Function with name to_char does not exist!"):
            await s.query(month)
        assert rows_of(await s.query(month, dialect="datafusion")) == [("2024-02",)]


async def test_lists(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS), READ)
    items = "d.main.items"
    async with server.session() as s:
        for sql, expected in [
            (f"SELECT id FROM {items} WHERE list_contains(['ann', 'it''s'], name)", [(1,)]),
            (f"SELECT id, ['a, b', NULL] AS l FROM {items} WHERE id = 1", [(1, ["a, b", None])]),
            (f"SELECT (['jan', 'feb', 'mar'])[id] AS m FROM {items} WHERE id = 2", [("feb",)]),
        ]:
            assert rows_of(await s.query(sql)) == expected, sql


async def test_a_filter_over_a_window(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS), READ)
    over = "FILTER (cat = 'x') OVER (ORDER BY id)"
    async with server.session() as s:
        rows = await s.query(f"SELECT id, count(*) {over} AS n, sum(price) {over} AS p FROM d.main.items ORDER BY id")
        assert rows_of(rows) == [(1, 1, 1.0), (2, 1, 1.0), (3, 2, 4.0)]


async def test_columns_of_any_case(make_server: Callable[..., Server]) -> None:
    held = pa.table({"Id": [1, 2], "Full Name": ["ann", "bob"], "age": [30, 40]})
    got: list[dict[str, object]] = []
    database = PythonDatabase()
    database.table("t", lambda: held, primary_keys=["Id"], on_update=lambda rows, _: got.extend(rows.to_pylist()))
    database.set_grants({"main.t": {"select": True, "update": True}})
    server = make_server()
    server.add("d", database)
    await server.wait_until_open()
    async with server.session() as s:
        for sql, expected in [
            (
                'SELECT id, t.ID AS x, "full name", AGE FROM t WHERE iD = 2',
                {"Id": 2, "x": 2, "Full Name": "bob", "age": 40},
            ),
            ("SELECT max(id) AS Top FROM t", {"Top": 2}),
            ("SELECT Id AS id FROM t ORDER BY ID LIMIT 1", {"id": 1}),
            ("SELECT * FROM (SELECT id FROM t) u WHERE ID = 1", {"Id": 1}),
        ]:
            assert (await s.query(sql)).to_pylist() == [expected], sql
        assert await s.execute("UPDATE t SET AGE = 31 WHERE id = 1") == 1
        await s.commit()
        assert [(row["Id"], row["age"]) for row in got] == [(1, 31)]
        with pytest.raises(ValueError, match="No field named id"):
            await s.query("SELECT id FROM t", dialect="datafusion")


async def test_text_is_read_however_it_is_held() -> None:
    async with Server().session() as s:
        assert (await s.query("SELECT md5('a') AS m")).to_pylist() == [{"m": "0cc175b9c0f1b6a831c399e269772661"}]
        joined = await s.query("SELECT string_agg(c, ',') AS s FROM (VALUES ('a'), ('b')) t(c)")
        assert joined.to_pydict() == {"s": ["a,b"]}
        assert pa.table(joined).to_pydict() == {"s": ["a,b"]}


async def test_a_null_of_no_type(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS), READ)
    items = "d.main.items"
    async with server.session() as s:
        for sql, expected in [
            (f"SELECT id, NULL AS x FROM {items} ORDER BY id", [(1, None), (2, None), (3, None)]),
            (f"SELECT count(*), NULL FROM {items}", [(3, None)]),
            (f"SELECT coalesce(NULL, NULL), CASE WHEN id = 1 THEN NULL END FROM {items} WHERE id = 1", [(None, None)]),
            (f"SELECT id + NULL FROM {items} WHERE id = 1", [(None,)]),
            (f"SELECT id FROM {items} WHERE id = 1 UNION ALL SELECT NULL FROM {items} WHERE id = 2", [(1,), (None,)]),
            (f"SELECT x FROM (SELECT id, NULL AS x FROM {items}) t WHERE x IS NULL AND id = 1", [(None,)]),
        ]:
            assert rows_of(await s.query(sql)) == expected, sql


async def test_functions(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS), READ)
    month = "date_trunc('month', CAST('2024-01-30' AS TIMESTAMP))"
    async with server.session() as s:
        for sql, expected in [
            (f"SELECT DISTINCT CAST({month} AS DATE) AS m FROM d.main.items WHERE id < 3", [(date(2024, 1, 1),)]),
            (f"SELECT count(*) AS n FROM d.main.items WHERE {month} < CAST('2024-01-02' AS TIMESTAMP)", [(3,)]),
            (
                "SELECT sqrt(price + 1) AS r, name || cat AS s, id % 2 AS odd FROM d.main.items WHERE id = 3",
                [(2.0, "cyx", 1)],
            ),
        ]:
            assert rows_of(await s.query(sql)) == expected, sql


async def test_answers_as_duckdb_does(serving: Serving, provider: Provider) -> None:
    held: list[Row] = [(1, "ann", 1.5, "x"), (2, "Bob", None, "y"), (3, "cy", 4.0, "x")]
    server = await serving(provider.make(held), READ)
    items = "d.main.items"
    shifted = f"(SELECT id + 2 AS id, cat AS m FROM {items}) b"
    numbers = f"(SELECT unnest(generate_series(2, (SELECT max(id) FROM {items}))) AS n) s"
    async with server.session() as s:
        for sql, expected in [
            (f"SELECT median(id) AS a, median(price) AS b FROM {items}", [(2.0, 2.75)]),
            (f"SELECT stddev(id) AS a, stddev_pop(price) AS b FROM {items}", [(1.0, 1.25)]),
            (f"SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY price) AS a FROM {items}", [(2.75,)]),
            (
                f"SELECT least(price, id) AS a, greatest(id, 2) AS b FROM {items} ORDER BY id",
                [(1.0, 2), (2.0, 2), (3.0, 3)],
            ),
            (f"SELECT id FROM {items} WHERE name ILIKE 'bO%'", [(2,)]),
            (f"SELECT id FROM {items} WHERE name LIKE 'b%'", []),
            (f"SELECT id FROM {items} WHERE name NOT ILIKE 'A%' ORDER BY id", [(2,), (3,)]),
            (
                f"SELECT id, name, m FROM {items} FULL JOIN {shifted} USING (id) ORDER BY id",
                [(1, "ann", None), (2, "Bob", None), (3, "cy", "x"), (4, None, "y"), (5, None, "x")],
            ),
            (
                f"SELECT n, name FROM {numbers} JOIN {items} i ON i.id = s.n ORDER BY n",
                [(2, "Bob"), (3, "cy")],
            ),
        ]:
            assert rows_of(await s.query(sql)) == expected, sql
        twice = pa.table(await s.query(f"SELECT id, id, price AS id FROM {items} WHERE id = 1"))
    assert (twice.column_names, [column.to_pylist() for column in twice.columns]) == (["id"] * 3, [[1], [1], [1.5]])


async def test_rows_read_as_arrow(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        table = pa.table(await s.query("SELECT id, name FROM d.main.items WHERE id = 1"))
    assert table.to_pylist() == [{"id": 1, "name": "ann"}]


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_writes_wait_for_commit(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        await s.execute("DELETE FROM d.main.items WHERE id = 1")
        await s.execute("UPDATE d.main.items SET name = 'q' WHERE id = 2")
        assert rows_of(await s.query("SELECT id, name FROM d.main.items ORDER BY id")) == [(2, "q"), (3, "cy")]
        assert provider.stored() == ROWS
        await s.rollback()
        assert provider.stored() == ROWS
        await s.execute("DELETE FROM d.main.items WHERE id = 1")
        await s.commit()
    assert provider.stored() == ROWS[1:]


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_leaving_without_commit_rolls_back(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        await s.execute("DELETE FROM d.main.items")
    assert provider.stored() == ROWS


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_an_error_while_running_rolls_back(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        await s.execute("DELETE FROM d.main.items WHERE id = 1")
        with pytest.raises(ValueError):
            await s.execute("INSERT INTO d.main.items VALUES (2, 'again', 1.0, 'x')")
        with pytest.raises(ValueError, match="rolled back"):
            await s.query("SELECT * FROM d.main.items")
        await s.rollback()
        assert len(await s.query("SELECT * FROM d.main.items")) == 3
    assert provider.stored() == ROWS


async def test_autocommit(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session(autocommit=True) as s, server.session() as other:
        assert await s.execute("INSERT INTO d.main.items VALUES (4, 'dee', 4.0, 'y')") == 1
        assert rows_of(await other.query("SELECT id FROM d.main.items WHERE id = 4")) == [(4,)]
        with pytest.raises(PermissionError):
            await s.query("SELECT * FROM d.main.nothing")
        assert await s.run("DELETE FROM d.main.items WHERE id = 1; DELETE FROM d.main.items WHERE id = 2") == [1, 1]
        await s.commit()
        await s.rollback()
    assert provider.stored() == [(3, "cy", 3.0, "x"), (4, "dee", 4.0, "y")]


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_begin_with_autocommit(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session(autocommit=True) as s:
        await s.run("BEGIN; DELETE FROM d.main.items WHERE id = 1")
        assert provider.stored() == ROWS
        with pytest.raises(ValueError):
            await s.execute("INSERT INTO d.main.items VALUES (2, 'again', 1.0, 'x')")
        with pytest.raises(ValueError, match="rolled back"):
            await s.query("SELECT * FROM d.main.items")
        await s.run("ROLLBACK; BEGIN; DELETE FROM d.main.items WHERE id = 2; COMMIT")
        assert provider.stored() == [ROWS[0], ROWS[2]]
        await s.run("BEGIN; DELETE FROM d.main.items")
    assert provider.stored() == [ROWS[0], ROWS[2]]


def captured(name: str) -> str:
    """What a DuckDB client sent, of ``db.main.items``."""
    return (Path(__file__).parent / "fixtures" / "plans" / f"{name}.json").read_text()


async def test_a_clients_plan(make_server: Callable[..., Server], provider: Provider) -> None:
    told = Told[Event]()
    server = make_server(on_event=told)
    database = provider.make(ROWS)
    database.set_grants({"main.items": ALL})
    server.add("db", database)
    await server.wait_until_open()
    async with server.session() as s:
        [rows] = await s.run_plan(captured("scan"))
        assert isinstance(rows, n6k_fusion.Rows) and sorted(rows_of(rows)) == ROWS
        assert await s.run_plan(captured("update")) == [1]
        await s.commit()
        assert provider.stored() == [ROWS[0], (2, "bob", 3.0, "y"), ROWS[2]]
        with pytest.raises(ValueError, match="waits for rows"):
            await s.run_plan(captured("insert"))
        with pytest.raises(ValueError, match="rolled back"):
            await s.query("SELECT 1")
    for verb, rows_told in (("select", 3), ("update", 1)):
        event = await asyncio.to_thread(told.next, kind="statement", verb=verb)
        assert (event.tables, event.rows) == (["db.main.items"], rows_told)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id, price * 2.3636507977497114e0 AS p FROM d.main.items WHERE cat = 'x' ORDER BY id",
        "SELECT cat, count(*) AS n FROM d.main.items GROUP BY cat ORDER BY cat",
        "INSERT INTO d.main.items VALUES (4, 'dee', 2.3636507977497114, 'y')",
        "INSERT INTO d.main.items SELECT id + 10, name, price, cat FROM d.main.items WHERE cat = 'x'",
        "UPDATE d.main.items SET price = price + 10 WHERE cat = 'x'",
        "DELETE FROM d.main.items WHERE id = 2",
    ],
)
async def test_what_is_compiled_runs_as_its_sql(serving: Serving, provider: Provider, sql: str) -> None:
    gave = []
    ran: n6k_fusion.Rows | int | None
    for by_plan in (False, True):
        server = await serving(provider.make(ROWS))
        async with server.session(autocommit=True) as s:
            if by_plan:
                plan = await s.compile(sql)
                assert provider.stored() == ROWS
                [ran] = await s.run_plan(plan)
            else:
                [ran] = await s.run(sql)
        gave.append((rows_of(ran) if isinstance(ran, n6k_fusion.Rows) else ran, provider.stored()))
    assert gave[0] == gave[1]


async def test_what_has_no_plan(serving: Serving) -> None:
    server = await serving(python_database("main.items", pa.table({"id": [1]})), READ)
    async with server.session() as s:
        for sql in ("SELECT * FROM information_schema.tables", "SELECT * FROM range(3)"):
            with pytest.raises(NotImplementedError, match="makes no plan of"):
                await s.compile(sql)
        with pytest.raises(PermissionError):
            await s.compile("SELECT * FROM d.main.nothing")
        assert len(await s.query("SELECT * FROM d.main.items")) == 1


async def test_a_plan_as_deep_as_may_be(serving: Serving) -> None:
    server = await serving(python_database("main.items", pa.table({"id": [1]})), READ)
    number = {"i64": {"nullability": "NULLABILITY_NULLABLE"}}
    for deep, error in ((900, None), (1100, "deeper than 1000")):
        value: dict[str, Any] = {"literal": {"i64": "1"}}
        for _ in range(deep):
            value = {"cast": {"type": number, "input": value}}
        schema = {"names": ["n"], "struct": {"types": [number], "nullability": "NULLABILITY_REQUIRED"}}
        read = {"read": {"baseSchema": schema, "virtualTable": {"expressions": [{"fields": [value]}]}}}
        sliced = {"detail": {"@type": "type.googleapis.com/crossing.Slice", "id": 0}, "input": read}
        root = {"names": ["n"], "input": {"extensionSingle": sliced}}
        limit = sys.getrecursionlimit()
        sys.setrecursionlimit(20_000)
        try:
            plan = json.dumps({"relations": [{"root": root}]})
        finally:
            sys.setrecursionlimit(limit)
        async with server.session() as s:
            if error is None:
                [rows] = await s.run_plan(plan)
                assert isinstance(rows, n6k_fusion.Rows) and rows_of(rows) == [(1,)]
            else:
                with pytest.raises(ValueError, match=error):
                    await s.run_plan(plan)


async def test_what_is_refused(serving: Serving) -> None:
    server = await serving(python_database("main.items", pa.table({"id": [1]})), READ)
    async with server.session() as s:
        with pytest.raises(PermissionError):
            await s.query("SELECT * FROM d.main.nothing")
        with pytest.raises(ValueError, match="execute"):
            await s.query("DELETE FROM d.main.items")
        with pytest.raises(ValueError, match="query"):
            await s.execute("SELECT 1")
        # Refused before it ran: the transaction goes on.
        assert len(await s.query("SELECT * FROM d.main.items")) == 1


async def test_context_is_what_grants_and_callbacks_read() -> None:
    seen: list[dict[str, object]] = []

    held = pa.table({"id": [1, 2], "owner": ["ann", "bob"]})

    def items() -> pa.Table:
        seen.append(n6k_fusion.context())
        return held

    database = PythonDatabase()
    database.table("main.items", items, returns=held.schema, cache=False)
    server = Server()
    database.set_grants({"main.items": {"select": "owner = $sub"}})
    server.add("d", database)
    server.add("other", python_database("main.t", pa.table({"a": [1]})), include="$sub = 'bob'")
    await server.wait_until_open()
    async with server.session({"sub": "ann"}) as s:
        assert rows_of(await s.query("SELECT id FROM d.main.items")) == [(1,)]
        with pytest.raises(PermissionError):
            await s.query("SELECT * FROM other.main.t")
    assert seen == [{"sub": "ann"}]
    with pytest.raises(ValueError, match="context value"):
        server.session({"sub": object()})


async def test_events_are_told(serving: Serving) -> None:
    told = Told[Event]()
    server = await serving(python_database("main.items", pa.table({"id": [1, 2]})), READ, on_event=told)
    async with server.session({"sub": "ann"}) as s:
        await s.query("SELECT * FROM d.main.items")
    statement = await asyncio.to_thread(told.next, kind="statement")
    assert (statement.verb, statement.tables, statement.rows) == ("select", ["d.main.items"], 2)
    assert statement.context == {"sub": "ann"}


async def test_memory_limit_holds(serving: Serving) -> None:
    big = pa.table({"id": list(range(200_000)), "name": ["x" * 100] * 200_000})
    server = await serving(python_database("main.items", big), READ, client_memory_limit=1 << 20)
    async with server.session() as s:
        with pytest.raises(n6k_fusion.OutOfMemory, match="memory"):
            await s.query("SELECT * FROM d.main.items")


@pytest.mark.parametrize("sql", ["SELEC 1", "SELECT nope FROM d.main.items", "SELECT 1 // 0"])
async def test_wrong_sql_is_a_plain_value_error(serving: Serving, sql: str) -> None:
    server = await serving(python_database("main.items", pa.table({"id": [1]})), READ)
    async with server.session() as s:
        with pytest.raises(ValueError) as raised:
            await s.query(sql)
    assert raised.type is ValueError


async def test_cancel_rolls_back() -> None:
    told = Told[Event]()
    started, release = threading.Event(), threading.Event()

    def slow() -> dict[str, list[int]]:
        started.set()
        release.wait(HANGS_S)
        return {"id": [1]}

    database = python_database("main.items", pa.table({"id": [1, 2]}))
    database.table("main.slow", slow, returns={"id": int})
    database.set_grants({"main.slow": READ, "main.items": READ})
    server = Server(on_event=told)
    server.add("d", database)
    await server.wait_until_open()
    try:
        async with server.session() as s:
            reading = asyncio.ensure_future(s.query("SELECT id FROM d.main.slow"))
            assert await asyncio.to_thread(started.wait, HANGS_S)
            reading.cancel()
            with pytest.raises(asyncio.CancelledError):
                await reading
            with pytest.raises(ValueError, match="rolled back"):
                await s.query("SELECT id FROM d.main.items WHERE id = 1")
            await s.rollback()
            assert len(await s.query("SELECT id FROM d.main.items WHERE id = 1")) == 1
        statement = await asyncio.to_thread(told.next, kind="statement", tables=["d.main.slow"])
    finally:
        release.set()
    assert statement.outcome == "cancelled"


def pg_connection(autocommit: bool = False) -> psycopg.Connection:
    return psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=autocommit)


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_a_connection_lost_during_commit(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    with pg_connection(autocommit=True) as admin:
        admin.execute("""
            CREATE OR REPLACE FUNCTION main.dies() RETURNS trigger LANGUAGE plpgsql AS
                $$ BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NULL; END $$;
            CREATE CONSTRAINT TRIGGER at_commit AFTER DELETE ON main.items
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION main.dies();
        """)
    async with server.session() as s:
        await s.execute("DELETE FROM d.main.items WHERE id = 1")
        with pytest.raises(n6k_fusion.Unavailable, match="lost during COMMIT.*may or may not be saved"):
            await s.commit()


def test_a_client_sums_integers_past_bigint(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    big = 2**63 - 2
    provided = python_database("main.items", pa.table({"id": [big, big - 1, 3]}))
    provided.set_grants({"main.items": READ})
    server.add("d", provided)
    client.execute(f"ATTACH 'n6k://{server_url}' AS d (TYPE n6k, catalog 'd')")
    assert run_within(client, "SELECT sum(id) FROM d.main.items") == [(2 * big + 2,)]


async def test_server_sql_runs_datafusion_functions(serving: Serving) -> None:
    server = await serving(python_database("main.items", pa.table({"id": [1, 2, 3], "x": [4.0, 0.0, 9.0]})), READ)
    async with server.session() as s:
        assert rows_of(await s.query("SELECT sum(id) FROM d.main.items")) == [(6,)]
        assert rows_of(
            await s.query("SELECT power(x, 2.0), iszero(x) FROM d.main.items WHERE id = 2", dialect="datafusion")
        ) == [(0.0, True)]


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_a_call_postgres_lacks_runs_on_the_server(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        assert rows_of(
            await s.query("SELECT id, iszero(price - 1.0) FROM d.main.items ORDER BY id", dialect="datafusion")
        ) == [
            (1, True),
            (2, False),
            (3, False),
        ]


async def test_a_call_duckdb_lacks_runs_on_the_server(tmp_path: Path) -> None:
    boot = tmp_path / "boot.sql"
    boot.write_text("CREATE TABLE main.items AS SELECT range AS id, CAST(range AS DOUBLE) AS price FROM range(3);")
    server = Server()
    server.add("d", DuckDB(sql=boot).provider(grants={"main.items": READ}))
    await server.wait_until_open()
    async with server.session() as s:
        assert rows_of(
            await s.query("SELECT id, iszero(price) FROM d.main.items ORDER BY id", dialect="datafusion")
        ) == [
            (0, True),
            (1, False),
            (2, False),
        ]


# The grant hides the first; each condition fails on it alone.
HELD: list[Row] = [(1, "HIDDEN", 1.0, "x"), (2, "5", 2.0, "y"), (3, "7", 3.0, "y")]
FAILING_ON_THE_HIDDEN = {
    "CAST(name AS BIGINT) = 5": [(2,)],
    # 30! overflows; 20! and 10! do not.
    "factorial(CAST(40 - 10 * price AS INTEGER)) > 0": [(2,), (3,)],
}


@pytest.mark.parametrize("condition", FAILING_ON_THE_HIDDEN)
async def test_a_call_never_sees_a_hidden_row(serving: Serving, provider: Provider, condition: str) -> None:
    server = await serving(provider.make(HELD), {**READ, "select": "cat = 'y'"})
    async with server.session() as s:
        found = await s.query(f"SELECT id FROM d.main.items WHERE {condition} ORDER BY id")
    assert rows_of(found) == FAILING_ON_THE_HIDDEN[condition]


@pytest.mark.parametrize("condition", FAILING_ON_THE_HIDDEN)
async def test_a_call_never_sees_a_hidden_row_in_duckdb(tmp_path: Path, condition: str) -> None:
    boot = tmp_path / "boot.sql"
    boot.write_text(
        "CREATE TABLE main.items (id BIGINT, name VARCHAR, price DOUBLE, cat VARCHAR);"
        "INSERT INTO main.items VALUES (1, 'HIDDEN', 1.0, 'x'), (2, '5', 2.0, 'y'), (3, '7', 3.0, 'y');"
    )
    server = Server()
    server.add("d", DuckDB(sql=boot).provider(grants={"main.items": {"select": "cat = 'y'"}}))
    await server.wait_until_open()
    async with server.session() as s:
        found = await s.query(f"SELECT id FROM d.main.items WHERE {condition} ORDER BY id")
    assert rows_of(found) == FAILING_ON_THE_HIDDEN[condition]


@pytest.mark.parametrize("condition", FAILING_ON_THE_HIDDEN)
def test_a_client_call_never_sees_a_hidden_row(
    provider: Provider, server: Server, server_url: str, client: duckdb.DuckDBPyConnection, condition: str
) -> None:
    provided = provider.make(HELD)
    provided.set_grants({"main.items": {"select": "cat = 'y'"}})
    server.add("d", provided)
    client.execute(f"ATTACH 'n6k://{server_url}' AS d (TYPE n6k, catalog 'd')")
    found = run_within(client, f"SELECT id FROM d.main.items WHERE {condition} ORDER BY id")
    assert found == FAILING_ON_THE_HIDDEN[condition]


@pytest.mark.parametrize("provider", ["functions"], indirect=True)
@pytest.mark.parametrize("condition", FAILING_ON_THE_HIDDEN)
async def test_each_condition_fails_on_the_hidden_row(serving: Serving, provider: Provider, condition: str) -> None:
    server = await serving(provider.make(HELD), READ)
    async with server.session() as s:
        with pytest.raises(ValueError):
            await s.query(f"SELECT id FROM d.main.items WHERE {condition}")


async def test_run_gives_each_statement_its_result(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        ran = await s.run(
            "BEGIN; SELECT id FROM d.main.items WHERE id = 1; DELETE FROM d.main.items WHERE id = 2; COMMIT"
        )
        assert ran[0] is None
        assert isinstance(ran[1], n6k_fusion.Rows)
        assert rows_of(ran[1]) == [(1,)]
        assert ran[2:] == [1, None]
    assert provider.stored() == [ROWS[0], ROWS[2]]


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_run_rolls_back_where_told(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        await s.run("DELETE FROM d.main.items WHERE id = 1; ROLLBACK; DELETE FROM d.main.items WHERE id = 2; COMMIT")
    assert provider.stored() == [ROWS[0], ROWS[2]]


@pytest.mark.parametrize("provider", ["postgres"], indirect=True)
async def test_run_keeps_what_was_committed_before_an_error(serving: Serving, provider: Provider) -> None:
    server = await serving(provider.make(ROWS))
    async with server.session() as s:
        with pytest.raises(PermissionError):
            await s.run(
                "DELETE FROM d.main.items WHERE id = 1; COMMIT; DELETE FROM d.main.items; SELECT * FROM d.main.nothing"
            )
        with pytest.raises(ValueError, match="rolled back"):
            await s.run("SELECT 1")
        await s.run("ROLLBACK")
    assert provider.stored() == ROWS[1:]
