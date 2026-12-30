"""What a remote n6k server serves, served again: reads and RPCs. Against this server, and DuckDB's."""

from collections.abc import Callable
from typing import Any

import duckdb
import pyarrow as pa
import pytest
from helpers import EVERYTHING, Told, connect, run_within
from n6k_fusion import Event, N6kRemote, PythonDatabase, Server
from n6k_remotes import NO_CONSTANTS, TYPES, OfDuckDB, as_served, functions, nan_comparable

QUERIES = [
    "SELECT * FROM d.items ORDER BY id",
    "SELECT name FROM d.items WHERE id > 1 AND cat = 'y' ORDER BY id",
    "SELECT name FROM d.items WHERE name = 'Eve''s \\ \"x\"'",
    "SELECT id FROM d.items WHERE cat IS NULL OR name IS NOT NULL ORDER BY id DESC",
    "SELECT id FROM d.items WHERE name LIKE '%e%' ORDER BY id",
    "SELECT id FROM d.items WHERE price = 'inf'::DOUBLE",
    "SELECT id FROM d.items WHERE price = 'nan'::DOUBLE",
    "SELECT id FROM d.items WHERE price > 1 ORDER BY id",
    "SELECT id, price FROM d.items ORDER BY price DESC NULLS LAST, id LIMIT 2 OFFSET 1",
    "SELECT id FROM d.items ORDER BY id LIMIT 2",
    "SELECT count(*) FROM d.items",
    "SELECT count(*), count(name), min(id), max(name) FROM d.items",
    "SELECT cat, count(*), min(price) FROM d.items GROUP BY cat ORDER BY cat",
    "SELECT DISTINCT cat FROM d.items ORDER BY cat",
    "SELECT count(DISTINCT cat) FROM d.items",
    "SELECT sum(price) FROM d.items WHERE id = 1",
    "SELECT i.name, o.qty FROM d.items i JOIN d.orders o ON i.id = o.item ORDER BY o.oid",
    "SELECT i.id, o.oid FROM d.items i LEFT JOIN d.orders o ON i.id = o.item ORDER BY 1, 2",
    "SELECT i.id, o.oid FROM d.items i FULL JOIN d.orders o ON i.id = o.item ORDER BY 1, 2",
    "SELECT i.id, o.oid FROM d.items i FULL JOIN d.orders o ON i.id = o.item AND o.qty > 20 ORDER BY 1, 2",
    "SELECT id FROM d.items WHERE id IN (SELECT item FROM d.orders) ORDER BY id",
    "SELECT id FROM d.items WHERE id NOT IN (SELECT item FROM d.orders) ORDER BY id",
    "SELECT id FROM d.items WHERE id NOT IN (SELECT item FROM d.orders WHERE item IS NOT NULL) ORDER BY id",
    "SELECT id, id IN (SELECT item FROM d.orders) FROM d.items ORDER BY id",
    "SELECT id FROM d.items i WHERE EXISTS (SELECT 1 FROM d.orders WHERE item = i.id) ORDER BY id",
    "SELECT id FROM d.items i WHERE NOT EXISTS (SELECT 1 FROM d.orders WHERE item = i.id) ORDER BY id",
    "SELECT id FROM d.items UNION ALL SELECT item FROM d.orders ORDER BY 1",
    "SELECT id, row_number() OVER (PARTITION BY cat ORDER BY id DESC) FROM d.items ORDER BY id",
    "SELECT id, count(*) OVER (PARTITION BY cat) FROM d.items ORDER BY id",
    "SELECT id, rank() OVER (ORDER BY cat) AS r FROM d.items ORDER BY id",
    "SELECT CASE WHEN id < 3 THEN 'low' WHEN id = 3 THEN name END FROM d.items ORDER BY id",
    "SELECT id + 1, id * 2, id / 2 FROM d.items ORDER BY id",
    "SELECT upper(name), coalesce(cat, 'none') FROM d.items ORDER BY id",
    "SELECT sum(qty) FROM d.orders WHERE qty BETWEEN 20 AND 24",
    "SELECT id FROM d.items WHERE id = (SELECT max(item) - 4 FROM d.orders)",
    "SELECT * FROM (SELECT id FROM d.items ORDER BY id LIMIT 3) WHERE id > 1 ORDER BY id",
]


@pytest.fixture
def remote(url: str, server: Server, host: str) -> duckdb.DuckDBPyConnection:
    server.add("d", N6kRemote(url).provider("src", grants=EVERYTHING))
    return connect(host, "ann/1")


def test_same_answers(
    remote: duckdb.DuckDBPyConnection, local: duckdb.DuckDBPyConnection, subtests: pytest.Subtests
) -> None:
    for sql in QUERIES:
        with subtests.test(sql):
            assert nan_comparable(run_within(remote, sql)) == nan_comparable(local.execute(sql).fetchall())


@pytest.mark.parametrize(
    "select",
    [
        "true",
        "id > 1",
        "cat = 'x' OR cat IS NULL",
        "id / 2 = 1",
        "upper(name) <> 'BOB'",
        "substr(name, 1, 1) = 'b'",
        "price < 2",
    ],
)
def test_rows_a_grant_hides(
    url: str, server: Server, host: str, remote_hosts: Callable[[Server], str], select: str
) -> None:
    """Whatever of it the remote can run, and though some means another thing there."""
    direct = Server()
    grants: dict[str, dict[str, Any]] = {"main.items": {"select": select}}
    provided = functions()
    provided.set_grants(grants)
    direct.add("d", provided)
    server.add("d", N6kRemote(url).provider("src", grants=grants))
    clients = [connect(host, "ann/1"), connect(remote_hosts(direct).removeprefix("n6k://"), "ann/1")]
    for sql in (
        "SELECT * FROM d.items ORDER BY id",
        "SELECT count(*) FROM d.items",
        "SELECT name FROM d.items WHERE id + 1 > 2 ORDER BY name",
        "SELECT cat, count(*) FROM d.items GROUP BY cat ORDER BY cat",
    ):
        found, expected = (nan_comparable(run_within(client, sql)) for client in clients)
        assert found == expected, sql


def test_work_goes_to_the_remote(server: Server, host: str, remote_hosts: Callable[[Server], str]) -> None:
    told = Told[Event]()
    remote = Server(on_event=told)
    remote.add("src", functions())
    server.add("d", N6kRemote(remote_hosts(remote)).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    for sql, rows in (
        ("SELECT count(*) FROM d.items", 1),
        ("SELECT id FROM d.items WHERE id = 2", 1),
        ("SELECT id FROM d.items ORDER BY id LIMIT 2", 2),
        ("SELECT i.id FROM d.items i JOIN d.orders o ON i.id = o.item", 4),
        ("SELECT cat, count(*) FROM d.items GROUP BY cat", 3),
        ("SELECT row_number() OVER (ORDER BY id) FROM d.items", 5),
    ):
        run_within(client, sql)
        assert told.next(kind="statement").rows == rows, sql


def test_types(of_duckdb: OfDuckDB, server: Server, host: str) -> None:
    con = of_duckdb.con
    con.execute("CREATE TYPE src.mood AS ENUM ('sad', 'it''s')")
    con.execute(f"CREATE TABLE src.types (n INTEGER, {', '.join(f'{c} {t}' for c, (t, _) in TYPES.items())})")
    con.execute(f"INSERT INTO src.types VALUES (1, {', '.join(v for _, v in TYPES.values())})")
    con.execute(f"INSERT INTO src.types VALUES (2{', NULL' * len(TYPES)})")
    as_text = ", ".join(f"{column}::VARCHAR AS {column}" for column in ("e",))
    stored = con.execute(f"SELECT * REPLACE ({as_text}, epoch_us(tz) AS tz) FROM src.types ORDER BY n").fetchall()
    server.add("d", N6kRemote(of_duckdb.serve()).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    for i, column in enumerate(TYPES, start=1):
        # Python takes one with a time zone only where `pytz` is.
        read = "epoch_us(tz)" if column == "tz" else column
        assert run_within(client, f"SELECT {read} FROM d.types ORDER BY n") == [(row[i],) for row in stored], column
    for column in TYPES.keys() - NO_CONSTANTS:
        sql = f"SELECT n FROM d.types WHERE {column} = {as_served(column)}"
        assert run_within(client, sql) == [(1,)], column
    assert run_within(client, "SELECT n FROM d.types WHERE u8 > n") == [(1,)]
    assert run_within(client, "SELECT typeof(h), typeof(tt), typeof(m) FROM d.types LIMIT 1") == [
        ("HUGEINT", "TIME WITH TIME ZONE", "MAP(INTEGER, INTEGER[])")
    ]


def test_comments(of_duckdb: OfDuckDB) -> None:
    of_duckdb.con.execute("COMMENT ON TABLE src.items IS 'Things'")
    of_duckdb.con.execute("COMMENT ON COLUMN src.items.cat IS 'Its kind'")
    of_duckdb.con.execute("CREATE MACRO src.twice(n) AS TABLE SELECT n * 2 AS v")
    of_duckdb.con.execute("COMMENT ON MACRO TABLE src.twice IS 'Doubles'")
    tables, rpcs = N6kRemote(of_duckdb.serve()).provider("src", grants=EVERYTHING).describe()
    items = tables["main.items"]
    assert (items.comment, items.columns["cat"].comment, items.columns["name"].comment) == ("Things", "Its kind", None)
    assert rpcs["main.twice"].comment == "Doubles"


def test_unsupported_column_is_read_only_as_text(of_duckdb: OfDuckDB, server: Server, host: str) -> None:
    of_duckdb.con.execute("CREATE TABLE src.bits AS SELECT 1 AS a, 'x'::VARIANT AS v, ['y'::VARIANT] AS l")
    server.add("d", N6kRemote(of_duckdb.serve()).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT a, v::VARCHAR, l::VARCHAR FROM d.bits") == [(1, "x", "[y]")]
    for column, named in [("v", "VARIANT"), ("l", r"VARIANT\[\]")]:
        with pytest.raises(duckdb.Error, match=f'column "{column}": {named} is not a type n6k-fusion supports'):
            run_within(client, f"SELECT {column} FROM d.bits")


def read_many(url: str, server: Server, host: str, n: int) -> None:
    server.add("d", N6kRemote(url).provider("src", grants=EVERYTHING))
    rows = run_within(connect(host, "ann/1"), "SELECT id, name FROM d.many")
    assert sorted(rows) == [(i, "x" * 50) for i in range(n)]


def test_large_read_of_fusion(server: Server, host: str, remote_hosts: Callable[[Server], str]) -> None:
    n = 300_000
    many = PythonDatabase()
    many.table("many", lambda: pa.table({"id": range(n), "name": ["x" * 50] * n}))
    remote = Server()
    remote.add("src", many)
    read_many(remote_hosts(remote), server, host, n)


def test_large_read_of_duckdb(server: Server, host: str, of_duckdb: OfDuckDB) -> None:
    n = 300_000
    of_duckdb.con.execute(f"CREATE TABLE src.many AS SELECT i AS id, repeat('x', 50) AS name FROM range({n}) t(i)")
    read_many(of_duckdb.serve(), server, host, n)


def test_reads_side_by_side_in_a_transaction(of_duckdb: OfDuckDB, server: Server, host: str) -> None:
    """One link runs one statement at a time, and a join here takes from both."""
    of_duckdb.con.execute("CREATE TABLE src.many AS SELECT i AS id FROM range(100000) t(i)")
    server.add(
        "d",
        N6kRemote(of_duckdb.serve()).provider("src", grants={"*": {"select": "id / 1 >= 0"}, "main.orders": {}}),
    )
    client = connect(host, "ann/1")
    client.execute("BEGIN")
    joined = "SELECT count(*) FROM d.many a JOIN d.many b USING (id) JOIN d.many c USING (id)"
    union = "SELECT count(*) FROM (SELECT id FROM d.many UNION ALL SELECT id FROM d.many)"
    for sql, count in ((joined, 100_000), (union, 200_000)):
        assert run_within(client, sql) == [(count,)]
    assert len(run_within(client, "SELECT id FROM d.many LIMIT 3")) == 3
    client.execute("COMMIT")


# RPCs


def test_rpc(server: Server, host: str, remote_hosts: Callable[[Server], str]) -> None:
    def scaled(n: int, factor: float = 2.0) -> pa.Table:
        if n < 0:
            raise RuntimeError("too few")
        return pa.table({"i": list(range(n)), "v": [i * factor for i in range(n)]}, schema=SCALED)

    functions, remote = PythonDatabase(), Server()
    functions.rpc("main.scaled", scaled, returns=SCALED)
    remote.add("src", functions)
    server.add("d", N6kRemote(remote_hosts(remote)).provider("src", grants={"*": {"call": True}}))
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT * FROM d.scaled(2)") == [(0, 0.0), (1, 2.0)]
    assert run_within(client, "SELECT * FROM d.scaled(2, factor := 10.0)") == [(0, 0.0), (1, 10.0)]
    assert run_within(client, "SELECT count(*) FROM d.scaled(50000)") == [(50_000,)]
    assert run_within(client, "SELECT * FROM d.scaled(0)") == []
    with pytest.raises(duckdb.Error, match="too few"):
        run_within(client, "SELECT * FROM d.scaled(-1)")


SCALED = pa.schema([("i", pa.int64()), ("v", pa.float64())])


def test_rpc_of_duckdb(of_duckdb: OfDuckDB, server: Server, host: str) -> None:
    of_duckdb.con.execute("CREATE MACRO src.more(a, b := 2) AS TABLE SELECT a + b AS n, a = 1 AS one, uuid() AS u")
    server.add("d", N6kRemote(of_duckdb.serve()).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT n, one FROM d.more(1)") == [(3, True)]
    assert run_within(client, "SELECT n, typeof(u) FROM d.more(1, b := 5)") == [(6, "UUID")]
