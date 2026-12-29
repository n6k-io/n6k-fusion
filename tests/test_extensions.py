"""Each relation the protocol adds to Substrait, sent by a real client: the rows are local DuckDB's, and the plan held it."""

import asyncio
from collections.abc import Callable, Iterator
from functools import partial
from typing import Any

import duckdb
import pyarrow as pa
import pytest
from helpers import Web, run_within
from n6k_fusion import PythonDatabase, Server
from providers import Provider, Row
from starlette.websockets import WebSocket

ITEMS = pa.table({"id": [1, 2, 3, 4], "cat": ["x", "y", "x", None], "price": [1.5, 2.0, 3.25, 10.0]})
FEW = pa.table({"id": [7, 8], "tag": ["p", "q"]})
NONE = FEW.slice(0, 0)
MANY = pa.table({"id": pa.array(range(5000), pa.int64())})
EVENTS = pa.table({"t": [1, 5, 9, None, 5, 3], "k": ["a", "a", "b", "a", None, "c"], "low": [0, 3, 0, 0, 0, 0]})
PRICES = pa.table(
    {"t": [0, 4, 8, 99, 2, None], "k": ["a", "a", "b", "z", None, "a"], "p": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]}
)
TABLES = {"items": ITEMS, "few": FEW, "none": NONE, "many": MANY, "events": EVENTS, "prices": PRICES}

Run = Callable[[str], tuple[list[tuple[Any, ...]], bytes]]


class Recorded:
    """A server, and what its clients send it."""

    def __init__(self, server: Server) -> None:
        self.server = server
        self.sent: list[bytes] = []

    async def handle(self, websocket: WebSocket, **given: Any) -> None:
        receive = websocket.receive

        async def recorded() -> Any:
            message = await receive()
            self.sent.append(message.get("bytes") or b"")
            return message

        websocket.receive = recorded  # type: ignore[method-assign]
        await self.server.handle(websocket, **given)


@pytest.fixture
def run(web: Web, server: Server, database: PythonDatabase, client: duckdb.DuckDBPyConnection) -> Iterator[Run]:
    for name, rows in TABLES.items():
        database.table(f"main.{name}", partial(lambda held: held, rows))
    n = next(web.numbers)
    recorded = Recorded(server)
    web.servers[n] = recorded  # type: ignore[assignment]
    client.execute(f"ATTACH 'n6k://127.0.0.1:{web.port}/{n}' AS db (TYPE n6k)")

    def run(sql: str) -> tuple[list[tuple[Any, ...]], bytes]:
        recorded.sent.clear()
        for name in TABLES:
            sql = sql.replace("{" + name + "}", f"db.main.{name}")
        return run_within(client, sql), b"".join(recorded.sent)

    yield run
    del web.servers[n]


def local(sql: str) -> list[tuple[Any, ...]]:
    connection = duckdb.connect()
    for name, rows in TABLES.items():
        connection.register(name, rows)
        sql = sql.replace("{" + name + "}", name)
    return connection.execute(sql).fetchall()


ON = "e.k = p.k AND e.t >= p.t"
SAME = [
    ("Slice", "SELECT id FROM {items}"),
    ("MaterializedCte", "WITH m AS MATERIALIZED (SELECT id FROM {items}) SELECT a.id, b.id FROM m a, m b"),
    ("CteRef", "WITH m AS MATERIALIZED (SELECT id FROM {items}) SELECT a.id, b.id FROM m a, m b"),
    ("DistinctOn", "SELECT DISTINCT ON (cat) cat, id FROM {items} ORDER BY cat, id DESC"),
    ("Compat", "SELECT id, (SELECT b.id FROM {few} b WHERE b.id = a.id + 5) FROM {items} a"),
    ("PositionalJoin", "SELECT * FROM {items} a POSITIONAL JOIN {items} b"),
    ("PositionalJoin", "SELECT * FROM {items} POSITIONAL JOIN {few}"),
    ("PositionalJoin", "SELECT * FROM {few} POSITIONAL JOIN {items}"),
    ("PositionalJoin", "SELECT * FROM {none} POSITIONAL JOIN {few}"),
    ("PositionalJoin", "SELECT * FROM {few} POSITIONAL JOIN {none}"),
    ("PositionalJoin", "SELECT * FROM {none} a POSITIONAL JOIN {none} b"),
    ("PositionalJoin", "SELECT a.id, b.id FROM {many} a POSITIONAL JOIN (SELECT id FROM {many} WHERE id > 2500) b"),
    ("PositionalJoin", "SELECT * FROM (SELECT id FROM {items} ORDER BY id DESC) POSITIONAL JOIN {few}"),
    ("PositionalJoin", "SELECT * FROM (SELECT id FROM {many} ORDER BY id DESC LIMIT 9) a POSITIONAL JOIN {many} b"),
    ("PositionalJoin", "SELECT * FROM (SELECT cat FROM {items} ORDER BY id DESC) POSITIONAL JOIN {few}"),
    ("PositionalJoin", "SELECT * FROM {few} POSITIONAL JOIN (SELECT id FROM {items} ORDER BY price DESC LIMIT 3) b"),
    ("PositionalJoin", "SELECT a.id FROM {items} a POSITIONAL JOIN {few} b WHERE b.tag = 'q'"),
    ("PositionalJoin", "SELECT count(*) FROM {items} a POSITIONAL JOIN {few} b POSITIONAL JOIN {many} c"),
    ("AsOfJoin", f"SELECT e.t, p.t, p.p FROM {{events}} e ASOF JOIN {{prices}} p ON {ON}"),
    ("AsOfJoin", f"SELECT e.*, p.* FROM {{events}} e ASOF LEFT JOIN {{prices}} p ON {ON}"),
    ("AsOfJoin", f"SELECT e.*, p.* FROM {{events}} e ASOF RIGHT JOIN {{prices}} p ON {ON}"),
    ("AsOfJoin", f"SELECT e.*, p.* FROM {{events}} e ASOF FULL JOIN {{prices}} p ON {ON}"),
    ("AsOfJoin", "SELECT e.t, p.t FROM {events} e ASOF JOIN {prices} p ON e.t >= p.t"),
    ("AsOfJoin", "SELECT e.t, p.t FROM {events} e ASOF JOIN {prices} p ON e.t > p.t"),
    ("AsOfJoin", "SELECT e.t, p.t FROM {events} e ASOF JOIN {prices} p ON e.t <= p.t"),
    ("AsOfJoin", "SELECT e.t, p.t FROM {events} e ASOF JOIN {prices} p ON e.t < p.t"),
    ("AsOfJoin", "SELECT e.t, p.t FROM {events} e ASOF JOIN {prices} p ON p.t <= e.t AND p.k = e.k"),
    ("AsOfJoin", "SELECT * FROM {events} ASOF JOIN {prices} USING (k, t)"),
    ("AsOfJoin", "SELECT e.*, p.* FROM {events} e ASOF JOIN {prices} p ON e.k IS NOT DISTINCT FROM p.k AND e.t >= p.t"),
    ("AsOfJoin", f"SELECT e.t, p.t FROM {{events}} e ASOF JOIN {{prices}} p ON {ON} AND p.p < 2"),
    ("AsOfJoin", f"SELECT e.t, p.t FROM {{events}} e ASOF LEFT JOIN {{prices}} p ON {ON} AND e.low + p.p < 4.5"),
    ("AsOfJoin", "SELECT * FROM {few} a ASOF LEFT JOIN {none} b ON a.id >= b.id"),
    ("AsOfJoin", "SELECT * FROM {none} a ASOF FULL JOIN {few} b ON a.id >= b.id"),
    ("AsOfJoin", "SELECT a.id, b.id FROM {many} a ASOF JOIN (SELECT id * 7 AS id FROM {many}) b ON a.id >= b.id"),
    (
        "AsOfJoin",
        "SELECT count(*), sum(b.id) FROM {many} a ASOF JOIN {many} b ON a.id > b.id AND a.id - b.id > 100",
    ),
    ("AsOfJoin", "SELECT cat, count(*) FROM {items} i ASOF JOIN {few} f ON i.price * 4 >= f.id GROUP BY cat"),
    ("Sample", "SELECT * FROM {items} USING SAMPLE 100 PERCENT"),
    ("Sample", "SELECT * FROM {items} USING SAMPLE 0 PERCENT"),
    ("Sample", "SELECT * FROM {items} TABLESAMPLE bernoulli(100 PERCENT)"),
    ("Sample", "SELECT count(*) FROM (SELECT * FROM {items} USING SAMPLE 2 ROWS)"),
    ("Sample", "SELECT count(*) FROM (SELECT * FROM {items} USING SAMPLE 0 ROWS)"),
    ("Sample", "SELECT count(*) FROM (SELECT * FROM {items} USING SAMPLE 99 ROWS)"),
    ("Sample", "SELECT count(*) FROM (SELECT * FROM {none} USING SAMPLE 5 ROWS)"),
    ("Sample", "SELECT count(*), count(DISTINCT id) FROM (SELECT * FROM {many} USING SAMPLE 3000 ROWS)"),
    ("Sample", "SELECT count(*), count(DISTINCT id) FROM (SELECT * FROM {many} USING SAMPLE reservoir(33 PERCENT))"),
    *(
        (
            "Sample",
            f"SELECT count(*) FROM (SELECT * FROM (SELECT * FROM {{items}} LIMIT {n}) USING SAMPLE reservoir({p} PERCENT))",
        )
        for n in [1, 2, 3]
        for p in [10, 25, 50, 75]
    ),
]


@pytest.mark.parametrize("name, sql", SAME)
def test_rows_are_local_duckdbs(run: Run, name: str, sql: str) -> None:
    rows, sent = run(sql)
    assert sorted(rows, key=repr) == sorted(local(sql), key=repr)
    assert f"crossing.{name}".encode() in sent


@pytest.mark.parametrize("kind", ["SEMI", "ANTI"])
def test_as_of_joins_that_a_client_sends_as_plain_ones(run: Run, kind: str) -> None:
    sql = f"SELECT e.* FROM {{events}} e ASOF {kind} JOIN {{prices}} p ON {ON}"
    assert sorted(run(sql)[0], key=repr) == sorted(local(sql), key=repr)


def test_each_sample_is_drawn_anew_but_for_its_seed(run: Run) -> None:
    for sample in ["100 ROWS", "reservoir(2 PERCENT)", "bernoulli(2 PERCENT)"]:
        drawn = {tuple(run(f"SELECT id FROM {{many}} USING SAMPLE {sample}")[0]) for _ in range(3)}
        assert len(drawn) == 3, sample
    for sample in ["reservoir(100 ROWS)", "reservoir(2 PERCENT)", "bernoulli(2 PERCENT)", "system(50 PERCENT)"]:
        of = {seed: run(f"SELECT id FROM {{many}} USING SAMPLE {sample} REPEATABLE ({seed})")[0] for seed in range(8)}
        assert of[1] == run(f"SELECT id FROM {{many}} USING SAMPLE {sample} REPEATABLE (1)")[0]
        assert len({tuple(rows) for rows in of.values()}) > 1, sample


def test_samples_are_of_all_the_rows(run: Run) -> None:
    for sample in ["500 ROWS", "reservoir(10 PERCENT)", "bernoulli(10 PERCENT)"]:
        drawn = [row[0] for row in run(f"SELECT id FROM {{many}} USING SAMPLE {sample}")[0]]
        assert 350 < len(drawn) < 650 and 2000 < sum(drawn) / len(drawn) < 3000, sample
    blocks = {len(run("SELECT id FROM {many} USING SAMPLE system(50 PERCENT)")[0]) for _ in range(20)}
    assert blocks <= {0, 904, 2048, 2952, 4096, 5000} and len(blocks) > 1


def test_a_write_and_the_rows_it_is_sent(run: Run, database: PythonDatabase) -> None:
    held = {1: "a"}
    database.table(
        "main.kept",
        lambda: pa.table({"id": list(held), "name": list(held.values())}),
        primary_keys=["id"],
        on_insert=lambda rows: held.update({row["id"]: row["name"] for row in rows.to_pylist()}),
    )
    _, sent = run("INSERT INTO db.main.kept VALUES (2, 'b')")
    assert held == {1: "a", 2: "b"}
    assert b"crossing.Write" in sent and b"crossing.Seam" in sent


def test_hidden_rows_take_no_part(run: Run, database: PythonDatabase) -> None:
    database.set_grants(
        {"main.events": {"select": True}, "main.prices": {"select": "p <> 2"}, "main.many": {"select": "id >= 4000"}}
    )
    rows, _ = run(f"SELECT e.t, p.t FROM {{events}} e ASOF JOIN {{prices}} p ON {ON}")
    assert sorted(rows) == [(1, 0), (5, 0), (9, 8)]
    rows, _ = run("SELECT min(id) >= 4000, count(*) FROM (SELECT id FROM {many} USING SAMPLE 900 ROWS)")
    assert rows == [(True, 900)]
    rows, _ = run("SELECT e.t, m.id FROM {events} e POSITIONAL JOIN {many} m LIMIT 1")
    assert rows == [(1, 4000)]


async def test_over_every_kind_of_database(
    provider: Provider, client: duckdb.DuckDBPyConnection, web: Web, make_server: Callable[..., Server]
) -> None:
    rows: list[Row] = [(1, "a", 1.0, "x"), (2, "b", 2.0, "y"), (3, "c", 3.0, "x")]
    served = provider.make(rows)
    served.set_grants({"main.items": {"select": True}})
    server = make_server()
    server.add("db", served)
    await server.wait_until_open()
    n = next(web.numbers)
    web.servers[n] = server
    client.execute(f"ATTACH 'n6k://127.0.0.1:{web.port}/{n}' AS db (TYPE n6k)")
    items = "db.main.items"
    for sql, expected in [
        (
            f"SELECT a.id, b.id FROM (FROM {items} ORDER BY id) a POSITIONAL JOIN (FROM {items} ORDER BY id DESC) b",
            [(1, 3), (2, 2), (3, 1)],
        ),
        (f"SELECT a.id, b.id FROM {items} a ASOF JOIN {items} b ON a.cat = b.cat AND a.price > b.price", [(3, 1)]),
        (f"SELECT count(*) FROM (FROM {items} USING SAMPLE 2 ROWS)", [(2,)]),
    ]:
        assert sorted(await asyncio.to_thread(run_within, client, sql)) == expected, sql
    del web.servers[n]


ORDERED = "(SELECT * FROM {many} ORDER BY id DESC) s"


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT id FROM {ORDERED}",
        f"SELECT id FROM {ORDERED} WHERE id % 2 = 0 LIMIT 3",
        f"SELECT sum(id) FROM (SELECT id FROM {ORDERED} LIMIT 3)",
        f"SELECT string_agg(id::VARCHAR, ',') FROM {ORDERED}",
        f"SELECT unnest([id, 0]) FROM {ORDERED}",
    ],
)
def test_the_order_of_a_query_within_another(run: Run, sql: str) -> None:
    assert run(sql)[0] == local(sql)
