"""Tables whose rows are kept."""

import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import duckdb
import n6k_fusion
import numpy as np
import pyarrow as pa
import pytest
from helpers import HANGS_S, Web, run_within, wait_until
from helpers import client as plain_client
from n6k_fusion import PythonDatabase, Rows, Server
from n6k_fusion._cache import Source

Ids = dict[str, list[int]]


class Store:
    def __init__(self, *ids: int) -> None:
        self.ids = list(ids)
        self.calls = 0

    def __call__(self) -> Ids:
        self.calls += 1
        return {"id": list(self.ids)}


@pytest.fixture
def attached(server_url: str) -> Callable[[], duckdb.DuckDBPyConnection]:
    def attach() -> duckdb.DuckDBPyConnection:
        con = plain_client()
        con.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
        return con

    return attach


@pytest.fixture
def db(attached: Callable[[], duckdb.DuckDBPyConnection]) -> duckdb.DuckDBPyConnection:
    return attached()


def ids(con: duckdb.DuckDBPyConnection, table: str = "t") -> list[int]:
    return [row[0] for row in run_within(con, f"SELECT id FROM db.{table} ORDER BY id")]


@pytest.mark.parametrize("returns", [None, {"id": int}], ids=["inferred", "declared"])
def test_one_call_for_all(
    database: PythonDatabase, attached: Callable[[], duckdb.DuckDBPyConnection], returns: Any
) -> None:
    store = Store(1, 2)
    table = database.table("t", store, returns=returns)
    assert store.calls == (returns is None)
    for con in (attached(), attached()):
        assert ids(con) == ids(con) == [1, 2]
    assert run_within(attached(), "SELECT count(*) FROM db.t a JOIN db.t b USING (id)") == [(2,)]
    assert table() is table()
    assert store.calls == 1


def test_one_load_for_clients_at_once(
    database: PythonDatabase, attached: Callable[[], duckdb.DuckDBPyConnection], monkeypatch: pytest.MonkeyPatch
) -> None:
    calls, asked = [], []
    load = Source._load

    def asks(source: Source) -> Any:
        asked.append(1)
        return load(source)

    def slow() -> Ids:
        calls.append(1)
        wait_until(lambda: len(asked) >= 6, lambda: asked)
        return {"id": [1]}

    monkeypatch.setattr(Source, "_load", asks)

    database.table("t", slow, returns={"id": int})
    clients = [attached() for _ in range(6)]
    with ThreadPoolExecutor(6) as pool:
        assert list(pool.map(ids, clients)) == [[1]] * 6
    assert calls == [1]


def test_not_cached(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    store = Store(1)
    table = database.table("t", store, returns={"id": int}, cache=False)
    assert ids(db) == [1]
    store.ids.append(2)
    assert ids(db) == [1, 2]
    table()
    assert store.calls == 3


def test_clear(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    store = Store(1)
    table = database.table("t", store)
    twice = table.derive("twice")(lambda rows: {"id": [i * 2 for i in rows["id"]]})
    more = twice.derive("other.more")(lambda rows: {"id": [i + 1 for i in rows["id"]]})
    assert (ids(db), ids(db, "twice"), ids(db, "other.more")) == ([1], [2], [3])
    assert store.calls == 1
    store.ids = [5]
    assert (ids(db), more()) == ([1], {"id": [3]})
    table.clear()
    assert (ids(db, "other.more"), ids(db, "twice"), ids(db)) == ([11], [10], [5])
    assert store.calls == 2


@pytest.mark.parametrize("fails", [False, True])
def test_write_clears(database: PythonDatabase, db: duckdb.DuckDBPyConnection, fails: bool) -> None:
    store = Store(1)

    def insert(rows: Rows) -> None:
        store.ids += rows.to_pydict()["id"]
        if fails:
            raise RuntimeError("after it was saved")

    table = database.table("t", store, on_insert=insert)
    table.derive("twice")(lambda rows: {"id": [i * 2 for i in rows["id"]]})
    assert ids(db, "twice") == [2]
    if fails:
        with pytest.raises(duckdb.Error, match="after it was saved"):
            run_within(db, "INSERT INTO db.t VALUES (2)")
    else:
        run_within(db, "INSERT INTO db.t VALUES (2)")
    assert (ids(db), ids(db, "twice")) == ([1, 2], [2, 4])


def test_load_begun_before_a_clear_is_not_kept(database: PythonDatabase) -> None:
    loading, go = threading.Event(), threading.Event()
    store = Store(1)

    def load() -> Ids:
        rows = store()
        loading.set()
        assert go.wait(HANGS_S)
        return rows

    table = database.table("t", load, returns={"id": int})
    derived = table.derive("d", returns={"id": int})(lambda rows: rows)
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(derived)
        assert loading.wait(HANGS_S)
        store.ids = [2]
        table.clear()
        second = pool.submit(table)
        go.set()
        assert (first.result(HANGS_S), second.result(HANGS_S)) == ({"id": [1]}, {"id": [2]})
    assert (table(), derived()) == ({"id": [2]}, {"id": [2]})


def test_failed_load_is_tried_again(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    wrong: list[Any] = [RuntimeError("no luck"), {"id": ["a"]}, {"id": [1]}]

    def load() -> Any:
        result = wrong.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    database.table("t", load, returns={"id": int})
    for why in ("no luck", "id: a value is of type str"):
        with pytest.raises(duckdb.Error, match=why):
            ids(db)
    assert ids(db) == ids(db) == [1]


def test_stream_is_not_kept(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    calls = []

    def reader() -> pa.RecordBatchReader:
        calls.append(1)
        return pa.table({"id": [1, 2]}).to_reader()

    table = database.table("t", reader)
    table.derive("d")(lambda rows: {"id": [int(rows.read_all()["id"][0].as_py())]})
    calls.clear()
    assert ids(db) == ids(db) == [1, 2]
    assert ids(db, "d") == ids(db, "d") == [1]
    assert len(calls) == 4


def test_derived_of_one_that_is_not_cached(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    store = Store(1)
    table = database.table("t", store, returns={"id": int}, cache=False)
    table.derive("d", returns={"id": int})(lambda rows: rows)
    store.ids = [2]
    assert ids(db, "d") == [2]
    store.ids = [3]
    assert ids(db, "d") == [3]


@pytest.mark.parametrize("name", ["context", "session"])
def test_cached_function_cannot_ask_who_reads(
    database: PythonDatabase, db: duckdb.DuckDBPyConnection, name: str
) -> None:
    def rows() -> Any:
        return {"id": [len(getattr(n6k_fusion, name)())]}

    table = database.table("kept", rows, returns={"id": int})
    database.table("t", rows, returns={"id": int}, cache=False)
    table.derive("d", returns={"id": int})(lambda rows: rows)
    # Nor when what may ask reads it.
    database.rpc("f", lambda: table(), returns={"id": int})
    for sql in ("SELECT * FROM db.kept", "SELECT * FROM db.d", "SELECT * FROM db.f()"):
        with pytest.raises(duckdb.Error, match=rf"{name}\(\) is not set in main.kept.*cache=False"):
            run_within(db, sql)
    assert ids(db) == [0]


def test_kept_rows_are_in_no_clients_limit(database: PythonDatabase, web: Web) -> None:
    small = Server(client_memory_limit=1 << 20)
    small.add("db", database)
    ids_of = np.arange(1_000_000)
    database.table("t", lambda: {"id": ids_of, "other": ids_of})
    database.table("uncached", lambda: {"id": ids_of}, cache=False)
    n = next(web.numbers)
    web.servers[n] = small
    con = plain_client()
    con.execute(f"ATTACH 'n6k://127.0.0.1:{web.port}/{n}' AS db (TYPE n6k)")
    assert run_within(con, "SELECT id, other FROM db.t WHERE id > 999998") == [(999_999, 999_999)]
    assert run_within(con, "SELECT count(*) FROM db.t") == [(1_000_000,)]
    with pytest.raises(duckdb.Error, match="1 MB"):
        run_within(con, "SELECT id FROM db.uncached WHERE id > 999998")
    del web.servers[n]


def test_grants_filter_kept_rows(server: Server, host: str) -> None:
    database = PythonDatabase()
    store = Store(1, 2, 3)
    database.table("t", store, grants={"select": "id = $tenant"})
    server.add("d", database)
    for tenant in (1, 2):
        con = plain_client()
        con.execute(f"ATTACH 'n6k://{host}/ann/{tenant}' AS db (TYPE n6k, catalog 'd')")
        assert ids(con) == [tenant]
    assert store.calls == 1
