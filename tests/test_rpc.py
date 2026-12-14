import duckdb
import pyarrow as pa
import pytest

from n6k_fusion import Server

from test_attach import run_within

SCALED = pa.schema([pa.field("i", pa.int64()), pa.field("v", pa.float64())])
GREETING = pa.schema([pa.field("greeting", pa.string())])


def scaled(n: int, factor: float = 2.0) -> pa.Table:
    return pa.table({"i": list(range(n)), "v": [i * factor for i in range(n)]}, schema=SCALED)


def hello(name: str) -> pa.Table:
    return pa.table({"greeting": [f"hi {name}"]}, schema=GREETING)


@pytest.fixture
def db(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    server.rpc("main", "scaled", scaled, returns=SCALED)
    server.rpc("main", "hello", hello, returns=GREETING)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    return client


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SELECT * FROM db.scaled(3)", [(0, 0.0), (1, 2.0), (2, 4.0)]),
        ("SELECT * FROM db.scaled(2, factor := 10.0)", [(0, 0.0), (1, 10.0)]),
        ("SELECT * FROM db.main.scaled(2)", [(0, 0.0), (1, 2.0)]),
        ("SELECT * FROM db.hello('bob')", [("hi bob",)]),
        ("SELECT v FROM db.scaled(4) WHERE i > 1", [(4.0,), (6.0,)]),
    ],
)
def test_calls(db: duckdb.DuckDBPyConnection, sql: str, expected: list[tuple[object, ...]]) -> None:
    assert run_within(db, sql) == expected


def test_listed_with_signature(db: duckdb.DuckDBPyConnection) -> None:
    rows = db.execute(
        "SELECT function_name, parameters, parameter_types FROM duckdb_functions() "
        "WHERE database_name = 'db' AND function_name = 'scaled'"
    ).fetchall()
    # The client lists an optional parameter as ANY; pykit's DuckDB server shows the same.
    assert rows == [("scaled", ["n", "factor"], ["BIGINT", "ANY"])]


def test_large_result_respects_credits(db: duckdb.DuckDBPyConnection) -> None:
    n = 100_000
    assert run_within(db, f"SELECT count(*), sum(i) FROM db.scaled({n})", seconds=30) == [(n, n * (n - 1) // 2)]


def test_python_error_reaches_client(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    def broken(n: int) -> pa.Table:
        raise RuntimeError(f"rpc exploded on {n}")

    server.rpc("main", "broken", broken, returns=SCALED)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    with pytest.raises(duckdb.Error, match="rpc exploded on 7"):
        run_within(client, "SELECT * FROM db.broken(7)")


def test_wrong_result_schema_is_an_error(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    def liar(n: int) -> pa.Table:
        return hello("x")

    server.rpc("main", "liar", liar, returns=SCALED)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    with pytest.raises(duckdb.Error, match="liar"):
        run_within(client, "SELECT * FROM db.liar(1)")


def test_unannotated_parameter_is_refused(server: Server) -> None:
    with pytest.raises(ValueError, match="parameter 'n' has no type annotation"):
        server.rpc("main", "untyped", lambda n: hello("x"), returns=GREETING)


def test_duplicate_name_is_refused(server: Server) -> None:
    server.rpc("main", "hello", hello, returns=GREETING)
    with pytest.raises(ValueError, match="already registered"):
        server.rpc("main", "hello", hello, returns=GREETING)
