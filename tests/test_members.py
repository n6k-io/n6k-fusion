"""What the decorators give, and ``describe``."""

import enum
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

import duckdb
import numpy as np
import psycopg
import pytest
from helpers import EVERYTHING, PG, connect, literal, run_within, wait_until_open
from n6k_fusion import CustomProvider, Postgres, PythonDatabase, Server, catalogs
from n6k_fusion.provider import ColumnDescription, ParamDescription, RpcDescription, TableDescription


class Level(enum.IntEnum):
    LOW = 1


class Name(enum.StrEnum):
    ANN = "ann"


@pytest.fixture
def db(database: PythonDatabase, server_url: str, client: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    return client


def test_each_is_called_and_referred_to(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    @database.table("items")
    def items() -> dict[str, list[int]]:
        return {"id": [1, 2]}

    @database.rpc("other.scaled", returns={"v": float})
    def scaled(n: int, factor: float = 2.0, plus: float = 0) -> dict[str, list[float]]:
        return {"v": [n * factor + plus]}

    assert items() == {"id": [1, 2]}
    assert scaled(2, factor=3) == {"v": [6]}
    with catalogs({"db": database}):
        assert items.ref() == 'SELECT * FROM "db"."main"."items"'
        assert scaled.ref(n=10) == 'SELECT * FROM "db"."other"."scaled"(10)'
        assert run_within(db, items.ref()) == [(1,), (2,)]
        assert run_within(db, scaled.ref(n=10)) == [(20.0,)]
        assert run_within(db, scaled.ref(plus=1, n=10)) == [(21.0,)]
        assert run_within(db, f"SELECT v + 1 FROM ({scaled.ref(n=10)})") == [(21.0,)]
        with pytest.raises(TypeError, match="no parameter 'm'"):
            scaled.ref(n=1, m=2)
        with pytest.raises(TypeError, match="needs an argument for 'n'"):
            scaled.ref(factor=1.0)


def test_catalog_is_the_name_given_to_the_provider() -> None:
    sales, other = PythonDatabase(), PythonDatabase()
    items = sales.table("items", lambda: {"id": [1]})
    with catalogs({"other": other, 'a"b': sales}):
        assert items.catalog == 'a"b'
        assert items.ref() == 'SELECT * FROM "a""b"."main"."items"'
        with catalogs({"inner": sales}):
            assert items.catalog == "inner"
        assert items.catalog == 'a"b'


def test_ref_where_no_catalog_is_named() -> None:
    database = PythonDatabase()
    items = database.table("items", lambda: {"id": [1]})
    scaled = database.rpc("scaled", lambda: {"v": [1]}, returns={"v": int})
    with catalogs({"db": database}):
        pass
    for member in (items, scaled):
        with pytest.raises(RuntimeError) as raised:
            member.ref()
        assert str(raised.value) == (
            f"{member.name}.ref() only works inside a page or an action: the name of its database is not known until "
            f"then. Move the call into the function. To get the data here, call {member.name}() instead."
        )


def test_ref_to_a_provider_that_is_not_served() -> None:
    items = PythonDatabase().table("items", lambda: {"id": [1]})
    with catalogs({"db": PythonDatabase(), "sales": PythonDatabase()}), pytest.raises(RuntimeError) as raised:
        items.ref()
    assert str(raised.value) == "items.ref(): this page does not serve its database (it serves: db, sales)."
    with catalogs({}), pytest.raises(RuntimeError, match=r"\(it serves: none\)"):
        items.ref()


@pytest.mark.parametrize(
    "given, expected",
    [
        (np.float64(1.5), 1.5),
        (np.int64(3), 3),
        (np.bool_(True), True),
        (np.datetime64("2024-01-02"), date(2024, 1, 2)),
        (np.array([1, 2]), [1, 2]),
        (Level.LOW, 1),
        (Name.ANN, "ann"),
        (Decimal("1.50"), Decimal("1.50")),
        (Decimal("1E+3"), Decimal(1000)),
        ("it's", "it's"),
        (float("inf"), float("inf")),
        (datetime(2024, 1, 2, 3), datetime(2024, 1, 2, 3)),
        (UUID(int=7), UUID(int=7)),
        ([None, 1], [None, 1]),
    ],
    ids=repr,
)
def test_literal(given: Any, expected: object, client: duckdb.DuckDBPyConnection) -> None:
    assert run_within(client, f"SELECT {literal(given)}") == [(expected,)]


@pytest.mark.parametrize("given", [object(), Decimal("nan"), np.datetime64(1, "ns")], ids=repr)
def test_no_literal(given: Any) -> None:
    with pytest.raises(ValueError, match="no SQL literal"):
        literal(given)


def nothing() -> dict[str, list[int]]:
    return {}


def add_members(database: PythonDatabase) -> None:
    columns = {"id": int, "price": "DECIMAL(5,2)", "at": "TIMESTAMPTZ", "tags": list[str], "t": "TIME"}
    database.table("items", nothing, returns=columns)
    database.rpc("other.f", nothing, returns={"n": int})


def types_of(table: TableDescription) -> dict[str, str]:
    return {name: column.type for name, column in table.columns.items()}


def test_describe(database: PythonDatabase, server: Server) -> None:
    add_members(database)

    @database.rpc("g", returns={"n": int})
    def g(a: int, b: str = "") -> dict[str, list[int]]:
        return {"n": [a]}

    database.table("kept", nothing, returns={"id": int, "n": int}, primary_keys=["id"], comment="Kept things")
    database.rpc("h", nothing, returns={"n": int}, comment="Says n")
    for provider in (database, server.provider("db")):
        tables, rpcs = provider.describe()
        assert types_of(tables["main.items"]) == {
            "id": "BIGINT",
            "price": "DECIMAL(5,2)",
            "at": "TIMESTAMP WITH TIME ZONE",
            "tags": "VARCHAR[]",
            "t": "TIME",
        }
        assert tables["main.items"][1:] == (None, [], [])
        id, n = ColumnDescription("BIGINT", False, None, None), ColumnDescription("BIGINT", True, None, None)
        assert tables["main.kept"] == TableDescription({"id": id, "n": n}, "Kept things", ["id"], [])
        params = {"a": ParamDescription("BIGINT", None), "b": ParamDescription("VARCHAR", "''")}
        assert rpcs == {
            "main.g": RpcDescription(params, None),
            "main.h": RpcDescription({}, "Says n"),
            "other.f": RpcDescription({}, None),
        }


def test_client_sees_comments(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    database.table("items", nothing, returns={"id": int}, comment="Things we sell")
    seen = run_within(db, "SELECT comment FROM duckdb_tables() WHERE database_name = 'db'")
    assert seen == [("Things we sell",)]


def test_describe_postgres(admin: psycopg.Connection, server: Server, server_url: str) -> None:
    admin.execute(
        "DROP TABLE IF EXISTS public.told; DROP TYPE IF EXISTS public.told_mood;"
        "CREATE TYPE public.told_mood AS ENUM ('sad', 'ok');"
        "CREATE TABLE public.told (id integer PRIMARY KEY, code text NOT NULL UNIQUE, mood public.told_mood);"
        "COMMENT ON TABLE public.told IS 'Told things'; COMMENT ON COLUMN public.told.mood IS 'How it feels'"
    )
    try:
        postgres = Postgres(**PG, sslmode="disable", tables=["public.told"], grants=EVERYTHING)
        server.add("d", postgres)
        wait_until_open(server)
        columns = {
            "id": ColumnDescription("INTEGER", False, None, None),
            "code": ColumnDescription("VARCHAR", False, None, None),
            "mood": ColumnDescription("ENUM('sad', 'ok')", True, "How it feels", ["sad", "ok"]),
        }
        expected = TableDescription(columns, "Told things", ["id"], [["code"]])
        assert postgres.describe().tables == {"public.told": expected}
        client = connect(server_url, "ann/1")
        listed = "SELECT comment FROM duckdb_columns() WHERE database_name = 'd' AND column_name = 'mood'"
        assert run_within(client, listed) == [("How it feels",)]

        for changed in ("TABLE public.told", "COLUMN public.told.mood"):
            admin.execute(f"COMMENT ON {changed} IS 'changed'".encode())
            postgres.sync()
        assert server.provider("d").describe().tables["public.told"].comment == "changed"
        assert run_within(client, listed) == [("changed",)]
    finally:
        admin.execute("DROP TABLE public.told; DROP TYPE public.told_mood")


def test_described_types_are_those_the_client_sees(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    add_members(database)
    seen = {row[0]: row[1] for row in db.execute("DESCRIBE db.items").fetchall()}
    assert types_of(database.describe().tables["main.items"]) == seen


def test_describe_before_it_is_served(reset_postgres: None) -> None:
    class Computed(CustomProvider):
        def tables(self) -> dict[str, Any]:
            return {"main.t": {"id": int}}

    assert types_of(Computed(grants=EVERYTHING).describe().tables["main.t"]) == {"id": "BIGINT"}
    postgres = Postgres(**PG, sslmode="disable", tables=["public.users"], grants=EVERYTHING)
    assert postgres.describe().tables["public.users"].columns["name"].type == "VARCHAR"
