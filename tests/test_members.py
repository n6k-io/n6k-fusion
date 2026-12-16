"""What the decorators give, and ``describe``."""

import enum
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

import duckdb
import numpy as np
import pytest
from helpers import EVERYTHING, PG, run_within
from n6k_fusion import CustomProvider, Postgres, PythonDatabase, Ref, Server
from n6k_fusion._arguments import literal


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

    @database.view("big")
    def big() -> str:
        return "SELECT id FROM items WHERE id > 1"

    assert items() == {"id": [1, 2]}
    assert scaled(2, factor=3) == {"v": [6]}
    assert items.ref() == Ref(database, "main", "items")
    assert items.ref().sql("db") == 'SELECT * FROM "db"."main"."items"'
    assert big.ref().sql('a"b') == 'SELECT * FROM "a""b"."main"."big"'
    assert scaled.ref(n=10).sql("db") == 'SELECT * FROM "db"."other"."scaled"(10)'
    assert run_within(db, items.ref().sql("db")) == [(1,), (2,)]
    assert run_within(db, big.ref().sql("db")) == [(2,)]
    assert run_within(db, scaled.ref(n=10).sql("db")) == [(20.0,)]
    assert run_within(db, scaled.ref(plus=1, n=10).sql("db")) == [(21.0,)]
    with pytest.raises(TypeError, match="no parameter 'm'"):
        scaled.ref(n=1, m=2)
    with pytest.raises(TypeError, match="needs an argument for 'n'"):
        scaled.ref(factor=1.0)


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


def described(database: PythonDatabase) -> None:
    columns = {"id": int, "price": "DECIMAL(5,2)", "at": "TIMESTAMPTZ", "tags": list[str], "t": "TIME"}
    database.table("items", nothing, returns=columns)
    database.rpc("other.f", nothing, returns={"n": int})
    database.add_view("ids", "SELECT id FROM items", grants={"select": True})


def test_describe(database: PythonDatabase, server: Server) -> None:
    described(database)

    @database.rpc("g", returns={"n": int})
    def g(a: int, b: str = "") -> dict[str, list[int]]:
        return {"n": [a]}

    for provider in (database, server.provider("db")):
        tables, views, rpcs = provider.describe()
        assert tables == {
            "main.items": {
                "id": "BIGINT",
                "price": "DECIMAL(5,2)",
                "at": "TIMESTAMP WITH TIME ZONE",
                "tags": "VARCHAR[]",
                "t": "TIME",
            }
        }
        assert views == {"main.ids": {"id": "BIGINT"}}
        assert rpcs == {"main.g": ["a", "b"], "other.f": []}


def test_described_types_are_those_the_client_sees(database: PythonDatabase, db: duckdb.DuckDBPyConnection) -> None:
    described(database)
    seen = {row[0]: row[1] for row in db.execute("DESCRIBE db.items").fetchall()}
    assert database.describe().tables["main.items"] == seen


def test_describe_before_it_is_served(pg_tables: None) -> None:
    class Computed(CustomProvider):
        def tables(self) -> dict[str, Any]:
            return {"main.t": {"id": int}}

    assert Computed(grants=EVERYTHING).describe().tables == {"main.t": {"id": "BIGINT"}}
    postgres = Postgres(**PG, sslmode="disable", tables=["public.users"], grants=EVERYTHING)
    assert postgres.describe().tables["public.users"]["name"] == "VARCHAR"
