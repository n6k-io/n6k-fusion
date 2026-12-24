"""A connection's context, given by the host that authenticated it: `$name` in grants, and
`n6k_fusion.context()` inside Python callbacks."""

from collections.abc import Callable
from decimal import Decimal

import duckdb
import n6k_fusion
import psycopg
import pyarrow as pa
import pyarrow.compute as pc
import pytest
from helpers import EVERYTHING, PG, PG_DATABASE, add_postgres, connect, run_within
from n6k_fusion import CustomProvider, PythonDatabase, Server, _core
from n6k_fusion.grants import Grants

DOCS = pa.table(
    {
        "id": pa.array([1, 2, 3, 4], pa.int64()),
        "owner": ["ann", "bob", "ann", "x' OR '1'='1"],
        "tenant": pa.array([1, 1, 2, 2], pa.int64()),
    }
)


@pytest.fixture
def owned(server: Server) -> Callable[[Grants], None]:
    def add(grants: Grants) -> None:
        database = PythonDatabase()
        database.table("main.docs", lambda: DOCS)
        database.set_grants(grants)
        server.add("d", database)

    return add


def ids(con: duckdb.DuckDBPyConnection) -> list[int]:
    return sorted(row[0] for row in run_within(con, "SELECT id FROM d.main.docs"))


def test_typed_values(owned: Callable[..., None], host: str) -> None:
    owned({"main.docs": {"select": "tenant = $tenant AND owner = $sub"}})
    assert ids(connect(host, "ann/2")) == [3]


def test_callbacks_see_the_context(server: Server, host: str) -> None:
    seen: list[dict[str, object]] = []

    def docs() -> pa.Table:
        seen.append(n6k_fusion.context())
        return DOCS

    database = PythonDatabase()
    database.table("main.docs", docs, returns=DOCS.schema, cache=False)
    server.add("d", database)
    run_within(connect(host, "ann/1"), "SELECT count(*) FROM d.main.docs")
    assert seen[-1] == {"sub": "ann", "tenant": 1}


def test_subclass_scan_sees_the_context(server: Server, host: str) -> None:
    class Mine(CustomProvider):
        def tables(self) -> dict[str, pa.Schema]:
            return {"main.docs": DOCS.schema}

        def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
            sub = n6k_fusion.context()["sub"]
            return DOCS.filter(pc.equal(DOCS["owner"], sub)).select(columns)

    server.add("d", Mine(grants=EVERYTHING))
    assert ids(connect(host, "bob/1")) == [2]


def test_postgres_grant_reads_the_context(
    reset_postgres: None, server: Server, host: str, statements: Callable[[], list[str]]
) -> None:
    add_postgres(server, "d", public__users={"select": "tenant = $tenant"})
    rows = run_within(connect(host, "ann/2"), "SELECT name FROM d.public.users")
    assert rows == [("bob",)]
    # The value is a parameter of the statement, never its text.
    assert any("tenant = $1" in s and "= 2" not in s for s in statements()), statements()


@pytest.mark.parametrize("sub", ["a'b", "a''b", "a\\'b", "zz\\' OR 1=1) --"])
def test_postgres_grant_matches_only_the_exact_user(reset_postgres: None, server: Server, host: str, sub: str) -> None:
    others = ["a'b", "a''b", "a\\'b", "zz\\' OR 1=1) --", "ann"]
    with psycopg.connect(host=PG["host"], dbname=PG_DATABASE, user=PG["user"], autocommit=True) as conn:
        conn.execute("DELETE FROM public.users")
        for i, name in enumerate(others):
            conn.execute("INSERT INTO public.users VALUES (%s, %s, 1)", [i, name])
    add_postgres(server, "d", public__users={"select": "name = $sub"})
    assert run_within(connect(host, f"{sub}/1"), "SELECT name FROM d.public.users") == [(sub,)]


def test_context_outside_a_callback_is_an_error() -> None:
    with pytest.raises(LookupError):
        n6k_fusion.context()


@pytest.mark.parametrize("value", [2**63, Decimal(1)], ids=["large", "decimal"])
def test_context_value_that_does_not_fit(value: object) -> None:
    with pytest.raises(ValueError, match='context value "id"'):
        _core.Connection(_core.Server(1 << 20, 1 << 20, None, False), {"id": value}, [], {})
