import duckdb
import pyarrow as pa
import pytest

from n6k_fusion import Database

from test_attach import run_within

ITEMS = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("name", pa.string()),
        pa.field("price", pa.float64()),
        pa.field("cat", pa.string()),
    ]
)


class Recorder:
    def __init__(self) -> None:
        self.calls: list[list[dict[str, object]]] = []

    def __call__(self, rows: pa.Table) -> None:
        assert rows.schema.equals(ITEMS), rows.schema
        self.calls.append(rows.to_pylist())


@pytest.fixture
def inserted(database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> Recorder:
    recorder = Recorder()
    database.table("main.items", lambda: ITEMS.empty_table(), primary_keys=["id"], on_insert=recorder)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    return recorder


def test_insert_one_row(client: duckdb.DuckDBPyConnection, inserted: Recorder) -> None:
    assert run_within(client, "INSERT INTO db.main.items VALUES (9, 'z', 9.0, 'x')") == [(1,)]
    assert inserted.calls == [[{"id": 9, "name": "z", "price": 9.0, "cat": "x"}]]


def test_insert_many_rows_is_one_call(client: duckdb.DuckDBPyConnection, inserted: Recorder) -> None:
    assert run_within(client, "INSERT INTO db.main.items VALUES (1, 'a', 1.0, 'x'), (2, 'b', 2.0, 'y')") == [(2,)]
    assert inserted.calls == [
        [{"id": 1, "name": "a", "price": 1.0, "cat": "x"}, {"id": 2, "name": "b", "price": 2.0, "cat": "y"}]
    ]


def test_insert_some_columns_fills_nulls(client: duckdb.DuckDBPyConnection, inserted: Recorder) -> None:
    assert run_within(client, "INSERT INTO db.main.items (name, id) VALUES ('r', 12)") == [(1,)]
    assert inserted.calls == [[{"id": 12, "name": "r", "price": None, "cat": None}]]


def test_insert_select(client: duckdb.DuckDBPyConnection, inserted: Recorder) -> None:
    sql = "INSERT INTO db.main.items SELECT range, 'n' || range, range * 1.5, 'x' FROM range(3)"
    assert run_within(client, sql) == [(3,)]
    assert [row["id"] for call in inserted.calls for row in call] == [0, 1, 2]


def test_large_insert_respects_credits(client: duckdb.DuckDBPyConnection, inserted: Recorder) -> None:
    n = 50_000
    sql = f"INSERT INTO db.main.items SELECT range, 'n', 1.0, 'x' FROM range({n})"
    assert run_within(client, sql, seconds=30) == [(n,)]
    assert sorted(row["id"] for call in inserted.calls for row in call) == list(range(n))
    assert len(inserted.calls) == 1


def test_insert_listed_as_verb(client: duckdb.DuckDBPyConnection, inserted: Recorder) -> None:
    verbs = client.execute("SELECT verbs FROM n6k_table_permissions('db') WHERE name = 'items'").fetchall()
    assert verbs == [(["select", "insert"],)]


def test_insert_without_hook_is_refused(database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    database.table("main.items", lambda: ITEMS.empty_table())
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    with pytest.raises(duckdb.Error):
        run_within(client, "INSERT INTO db.main.items VALUES (9, 'z', 9.0, 'x')")


def test_python_error_fails_the_insert(database: Database, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    def refuse(rows: pa.Table) -> None:
        raise ValueError("no room for row 9")

    database.table("main.items", lambda: ITEMS.empty_table(), on_insert=refuse)
    client.execute(f"ATTACH 'n6k://{server_url}' AS db (TYPE n6k)")
    with pytest.raises(duckdb.Error, match="no room for row 9"):
        run_within(client, "INSERT INTO db.main.items VALUES (9, 'z', 9.0, 'x')")
