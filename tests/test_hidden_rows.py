"""What a `scan` is asked for so that its hidden rows can be dropped."""

import duckdb
import pyarrow as pa
from helpers import ITEMS, run_within
from n6k_fusion import CustomProvider, Server
from providers import table_of


class Asked(CustomProvider):
    def __init__(self) -> None:
        super().__init__()
        self.asked: list[tuple[list[str], list[tuple[str, str, object]]]] = []

    def tables(self) -> dict[str, pa.Schema]:
        return {"main.items": ITEMS}

    def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
        self.asked.append((columns, filters))
        return table_of([(1, "HIDDEN", 1.0, "x"), (2, "5", 2.0, "y"), (3, "7", 3.0, "y")]).select(columns)


def test_filter_column_need_not_be_read(server: Server, server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    """The grant's column is asked of `scan`, though the client wants another."""
    database = Asked()
    server.add("d", database, grants={"main.items": {"select": "cat = 'y'"}})
    client.execute(f"ATTACH 'n6k://{server_url}' AS d (TYPE n6k)")
    assert run_within(client, "SELECT name FROM d.main.items") == [("5",), ("7",)]
    [(columns, filters)] = database.asked
    assert sorted(columns) == ["cat", "name"] and ("cat", "=", "y") in filters
