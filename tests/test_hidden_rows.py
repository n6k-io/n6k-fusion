"""What a `scan` is asked for so that its hidden rows can be dropped. The rest: `test_provider_contract.py`."""

import pyarrow as pa

from n6k_fusion import Database, Server

import plans
from providers import Held, Row
from test_security import run_plan
from test_writes import ITEMS

ROWS: list[Row] = [(1, "HIDDEN", 1.0, "x"), (2, "5", 2.0, "y"), (3, "7", 3.0, "y")]


class Asked(Database):
    def __init__(self) -> None:
        super().__init__(grants={"main.items": {"select": "cat = 'y'"}})
        self.asked: list[tuple[list[str], list[tuple[str, str, object]]]] = []

    def tables(self) -> dict[str, pa.Schema]:
        return {"main.items": ITEMS}

    def scan(self, table: str, columns: list[str], filters: list[tuple[str, str, object]]) -> pa.Table:
        self.asked.append((columns, filters))
        return Held(ROWS).table().select(columns)


async def test_filter_column_need_not_be_read(server: Server, server_url: str) -> None:
    """The grant's column is asked of `scan`, though the client wants another."""
    database = Asked()
    server.add("d", database)
    end, seen = await run_plan(server_url, plans.query(plans.select(plans.items("d"), 4, plans.field(1)), 1), catalog="d")
    assert "exception_message" not in end and b"HIDDEN" not in seen
    [(columns, filters)] = database.asked
    assert sorted(columns) == ["cat", "name"] and ("cat", "=", "y") in filters
