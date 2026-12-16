import asyncio
import inspect
from collections.abc import Awaitable
from typing import Any

import pyarrow as pa

from n6k_fusion import _context, _core
from n6k_fusion.grants import Grants, split_name
from n6k_fusion.provider import Problems, Provider

Filter = tuple[str, str, object]


class CustomProvider(Provider):
    """Tables you compute yourself, in a subclass that overrides ``tables`` and ``scan``, and optionally
    ``primary_keys`` and the writes. Any but ``tables`` and ``primary_keys`` may be async: it runs on the event loop of a
    server that serves it.

    It has no transactions: a client's transaction may write to it once, and then write nothing else."""

    def __init__(self, *, grants: Grants) -> None:
        super().__init__(grants)

    def tables(self) -> dict[str, pa.Schema]:
        """``{"schema.table": schema}``; read when it is added to a server, and at each ``sync``."""
        raise NotImplementedError

    def scan(self, table: str, columns: list[str], filters: list[Filter]) -> pa.Table | pa.RecordBatchReader:
        """``table``'s rows, ``columns`` only. ``filters`` (``(column, op, value)``) may be used to
        read less; every row returned is filtered again, so ignoring them is correct. May be async.
        A reader is read only as far as the client's memory goes (``Server(client_memory_limit=...)``)."""
        raise NotImplementedError

    def primary_keys(self) -> dict[str, list[str]]:
        """``{"schema.table": [column, ...]}``; UPDATE and DELETE address rows by them."""
        return {}

    def insert(self, table: str, rows: pa.Table) -> Awaitable[None] | None:
        """Rows a transaction inserted, at COMMIT; raising fails the commit. May be async.
        Called for an INSERT of no rows too; ``update`` and ``delete`` are not called for none.
        Not overridden: the database takes no inserts. Likewise ``update`` and ``delete``."""
        raise NotImplementedError

    def update(self, table: str, rows: pa.Table, columns: list[str]) -> Awaitable[None] | None:
        """An UPDATE, at COMMIT: ``rows`` holds the primary key, then the ``columns`` it set, new values."""
        raise NotImplementedError

    def delete(self, table: str, keys: pa.Table) -> Awaitable[None] | None:
        """A DELETE, at COMMIT: the primary keys of the rows it deleted."""
        raise NotImplementedError

    def merge(
        self, table: str, inserts: pa.Table, updates: pa.Table, columns: list[str], deletes: pa.Table
    ) -> Awaitable[None] | None:
        """One statement that changes rows in more than one way (``MERGE``, ``ON CONFLICT DO UPDATE``), at COMMIT:
        ``inserts`` is what ``insert`` is given, ``updates`` and ``columns`` what ``update`` is, and ``deletes`` what
        ``delete`` is. Any may hold no rows. Raising fails the commit, and must leave nothing changed."""
        raise NotImplementedError

    def sync(self) -> None:
        """Calls ``tables`` and ``primary_keys`` again, wherever it is served. Attached clients are told, and need not attach
        again. A table that is gone, or that its grant no longer fits, is logged and not served until a sync finds it
        whole."""
        self._sync()

    def _reopen(self, database: _core.Database) -> tuple[_core.Database, Problems]:
        return self._open(), []

    def _overrides(self, method: str) -> bool:
        return getattr(type(self), method) is not getattr(CustomProvider, method)

    def _resolve(self, value: Any) -> Any:
        """``value``, awaited on the event loop of a server that serves if it is awaitable. Runs off that loop."""
        if not inspect.isawaitable(value):
            return value
        loops = [server._loop for ref in self._servers if (server := ref()) is not None]
        loop = next((loop for loop in loops if loop is not None and loop.is_running()), None)
        if loop is None:
            raise RuntimeError("an async method ran before its server served")
        values = _context._current.get({})
        return asyncio.run_coroutine_threadsafe(_awaited(value, values), loop).result()

    def _open(self) -> _core.Database:
        schemas = {split_name(table): schema for table, schema in self.tables().items()}
        keys = {split_name(table): list(columns) for table, columns in self.primary_keys().items()}
        if unknown := sorted(f"{s}.{t}" for s, t in keys.keys() - schemas.keys()):
            raise ValueError(f"primary_keys names tables that tables() does not: {unknown}")
        tables = [(s, t, schema.serialize().to_pybytes(), keys.get((s, t), [])) for (s, t), schema in schemas.items()]

        def scan(schema: str, table: str, columns: list[str], filters: list[Filter]) -> pa.Table | pa.RecordBatchReader:
            result = self._resolve(self.scan(f"{schema}.{table}", columns, filters))
            wanted = pa.schema([schemas[(schema, table)].field(c) for c in columns])
            if not isinstance(result, (pa.Table, pa.RecordBatchReader)):
                raise TypeError(f"{schema}.{table}: scan returned {type(result).__name__}, not a pyarrow Table")
            if result.schema.equals(wanted):
                return result
            try:
                if isinstance(result, pa.RecordBatchReader):
                    result.schema.empty_table().select(columns).cast(wanted)
                    return pa.RecordBatchReader.from_batches(wanted, (b.select(columns).cast(wanted) for b in result))
                return result.select(columns).cast(wanted)
            except (KeyError, pa.ArrowInvalid, pa.ArrowNotImplementedError) as exc:
                raise ValueError(f"{schema}.{table}: scan returned {result.schema}, not {wanted}") from exc

        def insert(schema: str, table: str, rows: Any) -> None:
            self._resolve(self.insert(f"{schema}.{table}", pa.table(rows)))

        def update(schema: str, table: str, rows: Any, columns: list[str]) -> None:
            self._resolve(self.update(f"{schema}.{table}", pa.table(rows), columns))

        def delete(schema: str, table: str, keys: Any) -> None:
            self._resolve(self.delete(f"{schema}.{table}", pa.table(keys)))

        def merge(schema: str, table: str, inserts: Any, updates: Any, columns: list[str], deletes: Any) -> None:
            rows = pa.table(inserts), pa.table(updates), columns, pa.table(deletes)
            self._resolve(self.merge(f"{schema}.{table}", *rows))

        return _core.open_scanning(
            tables,
            scan,
            insert if self._overrides("insert") else None,
            update if self._overrides("update") else None,
            delete if self._overrides("delete") else None,
            merge if self._overrides("merge") else None,
        )


async def _awaited(value: Any, values: dict[str, object]) -> Any:
    """Awaits on the serving loop, where the caller's context is not current: set it again."""
    token = _context._current.set(values)
    try:
        return await value
    finally:
        _context._current.reset(token)
