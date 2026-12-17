import asyncio
import inspect
import weakref
from collections.abc import Awaitable, Mapping
from typing import Any

from n6k_fusion import _context, _core
from n6k_fusion._backend import Backend, Problems
from n6k_fusion._rows import Rows
from n6k_fusion.grants import Grants, split_name
from n6k_fusion.provider import Provider

Filter = tuple[str, str, object]


class _CustomBackend(Backend):
    def __init__(self, grants: Grants, provider: CustomProvider) -> None:
        super().__init__(grants)
        # Whoever opens it holds the provider.
        self.provider = weakref.ref(provider)

    def reopen(self, database: _core.Database) -> tuple[_core.Database, Problems]:
        return self.open(), []

    def await_on_server_loop(self, value: Any) -> Any:
        """``value``, awaited on the event loop of a server that serves if it is awaitable. Runs off that loop."""
        if not inspect.isawaitable(value):
            return value
        current = _context.current.get()
        return asyncio.run_coroutine_threadsafe(_await_in_context(value, current), self.running_loop()).result()

    def open(self) -> _core.Database:
        provider = self.provider()
        assert provider is not None
        schemas = {split_name(table): _schema_of(table, schema) for table, schema in provider.tables().items()}
        keys = {split_name(table): list(columns) for table, columns in provider.primary_keys().items()}
        if unknown := sorted(f"{s}.{t}" for s, t in keys.keys() - schemas.keys()):
            raise ValueError(f"primary_keys names tables that tables() does not: {unknown}")
        tables = [(s, t, schema, keys.get((s, t), [])) for (s, t), schema in schemas.items()]
        result = self.await_on_server_loop

        def scan(schema: str, table: str, columns: list[str], filters: list[Filter]) -> Any:
            return result(provider.scan(f"{schema}.{table}", columns, filters))

        def insert(schema: str, table: str, rows: Any) -> None:
            result(provider.insert(f"{schema}.{table}", rows))

        def update(schema: str, table: str, rows: Any, columns: list[str]) -> None:
            result(provider.update(f"{schema}.{table}", rows, columns))

        def delete(schema: str, table: str, keys: Any) -> None:
            result(provider.delete(f"{schema}.{table}", keys))

        def merge(schema: str, table: str, inserts: Any, updates: Any, columns: list[str], deletes: Any) -> None:
            result(provider.merge(f"{schema}.{table}", inserts, updates, columns, deletes))

        def overrides(method: str) -> bool:
            return getattr(type(provider), method) is not getattr(CustomProvider, method)

        return _core.open_scanning(
            tables,
            scan,
            insert if overrides("insert") else None,
            update if overrides("update") else None,
            delete if overrides("delete") else None,
            merge if overrides("merge") else None,
        )


def _schema_of(table: str, declared: Any) -> _core.Schema:
    try:
        return _core.Schema(declared)
    except ValueError as exc:
        raise ValueError(f"{table}: {exc}") from exc


async def _await_in_context(value: Any, current: _context.Current | str) -> Any:
    """On the serving loop the caller's context is not current."""
    with _context.current_set_to(current):
        return await value


class CustomProvider(Provider):
    """Tables you compute yourself, in a subclass that overrides ``tables`` and ``scan``, and optionally
    ``primary_keys`` and the writes. Any but ``tables`` and ``primary_keys`` may be async: it runs on the event loop of a
    server that serves it.

    It has no transactions: a client's transaction may write to it once, and then write nothing else."""

    def __init__(self, *, grants: Grants) -> None:
        super().__init__(_CustomBackend(grants, self))

    def tables(self) -> Mapping[str, Any]:
        """``{"schema.table": columns}``, each as ``returns`` of a ``PythonDatabase`` table is; read when a server opens it, on a thread, and at each ``sync``."""
        raise NotImplementedError

    def scan(self, table: str, columns: list[str], filters: list[Filter]) -> Any:
        """``table``'s rows, ``columns`` only, as a ``PythonDatabase`` table's function returns them. ``filters`` (``(column, op, value)``) may be used to
        read less; every row returned is filtered again, so ignoring them is correct. May be async.
        A reader is read only as far as the client's memory goes (``Server(client_memory_limit=...)``)."""
        raise NotImplementedError

    def primary_keys(self) -> dict[str, list[str]]:
        """``{"schema.table": [column, ...]}``; UPDATE and DELETE address rows by them."""
        return {}

    def insert(self, table: str, rows: Rows) -> Awaitable[None] | None:
        """Rows a transaction inserted, at COMMIT; raising fails the commit. May be async.
        Called for an INSERT of no rows too; ``update`` and ``delete`` are not called for none.
        Not overridden: the database takes no inserts. Likewise ``update`` and ``delete``."""
        raise NotImplementedError

    def update(self, table: str, rows: Rows, columns: list[str]) -> Awaitable[None] | None:
        """An UPDATE, at COMMIT: ``rows`` holds the primary key, then the ``columns`` it set, new values."""
        raise NotImplementedError

    def delete(self, table: str, keys: Rows) -> Awaitable[None] | None:
        """A DELETE, at COMMIT: the primary keys of the rows it deleted."""
        raise NotImplementedError

    def merge(
        self, table: str, inserts: Rows, updates: Rows, columns: list[str], deletes: Rows
    ) -> Awaitable[None] | None:
        """One statement that changes rows in more than one way (``MERGE``, ``ON CONFLICT DO UPDATE``), at COMMIT:
        ``inserts`` is what ``insert`` is given, ``updates`` and ``columns`` what ``update`` is, and ``deletes`` what
        ``delete`` is. Any may hold no rows. Raising fails the commit, and must leave nothing changed."""
        raise NotImplementedError

    def sync(self) -> None:
        """Calls ``tables`` and ``primary_keys`` again, wherever it is served. Attached clients are told, and need not attach
        again. A table that is gone is logged and not served. One that its grant no longer fits is logged and stays
        listed: what reads it fails with that, until a sync finds it whole."""
        self._backend.sync()
