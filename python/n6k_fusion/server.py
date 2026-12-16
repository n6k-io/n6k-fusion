import asyncio
import inspect
import logging
from typing import Any

import pyarrow as pa
from starlette.websockets import WebSocket, WebSocketDisconnect

from n6k_fusion import _context, _core
from n6k_fusion._core import Connection
from n6k_fusion.database import Database, Filter, _grant_specs, _split
from n6k_fusion.postgres import Postgres

_log = logging.getLogger(__name__)


class Server:
    """Serves databases over the n6k protocol, each under the name a client attaches.

    ``memory_limit`` is what the server may hold for all its clients, in bytes, and ``client_memory_limit`` for each
    connection: a statement that needs more fails, and its transaction rolls back. An INSERT into Postgres holds its
    rows about three times over while it is sent. The host limits how many connections a client opens.

    ``idle_timeout`` is how many seconds a transaction may wait for its client: for the next statement, for rows, or
    for it to take those it is sent. Then it is rolled back, and the client told; its connection goes on. Without one,
    an idle client keeps what it holds: memory, and in Postgres a connection and its locks."""

    def __init__(
        self,
        *,
        memory_limit: int = 1 << 30,
        client_memory_limit: int = 256 << 20,
        idle_timeout: float | None = None,
    ) -> None:
        if memory_limit <= 0 or client_memory_limit <= 0:
            raise ValueError("a memory limit is a positive number of bytes")
        if idle_timeout is not None and not 0 < idle_timeout < float("inf"):
            raise ValueError("idle_timeout is a positive number of seconds, or None")
        self._core = _core.Server(memory_limit, client_memory_limit, idle_timeout)
        self._loop: asyncio.AbstractEventLoop | None = None

    def add(self, name: str, database: Database) -> None:
        """``name`` is what a client's ``ATTACH … AS name`` (or its ``catalog`` option) names.
        Grants are checked here, so a table they name must already exist."""
        grants = None if database._grants is None else _grant_specs(database._grants)
        if isinstance(database, Postgres):
            self._core.add_postgres(name, database._params, grants or [])
            return
        if not database._computes_tables():
            self._core.add(name, database._core, grants)
            return
        schemas = {_split(table): schema for table, schema in database.tables().items()}
        keys = {_split(table): list(columns) for table, columns in database.primary_keys().items()}
        if unknown := sorted(f"{s}.{t}" for s, t in keys.keys() - schemas.keys()):
            raise ValueError(f"primary_keys names tables that tables() does not: {unknown}")
        tables = [
            (s, t, schema.serialize().to_pybytes(), keys.get((s, t), [])) for (s, t), schema in schemas.items()
        ]

        def scan(schema: str, table: str, columns: list[str], filters: list[Filter]) -> pa.Table | pa.RecordBatchReader:
            result = self._resolve(database.scan(f"{schema}.{table}", columns, filters))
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
            self._resolve(database.insert(f"{schema}.{table}", pa.table(rows)))

        def update(schema: str, table: str, rows: Any, columns: list[str]) -> None:
            self._resolve(database.update(f"{schema}.{table}", pa.table(rows), columns))

        def delete(schema: str, table: str, keys: Any) -> None:
            self._resolve(database.delete(f"{schema}.{table}", pa.table(keys)))

        def merge(schema: str, table: str, inserts: Any, updates: Any, columns: list[str], deletes: Any) -> None:
            rows = pa.table(inserts), pa.table(updates), columns, pa.table(deletes)
            self._resolve(database.merge(f"{schema}.{table}", *rows))

        self._core.add_scanning(
            name,
            tables,
            scan,
            insert if database._overrides("insert") else None,
            update if database._overrides("update") else None,
            delete if database._overrides("delete") else None,
            merge if database._overrides("merge") else None,
            grants,
        )

    def refresh(self, name: str) -> None:
        """Takes up changes to the tables of the ``Postgres`` database served as ``name``, such as an
        ``ALTER TABLE``. Attached clients are told, and need not attach again; open transactions go on.
        A granted table that is gone, or whose filter no longer fits it, is logged and not served until a
        refresh finds it whole. Blocks: from async code, use ``asyncio.to_thread``."""
        for problem in self._core.refresh(name):
            _log.warning("%s: not serving %s", name, problem)

    def _resolve(self, value: Any) -> Any:
        """``value``, awaited on the serving event loop if it is awaitable. Runs off that loop."""
        if not inspect.isawaitable(value):
            return value
        if self._loop is None:
            raise RuntimeError("an async database method ran before the server served")
        values = _context._current.get({})
        return asyncio.run_coroutine_threadsafe(_awaited(value, values), self._loop).result()

    async def serve(self, websocket: WebSocket, context: dict[str, object] | None = None) -> None:
        """Serves one client. ``context`` is what the host knows of it after its own auth (e.g.
        ``{"sub": ..., "tenant": ...}``): grant filters read it as ``$name``, callbacks as
        ``n6k_fusion.context()``. A grant naming a value the context lacks refuses the attach.
        Values are ``str``, ``int``, ``float``, ``bool`` or ``None``: any other raises ``ValueError``,
        with the socket already accepted."""
        self._loop = asyncio.get_running_loop()
        await websocket.accept()
        connection = Connection(self._core, context or {})
        sending = asyncio.Lock()

        async def send(frame: bytes) -> None:
            async with sending:
                await websocket.send_bytes(frame)

        async def forward_link_frames() -> None:
            while (frame := await connection.next_frame()) is not None:
                await send(frame)

        writer = asyncio.create_task(forward_link_frames())
        try:
            while True:
                frames, close = connection.receive(await websocket.receive_bytes())
                for frame in frames:
                    await send(frame)
                if close:
                    await websocket.close(code=1002)
                    return
        except WebSocketDisconnect:
            pass
        finally:
            connection.close()
            writer.cancel()


async def _awaited(value: Any, values: dict[str, object]) -> Any:
    """Awaits on the serving loop, where the caller's context is not current: set it again."""
    token = _context._current.set(values)
    try:
        return await value
    finally:
        _context._current.reset(token)
