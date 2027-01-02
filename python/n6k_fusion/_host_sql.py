import asyncio
from collections.abc import Awaitable, Callable
from types import TracebackType
from typing import TYPE_CHECKING, Any, Literal, Self

from n6k_fusion import _core
from n6k_fusion._rows import Rows

if TYPE_CHECKING:
    from n6k_fusion.server import Server

Dialect = Literal["duckdb", "datafusion"]


class HostSession:
    """SQL from the host, run as a client with ``context`` would run it (``Server.session``): its grants, ``include``
    and limits hold, and ``on_event`` is told. DuckDB's SQL, or DataFusion's with ``dialect="datafusion"``, with each
    table named ``catalog.schema.table``; with one database served, ``schema.table`` or ``table`` will do, and the schema is
    ``main`` if not given. ``/``, ``//`` and ``^`` are DuckDB's in both: ``7 / 2`` is 3.5, ``7 // 2`` is 3 and ``2 ^ 3`` is 8.

    Its statements are one transaction, until ``commit`` or ``rollback``; one that is refused before it runs leaves it
    as it was, and one that fails while it runs rolls it back, so that those after it fail until ``rollback``. Leaving
    ``async with``, or ``close``, rolls back what is not committed.

    With ``autocommit`` each is a transaction of its own, committed before its result is given, and one that fails
    undoes only itself; ``commit`` and ``rollback`` then do nothing. ``run("BEGIN")`` starts a transaction as above, which
    ``COMMIT``, ``ROLLBACK``, ``commit`` or ``rollback`` ends.

    ``PermissionError`` refuses what the context may not reach, ``NotImplementedError`` what is not served, and
    ``ValueError`` the rest, of which ``OutOfMemory``, ``Unavailable`` and ``InternalError`` are kinds; ``LimitReached``
    is one of ``Unavailable``."""

    def __init__(self, server: Server, context: dict[str, object], autocommit: bool) -> None:
        self._server = server
        self._kept: dict[str, Any] = {}
        self._core = _core.Local(server._core, context, self._kept, autocommit)
        # But those that commit: they are not stopped.
        self._running: set[asyncio.Future[Any]] = set()

    async def _run(self, start: Callable[[], Awaitable[Any]]) -> Any:
        self._server._ensure_open()
        self._server._serve_here()
        running = asyncio.ensure_future(start())
        self._running.add(running)
        try:
            return await running
        except asyncio.CancelledError:
            task = asyncio.current_task()
            if self._server._is_closed and not (task is not None and task.cancelling()):
                self._server._ensure_open()
            raise
        finally:
            self._running.discard(running)

    async def _stop(self) -> None:
        """Once its server is closed."""
        for running in list(self._running):
            running.get_loop().call_soon_threadsafe(running.cancel)
        await self._core.rollback()

    async def query(self, sql: str, *, dialect: Dialect = "duckdb") -> Rows:
        """The rows of a statement that writes nothing."""
        rows: Rows = await self._run(lambda: self._core.query(sql, dialect))
        return rows

    async def execute(self, sql: str, *, dialect: Dialect = "duckdb") -> int:
        """How many rows an ``INSERT``, ``UPDATE`` or ``DELETE`` wrote."""
        count: int = await self._run(lambda: self._core.execute(sql, dialect))
        return count

    async def run(self, sql: str, *, dialect: Dialect = "duckdb") -> list[Rows | int | None]:
        """Each statement of ``sql`` in turn, as Postgres runs them: ``Rows`` for a read, how many rows a write wrote, and
        ``None`` for ``BEGIN``, ``COMMIT`` and ``ROLLBACK``. Without ``autocommit``, ``BEGIN`` changes nothing. The first
        error is raised, and what is not committed is rolled back, so that what follows in the transaction fails until
        ``ROLLBACK``."""
        ran: list[Rows | int | None] = await self._run(lambda: self._core.run(sql, dialect))
        return ran

    async def compile(self, sql: str, *, dialect: Dialect = "duckdb") -> str:
        """The plan of a statement, for ``run_plan``. It is of the tables as they are now: compile again once one
        changes. Nothing runs, and an error leaves the transaction as it was. ``NotImplementedError`` refuses a statement
        that reads metadata, ``generate_series`` or ``range``."""
        plan: str = await self._run(lambda: self._core.compile(sql, dialect))
        return plan

    async def run_plan(self, plan: str) -> list[Rows | int]:
        """A Substrait plan, as the JSON a DuckDB client sends: a list of its ``Rows`` if it reads, or returns what it
        writes, and else of how many rows it wrote. A table it names no database for is of the only one served. An error
        is as in ``run``. ``NotImplementedError`` refuses a plan of more than one relation, and ``ValueError`` one whose
        rows its client was to send."""
        ran: list[Rows | int] = await self._run(lambda: self._core.run_plan(plan))
        return ran

    async def commit(self) -> None:
        self._server._ensure_open()
        self._server._serve_here()
        await self._core.commit()

    async def rollback(self) -> None:
        await self._core.rollback()

    async def close(self) -> None:
        await self.rollback()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, traceback: TracebackType | None
    ) -> None:
        await self.close()
