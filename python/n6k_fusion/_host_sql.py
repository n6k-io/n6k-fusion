from types import TracebackType
from typing import TYPE_CHECKING, Any, Self

from n6k_fusion import _core
from n6k_fusion._rows import Rows

if TYPE_CHECKING:
    from n6k_fusion.server import Server


class HostSession:
    """SQL from the host, run as a client with ``context`` would run it (``Server.session``): its grants, ``include``
    and limits hold, and ``on_event`` is told. DataFusion's SQL, with each table named ``catalog.schema.table``; with
    one database served, ``schema.table`` or ``table`` will do, and the schema is ``main`` if not given. ``/``, ``//`` and
    ``^`` are DuckDB's: ``7 / 2`` is 3.5, ``7 // 2`` is 3 and ``2 ^ 3`` is 8.

    Its statements are one transaction, until ``commit`` or ``rollback``; one that is refused before it runs leaves it
    as it was, and one that fails while it runs rolls it back, so that those after it fail until ``rollback``. Leaving
    ``async with``, or ``close``, rolls back what is not committed.

    ``PermissionError`` refuses what the context may not reach, ``NotImplementedError`` what is not served, and
    ``ValueError`` the rest, of which ``OutOfMemory``, ``Unavailable`` and ``InternalError`` are kinds."""

    def __init__(self, server: Server, context: dict[str, object]) -> None:
        self._server = server
        self._kept: dict[str, Any] = {}
        self._core = _core.Local(server._core, context, self._kept)

    async def query(self, sql: str) -> Rows:
        """The rows of a statement that writes nothing."""
        self._server._serve_here()
        rows: Rows = await self._core.query(sql)
        return rows

    async def execute(self, sql: str) -> int:
        """How many rows an ``INSERT``, ``UPDATE`` or ``DELETE`` wrote."""
        self._server._serve_here()
        count: int = await self._core.execute(sql)
        return count

    async def run(self, sql: str) -> list[Rows | int | None]:
        """Each statement of ``sql`` in turn, as Postgres runs them: ``Rows`` for a read, how many rows a write wrote, and
        ``None`` for ``BEGIN``, ``COMMIT`` and ``ROLLBACK``. ``BEGIN`` changes nothing; the first error is raised, and
        what is not committed is rolled back, so that what follows fails until ``ROLLBACK``."""
        self._server._serve_here()
        ran: list[Rows | int | None] = await self._core.run(sql)
        return ran

    async def commit(self) -> None:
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
