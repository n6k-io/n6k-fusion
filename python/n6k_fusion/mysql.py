from collections.abc import Sequence

from n6k_fusion import _core
from n6k_fusion._backend import Backend, Checked, Searched
from n6k_fusion.grants import Grants, split_name
from n6k_fusion.limiter import Limiter
from n6k_fusion.provider import Provider


class _MySQLBackend(Backend):
    def __init__(
        self, grants: Grants, url: str, tables: list[tuple[str, str]] | None, block_networks: list[str]
    ) -> None:
        super().__init__(grants)
        self.url = url
        self.tables = tables
        self.block_networks = block_networks

    def open(self) -> _core.Provider:
        return self.limited(_core.open_mysql(self.url, self.tables, self.block_networks))

    def check(self) -> Checked:
        checked: Checked = _core.check_mysql(self.url, self.block_networks)
        return checked

    def search(self, query: str, limit: int, root: str | None) -> Searched:
        found: Searched = _core.search_mysql(self.url, self.block_networks, query, limit, root)
        return found


class MySQL(Provider):
    """A MySQL server, only read: ``url`` is ``mysql://user:password@host:3306``. Each of its databases is a schema.
    ``tables`` are those it has to grant (``["database.table"]``); without, all the tables and views the user may see, of
    which there must be one. Those are found when a server opens it and at each ``sync``. Connects once added to a server,
    on a thread.

    ``block_networks`` are CIDRs not to connect to, checked on each address the host resolves to when it connects.

    ``limiter`` is for the queries on this, and on every other provider given it: see ``Limiter``."""

    def __init__(
        self,
        url: str,
        *,
        grants: Grants,
        tables: Sequence[str] | None = None,
        block_networks: Sequence[str] = (),
        limiter: Limiter | None = None,
    ) -> None:
        if isinstance(tables, str):
            raise TypeError(f"tables is a list of names, not {tables!r}")
        names = None if tables is None else [split_name(table) for table in tables]
        super().__init__(_MySQLBackend(grants, url, names, list(block_networks)))
        self._backend.limiter = limiter and limiter._of_databases()

    def sync(self) -> None:
        """Takes up changes to its tables, as ``Postgres.sync`` does. Raises if MySQL cannot be reached, and what was
        served still is. Blocks: from async code, use ``asyncio.to_thread``."""
        self._backend.sync()
