from collections.abc import Sequence

from n6k_fusion import _core
from n6k_fusion._backend import Backend, Checked, Searched
from n6k_fusion.grants import Grants, split_name
from n6k_fusion.limiter import Limiter
from n6k_fusion.provider import Provider


class _PostgresBackend(Backend):
    def __init__(
        self,
        grants: Grants,
        params: dict[str, str],
        tables: list[tuple[str, str]] | None,
        block_networks: list[str],
    ) -> None:
        super().__init__(grants)
        self.params = params
        self.tables = tables
        self.block_networks = block_networks

    def open(self) -> _core.Provider:
        return self.limited(_core.open_postgres(self.params, self.tables, self.block_networks))

    def check(self) -> Checked:
        checked: Checked = _core.check_postgres(self.params, self.block_networks)
        return checked

    def search(self, query: str, limit: int, root: str | None) -> Searched:
        found: Searched = _core.search_postgres(self.params, self.block_networks, query, limit, root)
        return found


class Postgres(Provider):
    """A Postgres database. ``tables`` are those it has to grant (``["schema.table"]``); without, all the
    tables and views ``user`` may read, of which there must be one, but no partition of another. Those are found when a server opens it and at each
    ``sync``, so a grant of ``"*"`` then shows a table made since.
    Connects once added to a server, on a thread. Each client transaction that reads or
    writes it has a connection of its own; a read outside one uses a shared pool.

    ``block_networks`` are CIDRs not to connect to, checked on each address ``host`` resolves to when it connects.

    ``limiter`` is for the queries on this, and on every other provider given it: see ``Limiter``."""

    def __init__(
        self,
        *,
        host: str,
        database: str,
        grants: Grants,
        tables: Sequence[str] | None = None,
        user: str = "postgres",
        password: str = "",
        port: int = 5432,
        sslmode: str = "verify-full",
        block_networks: Sequence[str] = (),
        limiter: Limiter | None = None,
    ) -> None:
        if isinstance(tables, str):
            raise TypeError(f"tables is a list of names, not {tables!r}")
        names = None if tables is None else [split_name(table) for table in tables]
        params = {"host": host, "port": str(port), "user": user, "db": database, "sslmode": sslmode}
        if password:
            params["pass"] = password
        super().__init__(_PostgresBackend(grants, params, names, list(block_networks)))
        self._backend.limiter = limiter and limiter._of_databases()

    def sync(self) -> None:
        """Takes up changes to its tables, such as an ``ALTER TABLE``, wherever it is served. Attached clients are told,
        and need not attach again; open transactions go on. A table that is gone is logged and not
        served. One that its grant no longer fits, or that may no longer be read, is logged and stays listed: what reads
        it fails with that, until a sync finds it whole. Raises if Postgres cannot be reached, and what was served still
        is. Blocks: from async code, use ``asyncio.to_thread``."""
        self._backend.sync()
