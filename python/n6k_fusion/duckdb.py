import os

from n6k_fusion import _core
from n6k_fusion._backend import Backend, Checked, Searched
from n6k_fusion.grants import Grants
from n6k_fusion.limiter import Limiter
from n6k_fusion.provider import Provider


class _DuckDBBackend(Backend):
    def __init__(self, grants: Grants, db: _core.DuckDb, catalog: str | None) -> None:
        super().__init__(grants)
        self.db = db
        self.catalog = catalog

    def open(self) -> _core.Provider:
        return self.limited(self.db.open(self.catalog))

    def check(self) -> Checked:
        checked: Checked = self.db.check(self.catalog)
        return checked

    def search(self, query: str, limit: int, root: str | None) -> Searched:
        found: Searched = self.db.search(self.catalog, query, limit, root)
        return found


class DuckDB:
    """A DuckDB database, open in this process: ``path``, or one in memory. ``secrets`` are made, ``{name: {parameter:
    value}}``, then ``sql`` (a file) is run. ``provider`` gives one of its catalogs, for a ``Server`` to ``add``.

    ``lockdown``: once ``sql`` has run, no files, extensions or setting changes; in memory, no local file system.

    ``limiter`` is for the queries on all its catalogs, and on every other provider given it: see ``Limiter``."""

    def __init__(
        self,
        path: str | os.PathLike[str] | None = None,
        *,
        read_only: bool = False,
        sql: str | os.PathLike[str] | None = None,
        secrets: dict[str, dict[str, str]] | None = None,
        lockdown: bool = False,
        limiter: Limiter | None = None,
    ) -> None:
        self._limiter = limiter and limiter._of_databases()
        given = [(name, list(params.items())) for name, params in (secrets or {}).items()]
        self._core = _core.DuckDb(path, read_only, sql, given, lockdown)

    def provider(self, catalog: str | None = None, *, grants: Grants) -> Provider:
        """``catalog``: one attached to it; without, the database itself."""
        backend = _DuckDBBackend(grants, self._core, catalog)
        backend.limiter = self._limiter
        return Provider(backend)
