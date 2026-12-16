import os
from collections.abc import Mapping

from n6k_fusion import _core
from n6k_fusion.grants import Grants, Verbs, specs_of, split_name
from n6k_fusion.provider import Provider


class Files(Provider):
    """Tables that are Parquet files on the server's disk: ``{"schema.table": path}``. Clients only read them.

    A path is a file, a directory ending in ``/``, or a directory's files by a glob: ``/data/events/*.parquet``. With
    the last two, files in ``name=value`` directories are found too, and each ``name`` is a ``VARCHAR`` column. A
    grant on such a column keeps files it hides from being opened.

    The columns are read when it is added to a server, and at each ``sync``. The files are found for each read."""

    def __init__(self, tables: Mapping[str, str | os.PathLike[str]], *, grants: Grants) -> None:
        super().__init__(grants)
        self._paths: dict[tuple[str, str], str] = {}
        for name, path in tables.items():
            self._paths[self._new(name)] = os.fspath(path)

    def _new(self, name: str) -> tuple[str, str]:
        if (of := split_name(name)) in self._paths:
            raise ValueError(f"{'.'.join(of)} is already a table")
        return of

    def _open(self) -> _core.Database:
        return _core.open_files([(*of, path) for of, path in self._paths.items()])

    def add_table(self, name: str, path: str | os.PathLike[str], *, grants: Verbs | None = None) -> None:
        """``grants`` are this table's, ``{verb: ...}``. Without, a grant of ``"*"`` is for it, or it is not served until
        ``set_grants`` names it. Where it is served, attached clients are told. If its grants do not fit it, it is not
        added."""
        own = [] if grants is None else specs_of({name: grants})
        with self._lock:
            of, path = self._new(name), os.fspath(path)
            before, self._grants = self._grants, [*(self._grants or []), *own]
            try:
                if (database := self._current()) is not None:
                    self._replace(database.with_file((*of, path)), added=".".join(of))
            except ValueError:
                self._grants = before
                raise
            self._paths[of] = path

    def sync(self) -> None:
        """Reads the columns of every table again, wherever it is served. Attached clients are told, and need not attach
        again. A table whose files are gone, or that its grant no longer fits, is logged and not served until a sync
        finds it whole. Opens every file, but reads no rows. Blocks: from async code, use ``asyncio.to_thread``."""
        self._sync()
