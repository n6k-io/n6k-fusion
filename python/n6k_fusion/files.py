import os
from collections.abc import Mapping
from typing import NotRequired, TypedDict

from n6k_fusion import _core
from n6k_fusion._backend import Backend
from n6k_fusion.grants import Grants, Verbs, specs_of, split_name
from n6k_fusion.provider import Provider


class FileTable(TypedDict):
    path: str | os.PathLike[str]
    sheet: NotRequired[str]
    columns: NotRequired[Mapping[str, str]]


_Table = tuple[str, str | None, list[tuple[str, str]]]


def _table_of(given: str | os.PathLike[str] | FileTable) -> _Table:
    if isinstance(given, Mapping):
        return os.fspath(given["path"]), given.get("sheet"), list(given.get("columns", {}).items())
    return os.fspath(given), None, []


class _FilesBackend(Backend):
    def __init__(self, grants: Grants) -> None:
        super().__init__(grants)
        self.paths: dict[tuple[str, str], _Table] = {}

    def open(self) -> _core.Database:
        return _core.open_files([(*of, *table) for of, table in self.paths.items()])

    def parse_unused_name(self, name: str) -> tuple[str, str]:
        if (of := split_name(name)) in self.paths:
            raise ValueError(f"{'.'.join(of)} is already a table")
        return of


class Files(Provider):
    """Tables that are Parquet, CSV or xlsx files on the server's disk: ``{"schema.table": path}``. Clients only read
    them.

    A path is a file, a directory ending in ``/`` (of Parquet files), or a directory's files by a glob:
    ``/data/events/*.csv``. With the last two, files in ``name=value`` directories are found too, and each ``name`` is
    a ``VARCHAR`` column. A grant on such a column keeps files it hides from being opened. An xlsx table is one file.

    In place of a path, ``{"path": ..., "sheet": ..., "columns": {"year": "INTEGER"}}``: ``sheet`` is an xlsx file's,
    its first without; ``columns`` serves those named as the SQL type given, and a value that does not fit it fails the
    read. The first row of a CSV file or a sheet names its columns, and the type of each is of the values found.

    The columns are read when a server opens it, and at each ``sync``. The files are found for each read."""

    _backend: _FilesBackend

    def __init__(self, tables: Mapping[str, str | os.PathLike[str] | FileTable], *, grants: Grants) -> None:
        backend = _FilesBackend(grants)
        for name, table in tables.items():
            backend.paths[backend.parse_unused_name(name)] = _table_of(table)
        super().__init__(backend)

    def add_table(self, name: str, path: str | os.PathLike[str] | FileTable, *, grants: Verbs | None = None) -> None:
        """``grants`` are this table's, ``{verb: ...}``. Without, a grant of ``"*"`` is for it, or it is not served until
        ``set_grants`` names it. Where it is served, attached clients are told. If its grants do not fit it, it is not
        added."""
        own = [] if grants is None else specs_of({name: grants})
        backend = self._backend
        with backend.locked_after_opening():
            of, table = backend.parse_unused_name(name), _table_of(path)
            served = backend.database()
            database = None if served is None else served.with_file((*of, *table))
            backend.provided.add_grants(own, database, ".".join(of))
            backend.paths[of] = table

    def sync(self) -> None:
        """Reads the columns of every table again, wherever it is served. Attached clients are told, and need not attach
        again. A table whose files are gone, or that its grant no longer fits, is logged and not served until a sync
        finds it whole. Opens every file, but reads no rows. Blocks: from async code, use ``asyncio.to_thread``."""
        self._backend.sync()
