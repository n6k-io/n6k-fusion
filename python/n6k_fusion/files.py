import os
from collections.abc import Mapping, Sequence
from typing import NotRequired, TypedDict

from n6k_fusion import _core
from n6k_fusion._backend import Backend, Checked, Searched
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
    def __init__(
        self,
        grants: Grants,
        s3: Mapping[str, str] | None,
        dropbox: Mapping[str, str] | None,
        block_local_files: bool,
        block_networks: Sequence[str],
        env: Mapping[str, str] | None,
    ) -> None:
        super().__init__(grants)
        self.paths: dict[tuple[str, str], _Table] = {}
        self.s3 = None if s3 is None else dict(s3)
        self.dropbox = None if dropbox is None else dict(dropbox)
        self.block_local_files = block_local_files
        self.block_networks = list(block_networks)
        self.env = None if env is None else dict(env)

    def open(self) -> _core.Provider:
        tables = [(*of, *table) for of, table in self.paths.items()]
        return _core.open_files(tables, self.s3, self.dropbox, self.block_local_files, self.block_networks, self.env)

    def check(self) -> Checked:
        paths = [path for path, _, _ in self.paths.values()]
        checked: Checked = _core.check_files(paths, *self._settings())
        return checked

    def search(self, query: str, limit: int, root: str | None) -> Searched:
        if root is None:
            raise ValueError("a search of files is of a folder: give its root")
        found: Searched = _core.search_files(root, query, limit, *self._settings())
        return found

    def _settings(self) -> tuple[dict[str, str] | None, dict[str, str] | None, bool, list[str], dict[str, str] | None]:
        return self.s3, self.dropbox, self.block_local_files, self.block_networks, self.env

    def parse_unused_name(self, name: str) -> tuple[str, str]:
        if (of := split_name(name)) in self.paths:
            raise ValueError(f"{'.'.join(of)} is already a table")
        return of


class Files(Provider):
    """Tables that are Parquet, CSV or xlsx files: ``{"schema.table": path}``. Clients only read them.

    A path is on the server's disk, or is an ``s3://bucket/...``, ``https://...`` or ``dropbox:///...`` URL. Over
    HTTP, a path is of one file; a Dropbox share link is read as the file it shares.

    ``s3`` takes ``profile``, ``region``, ``endpoint``, ``access_key_id``, ``secret_access_key`` and
    ``session_token``; what it does not give is taken from the ``AWS_`` environment variables, then the profile in
    ``~/.aws``, then the instance's role. ``dropbox`` takes ``app_key``, ``app_secret``, ``refresh_token`` and
    ``access_token``; what it does not give is taken from the ``DROPBOX_`` environment variables.

    A path is a file, a directory ending in ``/`` (of Parquet files), or a directory's files by a glob:
    ``/data/events/*.csv``. With the last two, files in ``name=value`` directories are found too, and each ``name`` is
    a ``VARCHAR`` column. A grant on such a column keeps files it hides from being opened. An xlsx table is one file.

    In place of a path, ``{"path": ..., "sheet": ..., "columns": {"year": "INTEGER"}}``: ``sheet`` is an xlsx file's,
    its first without; ``columns`` serves those named as the SQL type given, and a value that does not fit it fails the
    read. The first row of a CSV file or a sheet names its columns, and the type of each is of the values found.

    The columns are read when a server opens it, and at each ``sync``. The files are found for each read.

    ``block_local_files`` refuses paths on the server's disk, and does not read ``~/.aws``. ``block_networks`` are
    CIDRs not to connect to, checked on each address a host resolves to and on each redirect. ``env`` is read in place
    of the environment for the ``AWS_`` and ``DROPBOX_`` variables."""

    _backend: _FilesBackend

    def __init__(
        self,
        tables: Mapping[str, str | os.PathLike[str] | FileTable],
        *,
        grants: Grants,
        s3: Mapping[str, str] | None = None,
        dropbox: Mapping[str, str] | None = None,
        block_local_files: bool = False,
        block_networks: Sequence[str] = (),
        env: Mapping[str, str] | None = None,
    ) -> None:
        backend = _FilesBackend(grants, s3, dropbox, block_local_files, block_networks, env)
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
