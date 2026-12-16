import os
from collections.abc import Mapping

from n6k_fusion.database import Database, Grants


class Files(Database):
    """Tables that are Parquet files on the server's disk: ``{"schema.table": path}``. Clients only read them.
    ``grants`` and ``include`` are as for ``Database``.

    A path is a file, a directory ending in ``/``, or a directory's files by a glob: ``/data/events/*.parquet``. With
    the last two, files in ``name=value`` directories are found too, and each ``name`` is a ``VARCHAR`` column. A
    grant on such a column keeps files it hides from being opened.

    The columns are read once, when added to a server. A file added later is in the next read; a new column needs the
    database removed and added again."""

    def __init__(
        self,
        tables: Mapping[str, str | os.PathLike[str]],
        grants: Grants | None = None,
        include: str | None = None,
    ) -> None:
        super().__init__(grants=grants, include=include)
        self._paths = {name: os.fspath(path) for name, path in tables.items()}
