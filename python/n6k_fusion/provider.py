import logging
import threading
import weakref
from typing import TYPE_CHECKING

from n6k_fusion import _core

if TYPE_CHECKING:
    from n6k_fusion.server import Server

_log = logging.getLogger(__name__)

Problems = list[tuple[str, str]]


class Provider:
    """What ``Server.add`` serves: ``Postgres``, ``Files``, ``Functions``, or a ``CustomProvider`` of your own. One may be
    added to several servers, or to one under several names."""

    def __init__(self) -> None:
        # Held while what is served of it changes, on any server.
        self._lock = threading.RLock()
        self._serving: list[tuple[weakref.ref[Server], str]] = []
        # Those it was ever added to: a transaction may commit after ``Server.remove``.
        self._servers: list[weakref.ref[Server]] = []

    def _open(self) -> _core.Database:
        raise NotImplementedError

    def _reopen(self, database: _core.Database) -> tuple[_core.Database, Problems]:
        return database.reopened()

    def _served(self) -> list[tuple[Server, str]]:
        return [(server, name) for ref, name in self._serving if (server := ref()) is not None]

    def _current(self) -> _core.Database | None:
        return next((server._databases[name].database for server, name in self._served()), None)

    def _replace(self, database: _core.Database, added: str | None = None) -> list[tuple[str, Problems]]:
        """Serves ``database`` wherever this is served; nowhere, if a grant there does not fit ``added``. Gives what
        does not fit, by the name it is served as."""
        ready = []
        for server, name in self._served():
            governed, problems = database.governed(server._databases[name].grants)
            for of, why in problems:
                if of == added:
                    raise ValueError(f"{name}: {of}: {why}")
            ready.append((server, name, governed, problems))
        for server, name, governed, _ in ready:
            server._core.replace(name, governed)
            server._databases[name].database = database
        return [(name, problems) for _, name, _, problems in ready]

    def _sync(self) -> None:
        with self._lock:
            before = self._current()
            if before is None:
                return
            database, gone = self._reopen(before)
            for name, misfits in self._replace(database):
                for of, why in {**dict(misfits), **dict(gone)}.items():
                    _log.warning("%s: not serving %s: %s", name, of, why)
