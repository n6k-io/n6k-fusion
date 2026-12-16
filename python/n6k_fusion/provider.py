import logging
import threading
import weakref
from collections.abc import Iterator
from typing import TYPE_CHECKING, NamedTuple

from n6k_fusion import _core

if TYPE_CHECKING:
    from n6k_fusion.server import Server

_log = logging.getLogger(__name__)

Problems = list[tuple[str, str]]


class Change(NamedTuple):
    """What a server is to serve as ``name`` in place of what it does."""

    server: Server
    name: str
    database: _core.Database
    governed: _core.Database
    problems: Problems


def apply(changes: list[Change]) -> None:
    for server, name, database, governed, _ in changes:
        server._core.replace(name, governed)
        server._databases[name].database = database
        server._databases[name].governed = governed


def warn(changes: list[Change], gone: Problems) -> None:
    for change in changes:
        for of, why in {**dict(change.problems), **dict(gone)}.items():
            _log.warning("%s: not serving %s: %s", change.name, of, why)


class Provider:
    """What ``Server.add`` serves: ``Postgres``, ``Files``, ``Functions``, a ``CustomProvider`` of your own, or what
    another server serves (``Server.provider``). One may be added to several servers, or to one under several names."""

    def __init__(self) -> None:
        # Held while what is served of it changes, on any server.
        self._lock = threading.RLock()
        self._serving: list[tuple[weakref.ref[Server], str]] = []
        # Those it was ever added to: a transaction may commit after ``Server.remove``.
        self._servers: list[weakref.ref[Server]] = []

    def _open(self) -> _core.Database:
        raise NotImplementedError

    def _reopen(self, database: _core.Database) -> tuple[_core.Database, Problems]:
        reopened: tuple[_core.Database, Problems] = database.reopened()
        return reopened

    def _served(self) -> list[tuple[Server, str]]:
        return [(server, name) for ref, name in self._serving if (server := ref()) is not None]

    def _current(self) -> _core.Database | None:
        return next((server._databases[name].database for server, name in self._served()), None)

    def _includes(self) -> list[str]:
        """Conditions on a client's context, wherever this is served."""
        return []

    def _add_server(self, server: weakref.ref[Server]) -> None:
        if server not in self._servers:
            self._servers.append(server)

    def _changes(self, database: _core.Database, added: str | None = None) -> Iterator[Change]:
        """What serving ``database`` changes wherever this is served, and wherever that is served again. An error, if a
        grant there does not fit ``added``."""
        for server, name in self._served():
            served = server._databases[name]
            governed, problems = database.governed(served.grants)
            for of, why in problems:
                if of == added:
                    raise ValueError(f"{name}: {of}: {why}")
            yield Change(server, name, database, governed, problems)
            if (again := served.again()) is not None:
                yield from again._changes(governed, added)

    def _replace(self, database: _core.Database, added: str | None = None) -> list[Change]:
        """Serves ``database`` wherever this is served; nowhere, if a grant there does not fit ``added``."""
        changes = list(self._changes(database, added))
        apply(changes)
        return changes

    def _sync(self) -> None:
        with self._lock:
            before = self._current()
            if before is None:
                return
            database, gone = self._reopen(before)
            warn(self._replace(database), gone)
