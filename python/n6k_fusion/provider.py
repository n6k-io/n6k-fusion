import logging
import threading
import weakref
from collections.abc import Iterator
from typing import TYPE_CHECKING, NamedTuple

from n6k_fusion import _core
from n6k_fusion.grants import Grants, Specs, specs_of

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
    another server serves (``Server.provider``). One may be added to several servers, or to one under several names.

    Its grants (``{"schema.name": {verb: True | False | "filter"}}``) are all that a client reaches: ``select``,
    ``insert``, ``update`` and ``delete`` of a table, and ``call`` of an RPC, which takes no filter. ``"*"`` is for every
    table and RPC that has no entry of its own.

    A filter is a SQL expression over the table's columns. ``select``, ``update`` and ``delete`` reach only the rows it
    keeps; ``insert`` and ``update`` refuse new rows it does not keep. An ``update`` may have one for each,
    ``{"using": "filter", "check": "filter"}``: the rows it reaches, and what they must be afterwards. Without
    ``check``, ``using`` is for both; without ``using``, it reaches every row. An ``insert`` may be
    ``{"check": "filter"}``. ``update`` and ``delete`` need ``select`` granted too, and reach only the rows its filter
    keeps as well. What they name must exist when it is added to a server, and their filters fit it."""

    def __init__(self, grants: Grants | None) -> None:
        # `None` is for one that has none of its own, not for one that grants nothing.
        self._grants: Specs | None = None if grants is None else specs_of(grants)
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

    def _govern(self, database: _core.Database) -> tuple[_core.Database, Problems]:
        """``database`` under the grants of this, whatever servers grant of it."""
        return (database, []) if self._grants is None else database.governed(self._grants)

    def set_grants(self, grants: Grants) -> None:
        """Replaces all the grants of this, those given with a table or an RPC too, from each client's next statement on.
        Attached clients are told. A table that a server's own grants then no longer fit is logged and not served there."""
        specs = specs_of(grants)
        with self._lock:
            before, self._grants = self._grants, specs
            try:
                if (database := self._current()) is None:
                    return
                for of, why in self._govern(database)[1]:
                    raise ValueError(f"{of}: {why}")
                warn(self._replace(database), [])
            except ValueError:
                self._grants = before
                raise

    def _changes(self, database: _core.Database, added: str | None = None) -> Iterator[Change]:
        """What serving ``database`` changes wherever this is served, and wherever that is served again. An error, if a
        grant there does not fit ``added``."""
        own, misfits = self._govern(database)
        for of, why in misfits:
            if of == added:
                raise ValueError(f"{of}: {why}")
        for server, name in self._served():
            served = server._databases[name]
            governed, problems = served.govern(own)
            for of, why in problems:
                if of == added:
                    raise ValueError(f"{name}: {of}: {why}")
            yield Change(server, name, database, governed, [*problems, *misfits])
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
