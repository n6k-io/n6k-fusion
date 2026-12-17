import asyncio
import logging
import threading
import weakref
from collections.abc import Callable, Iterator
from concurrent.futures import Future, wait
from contextlib import contextmanager
from typing import TYPE_CHECKING, NamedTuple

from n6k_fusion import _core
from n6k_fusion._members import View
from n6k_fusion.grants import Grants, Specs, Verbs, specs_of, split_name

if TYPE_CHECKING:
    from n6k_fusion.server import Server

_log = logging.getLogger(__name__)

Problems = list[tuple[str, str]]
ViewFn = Callable[[], str]

_ALL: Specs = [(None, [(verb, None, None) for verb in ("select", "insert", "update", "delete", "call")])]


class Description(NamedTuple):
    """What a provider has, by ``schema.name``."""

    tables: dict[str, dict[str, str]]
    """The SQL type of each column."""
    views: dict[str, dict[str, str]]
    rpcs: dict[str, list[str]]
    """The names of the parameters."""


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


def why_of(exc: BaseException) -> str:
    return str(exc) if isinstance(exc, ValueError) else f"{type(exc).__name__}: {exc}"


class Provider:
    """What ``Server.add`` serves: ``Postgres``, ``Files``, ``PythonDatabase``, a ``CustomProvider`` of your own, or what
    another server serves (``Server.provider``). One may be added to several servers, or to one under several names.

    Its grants (``{"schema.name": {verb: True | False | "filter"}}``) are all that a client reaches: ``select``,
    ``insert``, ``update`` and ``delete`` of a table, and ``call`` of an RPC, which takes no filter. ``"*"`` is for every
    table and RPC that has no entry of its own.

    A filter is a SQL expression over the table's columns. ``select``, ``update`` and ``delete`` reach only the rows it
    keeps; ``insert`` and ``update`` refuse new rows it does not keep. An ``update`` may have one for each,
    ``{"using": "filter", "check": "filter"}``: the rows it reaches, and what they must be afterwards. Without
    ``check``, ``using`` is for both; without ``using``, it reaches every row. An ``insert`` may be
    ``{"check": "filter"}``. ``update`` and ``delete`` need ``select`` granted too, and reach only the rows its filter
    keeps as well. What they name must exist when a server opens it, and their filters fit it."""

    def __init__(self, grants: Grants | None) -> None:
        self._grants: Specs = specs_of(grants or {})
        # All it has is granted, but for what `_grants` names: those of another server hold already.
        self._passes = grants is None
        self._views: list[tuple[str, str, str]] = []
        # Held while what is served of it changes, on any server.
        self._lock = threading.RLock()
        self._serving: list[tuple[weakref.ref[Server], str]] = []
        # Those it was ever added to: a transaction may commit after ``Server.remove``.
        self._servers: list[weakref.ref[Server]] = []
        # Of each server it is being added to (``_Served.opening``).
        self._openings: list[Future[str | None]] = []
        self._opener: int | None = None
        self._failure: str | None = None

    def _open(self) -> _core.Database:
        raise NotImplementedError

    def _ready(self) -> None:
        """Waits for what ``_open`` needs, without the lock."""

    def _add_opening(self, opening: Future[str | None]) -> None:
        self._openings = [*(one for one in self._openings if not one.done()), opening]

    @contextmanager
    def _opened_here(self) -> Iterator[None]:
        """With the lock."""
        self._opener = threading.get_ident()
        try:
            yield
        finally:
            self._opener = None

    @contextmanager
    def _settled(self) -> Iterator[None]:
        """Holds the lock, once each server this was added to has opened it or failed to. But a host's function that is
        called to open it may change it."""
        if self._opener != threading.get_ident():
            wait(self._openings)
            self._ready()
        with self._lock:
            yield

    def _reopen(self, database: _core.Database) -> tuple[_core.Database, Problems]:
        reopened: tuple[_core.Database, Problems] = database.reopened()
        return reopened

    def _served(self) -> list[tuple[Server, str]]:
        return [(server, name) for ref, name in self._serving if (server := ref()) is not None]

    def start_serving(self, server: Server, name: str) -> None:
        """With the lock."""
        self._serving.append((weakref.ref(server), name))

    def stop_serving(self, server: Server, name: str) -> None:
        """With the lock."""
        self._serving = [(ref, n) for ref, n in self._serving if (ref(), n) != (server, name)]

    def fail(self, exc: BaseException) -> None:
        """Refuses every client's statements on this with what went wrong, wherever it is served."""
        with self._lock:
            self._failure = why_of(exc)
            for server, name in self._served():
                server.fail(name, self._failure)

    def raise_if_failed(self) -> None:
        if self._failure is not None:
            raise ValueError(self._failure)

    def _current(self) -> _core.Database | None:
        self.raise_if_failed()
        return self._last()

    def _last(self) -> _core.Database | None:
        return next((server._databases[name].database for server, name in self._served()), None)

    def _includes(self) -> list[str]:
        """Conditions on a client's context, wherever this is served."""
        return []

    def _add_server(self, server: weakref.ref[Server]) -> None:
        if server not in self._servers:
            self._servers.append(server)

    def _loop(self) -> asyncio.AbstractEventLoop:
        """That of a server that serves this: what is async runs there."""
        loops = [server._loop for ref in self._servers if (server := ref()) is not None]
        loop = next((loop for loop in loops if loop is not None and loop.is_running()), None)
        if loop is None:
            raise RuntimeError("what is async ran before its server served")
        return loop

    def _govern(self, database: _core.Database) -> tuple[_core.Database, Problems]:
        """``database`` with the views of this, under its grants, whatever servers grant of it."""
        unfit: Problems = []
        if self._views:
            database, unfit = database.viewed(self._views)
        if self._passes and not self._grants:
            return database, unfit
        governed, problems = database.governed([*(_ALL if self._passes else []), *self._grants])
        # That there is no such table to grant says less than why the view is not there.
        return governed, list({**dict(problems), **dict(unfit)}.items())

    def view(self, name: str, *, grants: Verbs | None = None) -> Callable[[ViewFn], View]:
        """A decorator of a function that gives the SQL of a view: one ``SELECT``, as DataFusion reads it, over the tables
        of this and the views before it, as ``schema.name`` or, in ``main``, ``name``. It is called once, here. A view is
        read only, and its columns are those of its ``SELECT``.

        ``grants`` is ``{"select": True | "filter"}``, over the view's columns. Without, every client reads all of it.

        A view reads its tables as the owner: what they are granted is not asked, and **their filters do not apply**. One
        over a table that each client sees its own rows of shows all of them, unless it has a filter too. But what
        another server serves (``Server.provider``) shows here only what that server grants.

        Where it is served already, attached clients are told. SQL or a grant that does not fit fails here; where it is
        not yet served, when a server opens it (``Server.finalize``). Of a ``PythonDatabase`` here too, unless a table's
        columns are not known yet."""

        def add(fn: ViewFn) -> View:
            self._add_view(name, fn(), {"select": True} if grants is None else grants)
            return View(self, *split_name(name))

        return add

    def add_view(self, name: str, sql: str, *, grants: Verbs | None = None) -> None:
        """As ``view``, but without ``grants`` a grant of ``"*"`` is for it, or it is not served until ``set_grants`` names
        it."""
        self._add_view(name, sql, {} if grants is None and self._passes else grants)

    def _add_view(self, name: str, sql: str, verbs: Verbs | None) -> None:
        of = split_name(name)
        added = ".".join(of)
        if unfit := [verb for verb, rows in (verbs or {}).items() if verb != "select" and rows is not False]:
            raise ValueError(f"{added}: a view is read only, and {unfit[0]} cannot be granted")
        own = [] if verbs is None else specs_of({added: verbs})
        with self._settled():
            before = self._views, self._grants
            self._views = [*self._views, (*of, sql)]
            self._grants = [*self._grants, *own]
            try:
                if any(view[:2] == of for view in before[0]):
                    raise ValueError(f"{added} is already a view")
                if (database := self._current()) is not None:
                    self._replace(database, added=added)
            except ValueError:
                self._views, self._grants = before
                raise

    def describe(self) -> Description:
        """All it has, whatever its grants; of ``Server.provider``, what that server grants. One not yet served is opened to find out, so ``Postgres`` and ``ConnectN6k``
        connect. That blocks: from async code, use ``asyncio.to_thread``."""
        with self._settled():
            database, _ = (self._current() or self._open()).viewed(self._views)
        listed, rpcs = database.described()
        tables: dict[str, dict[str, str]] = {}
        views: dict[str, dict[str, str]] = {}
        for schema, name, is_view, columns in listed:
            (views if is_view else tables)[f"{schema}.{name}"] = dict(columns)
        return Description(tables, views, {f"{schema}.{name}": names for schema, name, names in rpcs})

    def set_grants(self, grants: Grants) -> None:
        """Replaces all the grants of this, those given with a table or an RPC too, from each client's next statement on.
        Attached clients are told. A table that a server's own grants then no longer fit is logged and not served there."""
        specs = specs_of(grants)
        # What fits no longer for another reason must not keep the owner from taking a grant back.
        named = {"*" if on is None else ".".join(on) for on, _ in specs}
        with self._settled():
            before = self._grants, self._passes
            self._grants, self._passes = specs, False
            try:
                if (database := self._current()) is None:
                    return
                for of, why in self._govern(database)[1]:
                    if of in named:
                        raise ValueError(f"{of}: {why}")
                warn(self._replace(database), [])
            except ValueError:
                self._grants, self._passes = before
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
        with self._settled():
            before = self._current()
            if before is None:
                return
            database, gone = self._reopen(before)
            warn(self._replace(database), gone)
