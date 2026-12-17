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
from n6k_fusion.grants import Grants, Verbs, specs_of, split_name

if TYPE_CHECKING:
    from n6k_fusion.server import Server

_log = logging.getLogger(__name__)

Problems = list[tuple[str, str]]
# What a server does not serve of what it serves as a name, and why.
Unserved = list[tuple[str, Problems]]
ViewFn = Callable[[], str]


class Description(NamedTuple):
    """What a provider has, by ``schema.name``."""

    tables: dict[str, dict[str, str]]
    """The SQL type of each column."""
    views: dict[str, dict[str, str]]
    rpcs: dict[str, list[str]]
    """The names of the parameters."""


def warn(unserved: Unserved, gone: Problems) -> None:
    for name, problems in unserved:
        for of, why in {**dict(problems), **dict(gone)}.items():
            _log.warning("%s: not serving %s: %s", name, of, why)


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

    def __init__(self, grants: Grants | None, provided: _core.Provided | None = None) -> None:
        # Its views and grants, and where it is served. Without grants all it has is granted: those of another server
        # hold already.
        self._provided = provided or _core.Provided(specs_of(grants or {}), grants is None)
        # Held while it is opened or changed, which may call the host's functions.
        self._lock = threading.RLock()
        # Those it was ever added to: a transaction may commit after ``Server.remove``.
        self._servers: list[weakref.ref[Server]] = []
        # Of each server it is being added to (``_Served.opening``).
        self._openings: list[Future[str | None]] = []
        self._opener: int | None = None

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

    def fail(self, exc: BaseException) -> None:
        """Refuses every client's statements on this with what went wrong, wherever it is served."""
        with self._lock:
            self._provided.fail(why_of(exc))

    def raise_if_failed(self) -> None:
        if (failure := self._provided.failure()) is not None:
            raise ValueError(failure)

    def _current(self) -> _core.Database | None:
        """What is served of it; ``None`` while nothing is."""
        self.raise_if_failed()
        return self._provided.database()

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
        self._add_view(name, sql, grants)

    def _add_view(self, name: str, sql: str, verbs: Verbs | None) -> None:
        of = split_name(name)
        added = ".".join(of)
        if unfit := [verb for verb, rows in (verbs or {}).items() if verb != "select" and rows is not False]:
            raise ValueError(f"{added}: a view is read only, and {unfit[0]} cannot be granted")
        own = None if verbs is None else specs_of({added: verbs})
        with self._settled():
            self._provided.add_view((*of, sql), own, self._current())

    def describe(self) -> Description:
        """All it has, whatever its grants; of ``Server.provider``, what that server grants. One not yet served is opened to find out, so ``Postgres`` and ``ConnectN6k``
        connect. That blocks: from async code, use ``asyncio.to_thread``."""
        with self._settled():
            served = self._current()
            database, unfit = self._provided.viewed(served or self._open())
            if unfit and served is None:
                raise ValueError("\n".join(f"{of}: {why}" for of, why in unfit))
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
        with self._settled():
            warn(self._provided.set_grants(specs, self._current()), [])

    def _replace(self, database: _core.Database, gone: Problems) -> None:
        """Serves ``database``, which is without ``gone``, wherever this is served. With the lock."""
        warn(self._provided.replace(database), gone)

    def _sync(self) -> None:
        with self._settled():
            before = self._current()
            if before is None:
                return
            database, gone = self._reopen(before)
            self._replace(database, gone)
