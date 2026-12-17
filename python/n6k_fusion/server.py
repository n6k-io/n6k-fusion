import asyncio
import inspect
import itertools
import logging
import threading
import weakref
from collections.abc import Callable, Mapping
from concurrent.futures import Future, wait
from dataclasses import dataclass, field

from starlette.websockets import WebSocket

from n6k_fusion import _core
from n6k_fusion._event import OnEvent, event_of
from n6k_fusion._text import TextHandler
from n6k_fusion.client import Authenticate, Client
from n6k_fusion.grants import Grants, Specs, specs_of
from n6k_fusion.provider import Problems, Provider, apply, warn, why_of

_log = logging.getLogger(__name__)
_ids = itertools.count(1)


@dataclass
class _Served:
    provider: Provider
    # The server's own, over the provider's.
    grants: Specs | None
    includes: list[str]
    # These two once it is open.
    database: _core.Database = None
    governed: _core.Database = None
    is_open: bool = False
    # Done once it is open, or is not going to be: then it is why.
    opening: Future[str | None] = field(default_factory=Future)
    # A weak reference, or nothing: what serves it again holds this server.
    again: Callable[[], _Again | None] = lambda: None

    def govern(self, database: _core.Database) -> tuple[_core.Database, Problems]:
        return (database, []) if self.grants is None else database.governed(self.grants)


class _Again(Provider):
    """What ``server`` serves as ``name``, under its grants."""

    def __init__(self, server: Server, name: str, served: _Served) -> None:
        super().__init__(None)
        self._lock = served.provider._lock
        self._server = server
        self._name = name
        self._of = served

    def _ready(self) -> None:
        wait([self._of.opening])

    def _open(self) -> _core.Database:
        if (why := self._of.opening.result()) is not None:
            raise ValueError(why)
        if self._server._databases.get(self._name) is not self._of:
            raise ValueError(f"the server it is of no longer serves {self._name}")
        return self._of.governed

    def raise_if_failed(self) -> None:
        self._of.provider.raise_if_failed()

    def _includes(self) -> list[str]:
        return self._of.includes

    def _add_server(self, server: weakref.ref[Server]) -> None:
        super()._add_server(server)
        self._of.provider._add_server(server)

    def _add_opening(self, opening: Future[str | None]) -> None:
        super()._add_opening(opening)
        self._of.provider._add_opening(opening)


def _governed(name: str, provider: Provider, database: _core.Database, grants: Specs | None) -> _core.Database:
    governed, problems = provider._govern(database)
    if not problems and grants is not None:
        governed, problems = governed.governed(grants)
    for of, why in problems:
        raise ValueError(f"{name}: {of}: {why}")
    return governed


class Server:
    """Serves databases over the n6k protocol, each under the name a client attaches: ``add`` each, await ``finalize``,
    and ``handle`` each client.

    ``memory_limit`` is what the server may hold for all its clients, in bytes, and ``client_memory_limit`` for each
    connection: a statement that needs more fails, and its transaction rolls back. An INSERT into Postgres holds its
    rows about three times over while it is sent. The host limits how many connections a client opens.

    ``idle_timeout`` is how many seconds a transaction may wait for its client: for the next statement, for rows, or
    for it to take those it is sent. Then it is rolled back, and the client told; its connection goes on. Without one,
    an idle client keeps what it holds: memory, and in Postgres a connection and its locks.

    ``on_event`` is called with an ``Event`` as each connection, transaction, statement and request ends. It may be
    async. It runs on the event loop that serves, one event at a time, so one that blocks holds up every client; one
    that raises is logged."""

    def __init__(
        self,
        *,
        memory_limit: int = 1 << 30,
        client_memory_limit: int = 256 << 20,
        idle_timeout: float | None = None,
        on_event: OnEvent | None = None,
    ) -> None:
        if memory_limit <= 0 or client_memory_limit <= 0:
            raise ValueError("a memory limit is a positive number of bytes")
        if idle_timeout is not None and not 0 < idle_timeout < float("inf"):
            raise ValueError("idle_timeout is a positive number of seconds, or None")
        self._core = _core.Server(memory_limit, client_memory_limit, idle_timeout, on_event is not None)
        self._id = next(_ids)
        weakref.finalize(self, _log.debug, "server %d: collected", self._id).atexit = False
        self._databases: dict[str, _Served] = {}
        # Held while one of them is added, removed or found to be open, and never for long.
        self._lock = threading.Lock()
        self._on_event = on_event
        self._telling: asyncio.Task[None] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    def add(self, name: str, provider: Provider, *, grants: Grants | None = None, include: str | None = None) -> None:
        """``name`` is what a client's ``ATTACH … AS name`` (or its ``catalog`` option) names. Clients it is there for are
        told of it, if any are connected.

        ``grants`` are as a ``Provider``'s, and narrow those it has: a client reaches what both allow. Without, it reaches
        what the provider grants.

        ``include`` is a SQL condition on a client's context, such as ``"$sub = 'hr'"``. For a client it does not hold
        for, or whose context lacks a name in it, the database is not there: it is not listed, and cannot be opened.

        This returns at once, and ``provider`` is opened on a thread: it connects, if it has to, and what is granted is
        checked against its tables. A client that attaches meanwhile waits for it. If that fails it is logged,
        ``finalize`` raises, and a client that attaches is told why, until ``remove``. It is not tried again."""
        specs = None if grants is None else specs_of(grants)
        includes = [*provider._includes(), *([] if include is None else [include])]
        served = _Served(provider, specs, includes)
        with self._lock:
            entry = self._core.add(name, includes)
            self._databases[name] = served
        # It cannot be cancelled, by way of ``finalize``.
        served.opening.set_running_or_notify_cancel()
        provider._add_opening(served.opening)
        threading.Thread(target=self._open, args=(name, served, entry), daemon=True).start()

    def _open(self, name: str, served: _Served, entry: _core.Entry) -> None:
        provider = served.provider
        _log.debug("server %d: opening %s, a %s", self._id, name, type(provider).__name__)
        try:
            provider._ready()
            with provider._lock, provider._opened_here():
                try:
                    database = provider._current() or provider._open()
                except Exception as exc:
                    raise ValueError(f"{name}: {why_of(exc)}") from exc
                governed = _governed(name, provider, database, served.grants)
                # Before a client can reach it: what is async asks for a server's loop.
                provider._add_server(weakref.ref(self))
                with self._lock:
                    if self._core.opened(name, entry, governed):
                        served.database, served.governed, served.is_open = database, governed, True
                        provider.start_serving(self, name)
        except BaseException as exc:
            why = why_of(exc)
            _log.debug("server %d: %s failed to open: %s", self._id, name, why)
            if self._core.failed(name, entry, why):
                _log.error("a database is not served: %s", why, exc_info=exc)
            served.opening.set_result(why)
        else:
            _log.debug("server %d: %s opened, and served: %s", self._id, name, served.is_open)
            served.opening.set_result(None if served.is_open else f"{name} was removed before it was open")

    async def finalize(self) -> None:
        """Waits until every database added is open, and raises ``ValueError`` if any could not be, with the reason for
        each. Await it once all are added, so that a host does not go on without one. Clients may be served meanwhile."""
        while opening := [served.opening for served in self._databases.values() if not served.opening.done()]:
            await asyncio.wait([asyncio.wrap_future(one) for one in opening])
        if failed := [why for served in self._databases.values() if (why := served.opening.result()) is not None]:
            raise ValueError("\n".join(failed))

    def provider(self, name: str) -> Provider:
        """What this server serves as ``name``, for another server to ``add``. The grants and ``include`` here hold there
        too: those given there can only narrow them. Both read the context of the other server's client, and its memory
        limits, ``idle_timeout`` and ``on_event`` apply, not this one's. This server need not serve any client itself.

        What changes here changes there: ``set_grants``, a ``sync``, a table added. ``remove`` removes it there."""
        with self._lock:
            served = self._entry(name)
            if (again := served.again()) is None:
                again = _Again(self, name, served)
                served.again = weakref.ref(again)
            return again

    def set_grants(self, name: str, grants: Grants) -> None:
        """Replaces all the grants this server has of its own for the database served as ``name``, from each client's next
        statement on. Those of its provider still hold (``Provider.set_grants``). Attached clients are told. Where another server serves it too, a table its grants there no longer fit is logged and not
        served."""
        specs = specs_of(grants)
        with self._entry(name).provider._settled():
            served = self._entry(name)
            if (why := served.opening.result()) is not None:
                raise ValueError(why)
            served.provider.raise_if_failed()
            governed, problems = served.provider._govern(served.database)[0].governed(specs)
            for of, why in problems:
                raise ValueError(f"{name}: {of}: {why}")
            again = served.again()
            changes = [] if again is None else list(again._changes(governed))
            self._core.replace(name, governed)
            served.grants, served.governed = specs, governed
            apply(changes)
            warn(changes, [])

    def remove(self, name: str) -> None:
        """Stops serving ``name``, and tells the clients it was there for. A statement that runs on it finishes, and a
        transaction that has used it may still commit. The next statement on it is refused. So too wherever it is served
        by way of ``provider``."""
        _log.debug("server %d: removing %s", self._id, name)
        with self._lock:
            served = self._entry(name)
            if not served.is_open:
                self._core.remove(name)
                del self._databases[name]
                return
        provider = served.provider
        with provider._lock:
            again = self._entry(name).again()
            for server, as_name in [] if again is None else again._served():
                server.remove(as_name)
            with self._lock:
                self._core.remove(name)
                del self._databases[name]
            provider.stop_serving(self, name)

    def fail(self, name: str, why: str) -> None:
        """Refuses statements on ``name``, and on what serves it again, with ``why``. With its provider's lock."""
        self._core.fail(name, f"{name}: {why}")
        if (again := self._entry(name).again()) is not None:
            for server, as_name in again._served():
                server.fail(as_name, why)

    def _entry(self, name: str) -> _Served:
        if name not in self._databases:
            raise ValueError(f"no database named {name} is served")
        return self._databases[name]

    async def handle(
        self,
        websocket: WebSocket,
        context: dict[str, object] | None = None,
        *,
        authenticate: Authenticate | None = None,
        text: Mapping[str, TextHandler] | None = None,
    ) -> None:
        """Serves one client, until it leaves. ``context`` is what the host knows of it after its own auth (e.g.
        ``{"sub": ..., "tenant": ...}``): grant filters read it as ``$name``, callbacks as
        ``n6k_fusion.context()``. A grant naming a value the context lacks refuses the attach.
        Values are ``str``, ``int``, ``float``, ``bool`` or ``None``: any other raises ``ValueError``,
        with the socket already accepted.

        ``authenticate(token)`` gives the context instead, from the ``TOKEN`` the client attached with (empty for
        none). It may be async, and take its time. ``PermissionError(reason)`` refuses the client, who is told the
        reason; any other error is logged, and the client told only that there was one.

        ``text`` is ``{"mcp": handler}``, ``{"jsonrpc": handler}`` or both, for the text frames the client sends on the
        same socket. ``await handler(session)`` runs once for a client that offers either, and is cancelled when the
        client leaves (``TextSession``). Both must be the same handler, which tells their messages apart by method: both
        are JSON-RPC, and a frame does not say which it is. An error in it is logged, and the client's SQL goes on."""
        if context is not None and authenticate is not None:
            raise ValueError("handle takes a context or authenticate, not both")
        if text is not None and not (text and text.keys() <= {"mcp", "jsonrpc"}):
            raise ValueError(f"text has a handler for 'mcp', 'jsonrpc' or both, not {sorted(text)}")
        handlers = list((text or {}).values())
        if any(handler != handlers[0] for handler in handlers):
            raise ValueError("text has one handler: a frame does not say whether it is for 'mcp' or 'jsonrpc'")
        self._loop = asyncio.get_running_loop()
        if self._on_event is not None and (self._telling is None or self._telling.get_loop() is not self._loop):
            self._telling = self._loop.create_task(_tell(self._core, self._on_event))
        address = "{}:{}".format(*(websocket.client or ("?", "?")))
        client = Client(
            self._core,
            websocket,
            f"server {self._id}: client {address}",
            context=context or {},
            authenticate=authenticate,
            text=text or {},
        )
        await client.run()


async def _tell(core: _core.Server, on_event: OnEvent) -> None:
    while True:
        event = event_of(await core.next_event())
        try:
            told = on_event(event)
            if inspect.isawaitable(told):
                await told
        except Exception:
            _log.exception("on_event raised")
