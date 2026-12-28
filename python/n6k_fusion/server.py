import asyncio
import inspect
import logging
import threading
import weakref
from collections.abc import Iterable, Iterator
from concurrent.futures import Future, wait
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum

from starlette.websockets import WebSocket

from n6k_fusion import _core
from n6k_fusion._backend import Backend, ServingLoop, all_locked, why_of
from n6k_fusion._client import Authenticate, Client
from n6k_fusion._event import OnEvent, event_of
from n6k_fusion._host_sql import HostSession
from n6k_fusion._text import TEXT_CAPABILITIES, Methods, OnSession, OnText
from n6k_fusion.grants import Grants
from n6k_fusion.provider import Provider

_log = logging.getLogger(__name__)
# By ``Server._id``.
_servers: weakref.WeakValueDictionary[int, Server] = weakref.WeakValueDictionary()
# Held while what a name serves is replaced or removed, here and wherever it is served again.
_moving = threading.Lock()


class _Kept(Enum):
    KEPT = "kept"


@dataclass
class _Served:
    provider: Provider
    backend: Backend
    include: list[str]
    entry: _core.Entry
    # Done once it is open, or is not going to be: then it is why.
    opening: Future[str | None] = field(default_factory=Future)
    replacing: threading.Lock = field(default_factory=threading.Lock)
    again: weakref.WeakSet[_ServedBackend] = field(default_factory=weakref.WeakSet)

    def conditions(self) -> list[str]:
        return [*self.backend.context_conditions(), *self.include]


class _ServedBackend(Backend):
    """Of what ``server`` serves as ``name``, under its grants."""

    def __init__(self, server: Server, name: str, served: _Served) -> None:
        super().__init__(None, served.backend.provided.served_from(served.entry))
        self.server = server
        self.name = name
        self.served = served
        served.again.add(self)

    def current_lock(self) -> threading.RLock:
        return self.served.backend.current_lock()

    def wait_until_ready(self) -> None:
        wait([self.served.opening])

    def open(self) -> _core.Provider:
        if (why := self.served.opening.result()) is not None:
            raise ValueError(why)
        if (source := self.provided.source()) is None:
            raise ValueError(f"the server it is of no longer serves {self.name}")
        reads = _core.Served(source)
        # What is served reads the source as that changes.
        if self.provided.provider is None:
            self.provided.reads = reads
        provider: _core.Provider = reads.provider()
        return provider

    def context_conditions(self) -> list[str]:
        return self.served.conditions()

    def add_loop(self, loop: weakref.ref[ServingLoop]) -> None:
        super().add_loop(loop)
        self.served.backend.add_loop(loop)

    def add_opening(self, opening: Future[str | None]) -> None:
        super().add_opening(opening)
        self.served.backend.add_opening(opening)


class Server:
    """Serves databases over the n6k protocol, each under the name a client attaches: ``add`` each, await ``wait_until_open``,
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
        self._id = self._core.id
        _servers[self._id] = self
        weakref.finalize(self, _log.debug, "server %d: collected", self._id).atexit = False
        self._databases: dict[str, _Served] = {}
        # Held while one of them is added or removed, and never for long.
        self._lock = threading.Lock()
        self._on_event = on_event
        self._delivering: asyncio.Task[None] | None = None
        self._serving = ServingLoop()

    def add(self, name: str, provider: Provider, *, include: str | None = None) -> None:
        """``name`` is what a client's ``ATTACH … AS name`` (or its ``catalog`` option) names. Clients it is there for are
        told of it, if any are connected. A client reaches what ``provider`` grants (``Provider.set_grants``): a server
        has no grants of its own. To grant other servers otherwise, give each its own provider.

        ``include`` is a SQL condition on a client's context, such as ``"$sub = 'hr'"``. For a client it does not hold
        for, or whose context lacks a name in it, the database is not there: it is not listed, and cannot be opened.

        This returns at once, and ``provider`` is opened on a thread: it connects, if it has to, and what is granted is
        checked against its tables. A client that attaches meanwhile waits for it. If that fails it is logged,
        ``wait_until_open`` raises, and a client that attaches is told why, until ``remove``. It is not tried again."""
        backend = provider._backend
        own = [] if include is None else [include]
        with self._lock:
            served = _Served(provider, backend, own, self._core.add(name, [*backend.context_conditions(), *own]))
            self._databases[name] = served
        # It cannot be cancelled, by way of ``wait_until_open``.
        served.opening.set_running_or_notify_cancel()
        backend.add_opening(served.opening)
        threading.Thread(target=self._open_and_serve, args=(name, served), daemon=True).start()

    def _open_and_serve(self, name: str, served: _Served) -> None:
        backend = served.backend
        _log.debug("server %d: opening %s, a %s", self._id, name, type(served.provider).__name__)
        try:
            with self._opened(name, backend) as database:
                is_open = backend.provided.serve(self._core, name, served.entry, database, served.include)
        except BaseException as exc:
            why = why_of(exc)
            _log.debug("server %d: %s failed to open: %s", self._id, name, why)
            if self._core.fail_opening(name, served.entry, why):
                _log.error("a database is not served: %s", why, exc_info=exc)
            served.opening.set_result(why)
        else:
            _log.debug("server %d: %s opened, and served: %s", self._id, name, is_open)
            served.opening.set_result(None if is_open else f"{name} was removed before it was open")

    @contextmanager
    def _opened(self, name: str, backend: Backend) -> Iterator[_core.Provider]:
        """With its lock."""
        backend.wait_until_ready()
        with backend.locked(), backend.opened_by_this_thread():
            try:
                database = backend.database() or backend.open()
            except Exception as exc:
                raise ValueError(f"{name}: {why_of(exc)}") from exc
            # Before a client can reach it: what is async asks for a server's loop.
            backend.add_loop(weakref.ref(self._serving))
            yield database

    async def replace(self, name: str, provider: Provider, *, include: str | None | _Kept = _Kept.KEPT) -> None:
        """Serves ``provider`` as ``name`` in place of what it does, once that is open: until then clients go on with what
        there is. Their next statement is on ``provider``, and they are told. A statement that runs finishes on what was
        replaced, and a transaction that has used that may still commit.

        ``include`` stays as it was unless it is given; ``None`` is for every client. The grants are ``provider``'s.

        Wherever ``name`` is served by way of ``Server.provider``, that is replaced too, under the grants and
        ``include`` there.

        ``ValueError`` if ``provider`` cannot be opened, or its grants or those of a server that serves it again do not
        fit it, or ``name`` is removed meanwhile. Then, or if this is cancelled first, nothing has changed. If ``name``
        is still being opened, this waits for that; if it could not be, it is replaced."""
        served = self._entry(name)
        given = include if isinstance(include, _Kept) else [] if include is None else [include]
        if not isinstance(given, _Kept):
            self._core.check_include(name, given)
        done: Future[str | None] = Future()
        provider._backend.add_opening(done)
        threading.Thread(target=self._open_and_replace, args=(name, served, provider, given, done), daemon=True).start()
        if (why := await asyncio.wrap_future(done)) is not None:
            raise ValueError(why)

    def _open_and_replace(
        self, name: str, served: _Served, provider: Provider, include: list[str] | _Kept, done: Future[str | None]
    ) -> None:
        _log.debug("server %d: opening %s, a %s, to replace what it is", self._id, name, type(provider).__name__)
        why = None
        try:
            with served.replacing:
                wait([served.opening])
                self._ensure_not_by_way_of_itself(name, served, provider)
                with self._opened(name, provider._backend) as opened:
                    pass
                with all_locked(served.backend, provider._backend):
                    if not self._replace(name, served, provider, include, opened, done):
                        return
        except BaseException as exc:
            why = why_of(exc)
            _log.debug("server %d: %s is not replaced: %s", self._id, name, why)
        if done.running() or done.set_running_or_notify_cancel():
            done.set_result(why)

    def _ensure_not_by_way_of_itself(self, name: str, served: _Served, provider: Provider) -> None:
        if provider._backend.provided.is_by_way_of(served.entry):
            raise ValueError(f"{name}: it cannot be replaced by itself, by way of Server.provider")

    def _replace(
        self,
        name: str,
        served: _Served,
        provider: Provider,
        include: list[str] | _Kept,
        opened: _core.Provider,
        done: Future[str | None],
    ) -> bool:
        """With the locks of both. ``False``, and nothing is done, if ``done`` has been cancelled."""
        before, backend = served.backend, provider._backend
        if (database := backend.provided.database()) is None:
            database = opened
            backend.provided.govern_all(name, database)
        followers = before.provided.followers(database, served.entry)
        with _moving:
            if self._databases.get(name) is not served:
                raise ValueError(f"{name} was removed before it was replaced")
            self._ensure_not_by_way_of_itself(name, served, provider)
            if backend.provided.again is not None and backend.provided.source() is None:
                raise ValueError(f"{name}: the server it is of no longer serves it")
            if not done.set_running_or_notify_cancel():
                return False
            for again in list(served.again):
                for loop in again.loops:
                    backend.add_loop(loop)
                for opening in again.openings:
                    backend.add_opening(opening)
            own = served.include if isinstance(include, _Kept) else include
            before.provided.move(backend.provided, self._core, name, served.entry, database, own, followers)
            served.provider, served.backend, served.include, served.opening = provider, backend, own, done
        _log.debug("server %d: %s replaced", self._id, name)
        return True

    async def wait_until_open(self) -> None:
        """Waits until every database added is open, and raises ``ValueError`` if any could not be, with the reason for
        each. Await it once all are added, so that a host does not go on without one. Clients may be served meanwhile."""
        while opening := [served.opening for served in self._databases.values() if not served.opening.done()]:
            await asyncio.wait([asyncio.wrap_future(one) for one in opening])
        if failed := [why for served in self._databases.values() if (why := served.opening.result()) is not None]:
            raise ValueError("\n".join(failed))

    def provider(self, name: str, *, grants: Grants | None = None) -> Provider:
        """What this server serves as ``name``, for another server to ``add``. The grants of the provider it serves, and the
        ``include`` here, hold there too: ``grants``, or those set later on the provider returned, can only narrow them.
        Without ``grants`` it passes them through. Each call returns a new provider, with grants of its own. Both read the
        context of the other server's client, and its memory limits, ``idle_timeout`` and ``on_event`` apply, not this
        one's. This server need not serve any client itself.

        What changes here changes there: the provider's ``set_grants``, a ``sync``, a table added, ``replace``.
        ``remove`` removes it there."""
        with self._lock:
            given = Provider(_ServedBackend(self, name, self._entry(name)))
        if grants is not None:
            given.set_grants(grants)
        return given

    def remove(self, name: str) -> None:
        """Stops serving ``name``, and tells the clients it was there for. A statement that runs on it finishes, and a
        transaction that has used it may still commit. The next statement on it is refused. So too wherever it is served
        by way of ``provider``. To serve another in its place, use ``replace``."""
        _log.debug("server %d: removing %s", self._id, name)
        with _moving:
            for server, as_name in self._entry(name).backend.provided.remove(self._core, name):
                if (of := _servers.get(server)) is not None:
                    with of._lock:
                        # Another may have been added under the name since.
                        if not of._core.lists(as_name):
                            of._databases.pop(as_name, None)

    def session(self, context: dict[str, object] | None = None) -> HostSession:
        """SQL from the host, run as a client with ``context`` (as ``handle`` takes it) would run it. See
        ``HostSession``."""
        return HostSession(self, context or {})

    def _serve_here(self) -> None:
        """Serves on the running event loop: what is async asks for it, and ``on_event`` is called on it."""
        loop = self._serving.loop = asyncio.get_running_loop()
        if self._on_event is not None and (
            self._delivering is None or self._delivering.done() or self._delivering.get_loop() is not loop
        ):
            self._delivering = loop.create_task(_deliver_events(self._core, self._on_event))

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
        on_session: OnSession | None = None,
        on_text: OnText | None = None,
        on_method: Methods | None = None,
        capabilities: Iterable[str] | None = None,
    ) -> None:
        """Serves one client, until it leaves. ``context`` is what the host knows of it after its own auth (e.g.
        ``{"sub": ..., "tenant": ...}``): grant filters read it as ``$name``, callbacks as
        ``n6k_fusion.context()``. A grant naming a value the context lacks refuses the attach.
        Values are ``str``, ``int``, ``float``, ``bool`` or ``None``: any other raises ``ValueError``,
        with the socket already accepted.

        ``authenticate(token)`` gives the context instead, from the ``TOKEN`` the client attached with (empty for
        none). It may be async, and take its time. ``PermissionError(reason)`` refuses the client, who is told the
        reason; any other error is logged, and the client told only that there was one.

        Text frames on the same socket (``TextSession``); each callback may be async, and an error in one is logged
        while the client's SQL goes on:

        - ``on_session(session)`` runs once for every client, once it is in, and is cancelled when it leaves.
        - ``on_text(session, frame)`` gets every text frame, in order.
        - ``on_method`` maps a JSON-RPC method to ``fn(session, params)``; each request runs in a task of its own, and
          its return is the result. One that raises ``RpcError`` is answered with it; any other error, ``-32603``. A request for a method it lacks is answered
          ``-32601``, unless there is ``on_text``.

        ``capabilities`` are those of ``mcp`` and ``jsonrpc`` granted to a client that offers them: both if there is a
        callback, none if not."""
        if context is not None and authenticate is not None:
            raise ValueError("handle takes a context or authenticate, not both")
        if capabilities is None:
            given = on_session is not None or on_text is not None or on_method is not None
            capabilities = TEXT_CAPABILITIES if given else ()
        granted = frozenset(capabilities)
        if not granted <= TEXT_CAPABILITIES:
            raise ValueError(f"capabilities are 'mcp', 'jsonrpc' or both, not {sorted(granted)}")
        for name, method in (on_method or {}).items():
            if not isinstance(name, str):
                raise TypeError(f"on_method is named by str, not {type(name).__name__}")
            if not callable(method):
                raise TypeError(f"on_method {name!r} is not callable")
        self._serve_here()
        address = "{}:{}".format(*(websocket.client or ("?", "?")))
        client = Client(
            self._core,
            websocket,
            f"server {self._id}: client {address}",
            context=context or {},
            authenticate=authenticate,
            on_session=on_session,
            on_text=on_text,
            methods=on_method,
            capabilities=granted,
        )
        await client.run()


async def _deliver_events(core: _core.Server, on_event: OnEvent) -> None:
    while True:
        fields = await core.next_event()
        try:
            told = on_event(event_of(fields))
            if inspect.isawaitable(told):
                await told
        except Exception:
            _log.exception("on_event raised")
