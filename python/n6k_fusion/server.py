import asyncio
import contextlib
import inspect
import logging
import threading
import time
import weakref
from collections.abc import Iterable, Iterator
from concurrent.futures import Future, wait
from dataclasses import dataclass, field
from enum import Enum
from types import TracebackType
from typing import Self

from starlette.websockets import WebSocket

from n6k_fusion import _core
from n6k_fusion._backend import Backend, ServingLoop, all_locked, why_of
from n6k_fusion._change import Change, ChangeKind, Changes, OnChange
from n6k_fusion._client import Authenticate, Client
from n6k_fusion._event import OnEvent, event_of
from n6k_fusion._host_sql import HostSession
from n6k_fusion._text import TEXT_CAPABILITIES, Methods, OnSession, OnText
from n6k_fusion.grants import Grants
from n6k_fusion.limiter import Limiter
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
    # Held while it is opened, failed or replaced: after the locks of backends, before ``_moving``.
    settling: threading.Lock = field(default_factory=threading.Lock)
    # Open, failed or replaced.
    is_settled: bool = False
    # ``replace`` calls are numbered from 1, and ``live`` is of the one served: 0 is what was added.
    replaces: int = 0
    live: int = 0
    again: weakref.WeakSet[_ServedBackend] = field(default_factory=weakref.WeakSet)

    def conditions(self) -> list[str]:
        return [*self.backend.context_conditions(), *self.include]


def _superseded(name: str) -> str:
    return f"{name}: superseded by a later replace"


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

    def counts_queries(self) -> bool:
        return self.served.backend.counts_queries()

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
    rows about three times over while it is sent. The host limits how many connections a client opens. They are 1 GB and
    256 MB if not given, or with a ``limiter``, only its own: servers given the same one share its limits.

    ``idle_timeout`` is how many seconds a transaction may wait for its client: for the next statement, for rows, or
    for it to take those it is sent. Then it is rolled back, and the client told; its connection goes on. So too a
    statement the client sends as SQL, or a function it calls, whose rows it does not take. Without one,
    an idle client keeps what it holds: memory, and in Postgres a connection and its locks.

    ``on_event`` is called with an ``Event`` as each connection, transaction, statement and request ends. It may be
    async. It runs on the event loop that serves, one event at a time, so one that blocks holds up every client; one
    that raises is logged.

    ``on_change`` is called with a ``Change`` as each database is open, replaced or removed, or fails to be. It may be
    async. It runs on the host's event loop, one change at a time and in order, and one that raises is logged. That is the
    loop that ``Server``, or ``add``, ``replace``, ``wait_until_open`` or ``handle``, is first called on; until then
    changes wait. There is none for what a later ``replace`` superseded, a ``replace`` that was cancelled, or anything
    that ends after ``remove``.

    ``async with`` it, or await ``close``, to let go of what it holds: its clients, and the connections of what it
    serves. Otherwise that is once it is collected."""

    def __init__(
        self,
        *,
        memory_limit: int | None = None,
        client_memory_limit: int | None = None,
        idle_timeout: float | None = None,
        limiter: Limiter | None = None,
        on_event: OnEvent | None = None,
        on_change: OnChange | None = None,
    ) -> None:
        if any(limit is not None and limit <= 0 for limit in (memory_limit, client_memory_limit)):
            raise ValueError("a memory limit is a positive number of bytes")
        if limiter is None:
            memory_limit = 1 << 30 if memory_limit is None else memory_limit
            client_memory_limit = 256 << 20 if client_memory_limit is None else client_memory_limit
        if idle_timeout is not None and not 0 < idle_timeout < float("inf"):
            raise ValueError("idle_timeout is a positive number of seconds, or None")
        self._can_be_idle = idle_timeout is None
        self._ensure_none_keeps_its_place(limiter is not None and limiter._counts_queries)
        shared = None if limiter is None else limiter._core
        self._core = _core.Server(memory_limit, client_memory_limit, idle_timeout, on_event is not None, shared)
        self._id = self._core.id
        _servers[self._id] = self
        weakref.finalize(self, _log.debug, "server %d: collected", self._id).atexit = False
        self._databases: dict[str, _Served] = {}
        self._clients: set[Client] = set()
        self._sessions: weakref.WeakSet[HostSession] = weakref.WeakSet()
        self._is_closed = False
        # Held while one of them is added or removed, and never for long.
        self._lock = threading.Lock()
        self._on_event = on_event
        self._delivering: asyncio.Task[None] | None = None
        self._serving = ServingLoop()
        self._changes = None if on_change is None else Changes(on_change)
        self._offer_running_loop()

    def _ensure_none_keeps_its_place(self, counts_queries: bool) -> None:
        if counts_queries and self._can_be_idle:
            raise ValueError("parallel_queries needs an idle_timeout: an idle transaction would keep its place")

    def add(self, name: str, provider: Provider, *, include: str | None = None) -> None:
        """``name`` is what a client's ``ATTACH … AS name`` (or its ``catalog`` option) names. Clients it is there for are
        told of it, if any are connected. A client reaches what ``provider`` grants (``Provider.set_grants``): a server
        has no grants of its own. To grant other servers otherwise, give each its own provider.

        ``include`` is a SQL condition on a client's context, such as ``"$sub = 'hr'"``. For a client it does not hold
        for, or whose context lacks a name in it, the database is not there: it is not listed, and cannot be opened.

        This returns at once, and ``provider`` is opened on a thread: it connects, if it has to, and what is granted is
        checked against its tables. A client that attaches meanwhile waits for it. If that fails it is logged,
        ``wait_until_open`` raises, and a client that attaches is told why, until ``replace`` or ``remove``. It is not tried again."""
        began = time.monotonic()
        self._offer_running_loop()
        backend = provider._backend
        self._ensure_none_keeps_its_place(backend.counts_queries())
        own = [] if include is None else [include]
        with self._lock:
            self._ensure_open()
            served = _Served(provider, backend, own, self._core.add(name, [*backend.context_conditions(), *own]))
            self._databases[name] = served
        # It cannot be cancelled, by way of ``wait_until_open``.
        opening = served.opening
        opening.set_running_or_notify_cancel()
        backend.add_opening(opening)
        threading.Thread(target=self._open_and_serve, args=(name, served, backend, opening, began), daemon=True).start()

    def _open_and_serve(
        self, name: str, served: _Served, backend: Backend, opening: Future[str | None], began: float
    ) -> None:
        provider = served.provider
        _log.debug("server %d: opening %s, a %s", self._id, name, type(provider).__name__)
        try:
            with self._opened(name, backend) as database, served.settling:
                if served.is_settled:
                    return
                is_open = backend.provided.serve(self._core, name, served.entry, database, served.include)
                if is_open:
                    served.is_settled = True
                    self._tell("opened", name, served, provider, None, began)
        except BaseException as exc:
            why = why_of(exc)
            _log.debug("server %d: %s failed to open: %s", self._id, name, why)
            with served.settling:
                if served.is_settled:
                    return
                served.is_settled = True
                if self._core.fail_opening(name, served.entry, why):
                    _log.error("a database is not served: %s", why, exc_info=exc)
                    self._tell("open_failed", name, served, provider, why, began)
            opening.set_result(why)
        else:
            _log.debug("server %d: %s opened, and served: %s", self._id, name, is_open)
            opening.set_result(None if is_open else f"{name} was removed before it was open")

    def _tell(
        self, kind: ChangeKind, name: str, served: _Served, provider: Provider, error: str | None, began: float
    ) -> None:
        if self._changes is None:
            return
        with self._lock:
            if self._databases.get(name) is served:
                self._changes.tell(Change(kind, name, provider, error, time.monotonic() - began))

    @contextlib.contextmanager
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
        fit it, or ``name`` is removed meanwhile. Then, or if this is cancelled first, nothing has changed.

        This waits for nothing else that is being opened as ``name``, by ``add`` or an earlier ``replace``. Once
        ``provider`` is open those are superseded: they are not served, and that ``replace`` raises ``ValueError``. If it
        cannot be opened they go on."""
        began = time.monotonic()
        self._ensure_open()
        self._ensure_none_keeps_its_place(provider._backend.counts_queries())
        self._offer_running_loop()
        served = self._entry(name)
        given = include if isinstance(include, _Kept) else [] if include is None else [include]
        if not isinstance(given, _Kept):
            self._core.check_include(name, given)
        with self._lock:
            served.replaces += 1
            number = served.replaces
        done: Future[str | None] = Future()
        provider._backend.add_opening(done)
        args = (name, served, number, provider, given, done, began)
        threading.Thread(target=self._open_and_replace, args=args, daemon=True).start()
        if (why := await asyncio.wrap_future(done)) is not None:
            raise ValueError(why)

    def _open_and_replace(
        self,
        name: str,
        served: _Served,
        number: int,
        provider: Provider,
        include: list[str] | _Kept,
        done: Future[str | None],
        began: float,
    ) -> None:
        _log.debug("server %d: opening %s, a %s, to replace what it is", self._id, name, type(provider).__name__)
        why = None
        try:
            self._ensure_not_by_way_of_itself(name, served, provider)
            with self._opened(name, provider._backend) as opened:
                pass
            if not self._replace_once_free(name, served, number, provider, include, opened, done, began):
                return
        except BaseException as exc:
            why = why_of(exc)
            _log.debug("server %d: %s is not replaced: %s", self._id, name, why)
            if not (done.running() or done.set_running_or_notify_cancel()):
                return
            with served.settling:
                if served.live > number:
                    why = _superseded(name)
                else:
                    self._tell("replace_failed", name, served, provider, why, began)
        done.set_result(why)

    def _replace_once_free(
        self,
        name: str,
        served: _Served,
        number: int,
        provider: Provider,
        include: list[str] | _Kept,
        opened: _core.Provider,
        done: Future[str | None],
        began: float,
    ) -> bool:
        """``False``, and nothing is done, if ``done`` has been cancelled."""
        while True:
            before, is_settled = served.backend, served.is_settled
            # The thread that opens ``before`` has its lock until it has.
            locked = [before, provider._backend] if is_settled else [provider._backend]
            with all_locked(*locked), served.settling:
                if served.backend is not before or served.is_settled is not is_settled:
                    continue
                if served.live > number:
                    raise ValueError(_superseded(name))
                return self._replace(name, served, number, provider, include, opened, done, began)

    def _ensure_not_by_way_of_itself(self, name: str, served: _Served, provider: Provider) -> None:
        if provider._backend.provided.is_by_way_of(served.entry):
            raise ValueError(f"{name}: it cannot be replaced by itself, by way of Server.provider")

    def _replace(
        self,
        name: str,
        served: _Served,
        number: int,
        provider: Provider,
        include: list[str] | _Kept,
        opened: _core.Provider,
        done: Future[str | None],
        began: float,
    ) -> bool:
        """With the locks. ``False``, and nothing is done, if ``done`` has been cancelled."""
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
            superseded = None if served.is_settled else served.opening
            served.provider, served.backend, served.include, served.opening = provider, backend, own, done
            served.is_settled, served.live = True, number
            self._tell("replaced", name, served, provider, None, began)
            if superseded is not None:
                superseded.set_result(None)
        _log.debug("server %d: %s replaced", self._id, name)
        return True

    async def wait_until_open(self) -> None:
        """Waits until every database added is open, and raises ``ValueError`` if any could not be, with the reason for
        each. Await it once all are added, so that a host does not go on without one. Clients may be served meanwhile."""
        self._offer_running_loop()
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
            self._entry(name).backend.provided.remove(self._core, name, _stop_serving)

    def session(self, context: dict[str, object] | None = None, *, autocommit: bool = False) -> HostSession:
        """SQL from the host, run as a client with ``context`` (as ``handle`` takes it) would run it. With
        ``autocommit`` each statement is a transaction of its own, but between ``BEGIN`` and ``COMMIT`` or
        ``ROLLBACK``. See ``HostSession``."""
        session = HostSession(self, context or {}, autocommit)
        with self._lock:
            self._ensure_open()
            self._sessions.add(session)
        return session

    async def close(self) -> None:
        """Ends what it does, and lets go of what it holds. Each client's socket is closed, what it runs is stopped, and
        its transaction rolls back; so does that of each ``session``. A COMMIT that has begun ends by itself. Then all
        that is served is removed, as by ``remove``: also from servers that serve it by way of ``provider``.

        A provider's connections are closed once no server serves it, and what still uses them has ended. Those of an
        ``N6kRemote`` are its own: close that too.

        From now on ``add``, ``replace``, ``session`` and ``handle`` raise ``RuntimeError``, and so do the statements of
        its sessions. To close it again does nothing. Do not await this from a callback of a client, which it stops."""
        with self._lock:
            self._is_closed = True
            clients, sessions = list(self._clients), list(self._sessions)
        _log.debug("server %d: closing, with %d clients", self._id, len(clients))
        ending = [
            asyncio.wrap_future(asyncio.run_coroutine_threadsafe(client.shut(), client.loop))
            for client in clients
            if client.loop.is_running()
        ]
        for client in clients:
            if not client.loop.is_running() and client.connection is not None:
                client.connection.close()
        await asyncio.gather(*ending, *(session._stop() for session in sessions), return_exceptions=True)
        for name in list(self._databases):
            # Another may have removed it meanwhile.
            with contextlib.suppress(ValueError):
                self.remove(name)
        _log.debug("server %d: closed", self._id)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, traceback: TracebackType | None
    ) -> None:
        await self.close()

    def _ensure_open(self) -> None:
        if self._is_closed:
            raise RuntimeError("the server is closed")

    def _offer_running_loop(self) -> None:
        if self._changes is not None:
            self._changes.offer_running_loop()

    def _serve_here(self) -> None:
        """Serves on the running event loop: what is async asks for it, and ``on_event`` is called on it."""
        loop = self._serving.loop = asyncio.get_running_loop()
        self._offer_running_loop()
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
        self._ensure_open()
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
        with self._lock:
            self._ensure_open()
            self._clients.add(client)
        try:
            await client.run()
        finally:
            with self._lock:
                self._clients.discard(client)


def _stop_serving(core: _core.Server, name: str) -> None:
    server = _servers.get(core.id)
    if server is None:
        core.remove(name)
        return
    with server._lock:
        core.remove(name)
        served = server._databases.pop(name)
        if server._changes is not None:
            server._changes.tell(Change("removed", name, served.provider, None, None))


async def _deliver_events(core: _core.Server, on_event: OnEvent) -> None:
    while True:
        fields = await core.next_event()
        try:
            told = on_event(event_of(fields))
            if inspect.isawaitable(told):
                await told
        except Exception:
            _log.exception("on_event raised")
