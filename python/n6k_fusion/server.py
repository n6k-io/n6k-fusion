import asyncio
import contextlib
import inspect
import logging
import traceback
import weakref
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any

from starlette.websockets import WebSocket, WebSocketDisconnect

from n6k_fusion import _context, _core
from n6k_fusion._core import Connection
from n6k_fusion._event import OnEvent, event_of
from n6k_fusion._text import TextHandler, TextSession
from n6k_fusion.grants import Grants, Specs, specs_of
from n6k_fusion.provider import Problems, Provider, apply, warn

_log = logging.getLogger(__name__)

Authenticate = Callable[[str], Awaitable[dict[str, object]] | dict[str, object]]


@dataclass
class _Served:
    provider: Provider
    database: _core.Database
    # The server's own, over the provider's.
    grants: Specs | None
    governed: _core.Database
    includes: list[str]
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

    def _open(self) -> _core.Database:
        if self._server._databases.get(self._name) is not self._of:
            raise ValueError(f"the server it is of no longer serves {self._name}")
        return self._of.governed

    def _includes(self) -> list[str]:
        return self._of.includes

    def _add_server(self, server: weakref.ref[Server]) -> None:
        super()._add_server(server)
        self._of.provider._add_server(server)


def _governed(name: str, provider: Provider, database: _core.Database, grants: Specs | None) -> _core.Database:
    governed, problems = provider._govern(database)
    if not problems and grants is not None:
        governed, problems = governed.governed(grants)
    for of, why in problems:
        raise ValueError(f"{name}: {of}: {why}")
    return governed


class Server:
    """Serves databases over the n6k protocol, each under the name a client attaches.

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
        self._databases: dict[str, _Served] = {}
        self._on_event = on_event
        self._telling: asyncio.Task[None] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    def add(self, name: str, provider: Provider, *, grants: Grants | None = None, include: str | None = None) -> None:
        """``name`` is what a client's ``ATTACH … AS name`` (or its ``catalog`` option) names. Clients it is there for are
        told of it, if any are connected.

        ``grants`` are as a ``Provider``'s, and narrow those it has: a client reaches what both allow. Without, it reaches
        what the provider grants.

        ``include`` is a SQL condition on a client's context, such as ``"$sub = 'hr'"``. For a client it does not hold
        for, or whose context lacks a name in it, the database is not there: it is not listed, and cannot be opened."""
        specs = None if grants is None else specs_of(grants)
        with provider._lock:
            try:
                database = provider._current() or provider._open()
            except ValueError as exc:
                raise ValueError(f"{name}: {exc}") from exc
            governed = _governed(name, provider, database, specs)
            includes = [*provider._includes(), *([] if include is None else [include])]
            self._core.add(name, governed, includes)
            self._databases[name] = _Served(provider, database, specs, governed, includes)
            here = weakref.ref(self)
            provider._serving.append((here, name))
            provider._add_server(here)

    def provider(self, name: str) -> Provider:
        """What this server serves as ``name``, for another server to ``add``. The grants and ``include`` here hold there
        too: those given there can only narrow them. Both read the context of the other server's client, and its memory
        limits, ``idle_timeout`` and ``on_event`` apply, not this one's. This server need not serve any client itself.

        What changes here changes there: ``set_grants``, a ``sync``, a table added. ``remove`` removes it there."""
        with self._entry(name).provider._lock:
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
        with self._entry(name).provider._lock:
            served = self._entry(name)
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
        provider = self._entry(name).provider
        with provider._lock:
            again = self._entry(name).again()
            for server, as_name in [] if again is None else again._served():
                server.remove(as_name)
            self._core.remove(name)
            del self._databases[name]
            provider._serving = [(ref, n) for ref, n in provider._serving if (ref(), n) != (self, name)]

    def _entry(self, name: str) -> _Served:
        if name not in self._databases:
            raise ValueError(f"no database named {name} is served")
        return self._databases[name]

    async def serve(
        self,
        websocket: WebSocket,
        context: dict[str, object] | None = None,
        *,
        authenticate: Authenticate | None = None,
        text: Mapping[str, TextHandler] | None = None,
    ) -> None:
        """Serves one client. ``context`` is what the host knows of it after its own auth (e.g.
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
            raise ValueError("serve takes a context or authenticate, not both")
        if text is not None and not (text and text.keys() <= {"mcp", "jsonrpc"}):
            raise ValueError(f"text has a handler for 'mcp', 'jsonrpc' or both, not {sorted(text)}")
        names, handlers = list(text or {}), list((text or {}).values())
        if any(handler != handlers[0] for handler in handlers):
            raise ValueError("text has one handler: a frame does not say whether it is for 'mcp' or 'jsonrpc'")
        self._loop = asyncio.get_running_loop()
        if self._on_event is not None and (self._telling is None or self._telling.get_loop() is not self._loop):
            self._telling = self._loop.create_task(_tell(self._core, self._on_event))
        await websocket.accept()
        tasks: list[asyncio.Task[Any]] = []
        connection: Connection | None = None
        kept: dict[str, Any] = {}
        sending = asyncio.Lock()

        async def send(frame: bytes | str) -> None:
            async with sending:
                if isinstance(frame, str):
                    await websocket.send_text(frame)
                else:
                    await websocket.send_bytes(frame)

        async def forward_link_frames(connection: Connection) -> None:
            while (frame := await connection.next_frame()) is not None:
                await send(frame)

        def receiving() -> asyncio.Task[bytes | str]:
            tasks.append(asyncio.create_task(_receive(websocket)))
            return tasks[-1]

        session: TextSession | None = None
        try:
            try:
                first = await asyncio.wait_for(_receive(websocket), _core.HELLO_TIMEOUT_MS / 1000)
            except TimeoutError:
                raise _Refused("IOException", f"no FT_HELLO within {_core.HELLO_TIMEOUT_MS}ms", 1002) from None
            hello = first if isinstance(first, bytes) else b""
            following = receiving()
            if authenticate is not None and (token := _core.token_of(hello)) is not None:
                context = await _authenticated(authenticate, token, following, send)
                try:
                    connection = Connection(self._core, context, names, kept)
                except Exception as exc:
                    raise _broken(exc, token) from None
            else:
                connection = Connection(self._core, context or {}, names, kept)
            tasks.append(asyncio.create_task(forward_link_frames(connection)))
            message: bytes | str = hello
            while True:
                if isinstance(message, bytes):
                    frames, close = connection.receive(message)
                    for frame in frames:
                        await send(frame)
                    if close:
                        await websocket.close(code=1002)
                        return
                    if session is None and (granted := connection.text()):
                        session = TextSession(dict(context or {}), frozenset(granted), _unless_gone(send))
                        tasks.append(asyncio.create_task(_converse(handlers[0], session, kept)))
                elif session is not None and not session._take(message):
                    await websocket.close(code=1008)
                    return
                message = await following
                tasks.remove(following)
                following = receiving()
        except _Refused as refused:
            self._core.refused(refused.message)
            with contextlib.suppress(WebSocketDisconnect):
                await send(_core.hello_err(refused.exception_type, refused.message))
                await websocket.close(code=refused.code)
        except WebSocketDisconnect:
            pass
        finally:
            if session is not None:
                session._over = True
            if connection is not None:
                connection.close()
            for task in tasks:
                task.cancel()


class _Refused(Exception):
    def __init__(self, exception_type: str, message: str, code: int) -> None:
        self.exception_type, self.message, self.code = exception_type, message, code


async def _receive(websocket: WebSocket) -> bytes | str:
    message = await websocket.receive()
    if message["type"] == "websocket.disconnect":
        raise WebSocketDisconnect(message.get("code", 1000), message.get("reason"))
    received: bytes | str = message["bytes"] if message.get("bytes") is not None else message["text"]
    return received


def _without(token: str, text: str) -> str:
    """``text``, which is the host's and may quote the token."""
    for spelled in {token, repr(token)[1:-1]} - {""}:
        text = text.replace(spelled, "<token>")
    return text


def _broken(exc: BaseException, token: str) -> _Refused:
    said = _without(token, "".join(traceback.format_exception(exc)))
    _log.error("a client was refused, because authenticate failed\n%s", said)
    return _Refused("InvalidInputException", "internal error", 1011)


async def _authenticated(
    authenticate: Authenticate,
    token: str,
    following: asyncio.Task[bytes | str],
    send: Callable[[bytes], Awaitable[None]],
) -> dict[str, object]:
    """What ``authenticate`` says, for as long as the client waits. It sends nothing meanwhile, so ``following`` ends
    only if it leaves, or does not keep to the protocol: that is for later."""

    async def asked() -> dict[str, object]:
        said = authenticate(token)
        context = await said if inspect.isawaitable(said) else said
        if not isinstance(context, dict):
            raise TypeError(f"authenticate returned {type(context).__name__}, not a dict")
        return context

    asking = asyncio.create_task(asked())
    try:
        waiting: set[asyncio.Task[Any]] = {asking, following}
        while not asking.done():
            done, _ = await asyncio.wait(
                waiting, timeout=_core.PENDING_INTERVAL_MS / 1000, return_when=asyncio.FIRST_COMPLETED
            )
            if following in done:
                if isinstance(gone := following.exception(), WebSocketDisconnect):
                    raise gone
                waiting.discard(following)
            elif not done:
                await send(_core.hello_pending())
        try:
            return asking.result()
        except PermissionError as refused:
            raise _Refused("PermissionException", _without(token, str(refused)) or "unauthorized", 1008) from None
        except Exception as exc:
            raise _broken(exc, token) from None
    finally:
        asking.cancel()


def _unless_gone(send: Callable[[str], Awaitable[None]]) -> Callable[[str], Awaitable[None]]:
    async def unless_gone(message: str) -> None:
        try:
            await send(message)
        except (WebSocketDisconnect, RuntimeError) as exc:
            raise ConnectionError("the client has left") from exc

    return unless_gone


async def _converse(handler: TextHandler, session: TextSession, kept: dict[str, Any]) -> None:
    # For its task, which is all this is.
    _context.enter(dict(session.context), kept)
    try:
        await handler(session)
    except ConnectionError:
        if not session._over:
            _log.exception("a text handler raised")
    except Exception:
        _log.exception("a text handler raised")
    finally:
        session._over = True


async def _tell(core: _core.Server, on_event: OnEvent) -> None:
    while True:
        event = event_of(await core.next_event())
        try:
            told = on_event(event)
            if inspect.isawaitable(told):
                await told
        except Exception:
            _log.exception("on_event raised")
