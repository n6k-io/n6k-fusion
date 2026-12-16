import asyncio
import contextlib
import inspect
import logging
import traceback
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

import pyarrow as pa
from starlette.websockets import WebSocket, WebSocketDisconnect

from n6k_fusion import _context, _core
from n6k_fusion._core import Connection
from n6k_fusion._event import OnEvent, event_of
from n6k_fusion._text import TextHandler, TextSession
from n6k_fusion.database import Database, Filter, _grant_specs, _split
from n6k_fusion.files import Files
from n6k_fusion.postgres import Postgres

_log = logging.getLogger(__name__)

Authenticate = Callable[[str], Awaitable[dict[str, object]] | dict[str, object]]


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
        self._on_event = on_event
        self._telling: asyncio.Task[None] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    def add(self, name: str, database: Database) -> None:
        """``name`` is what a client's ``ATTACH … AS name`` (or its ``catalog`` option) names.
        Grants are checked here, so a table they name must already exist. Clients it is there for
        (``Database(include=...)``) are told of it, if any are connected."""
        grants = None if database._grants is None else _grant_specs(database._grants)
        if isinstance(database, Postgres):
            self._core.add_postgres(name, database._params, grants or [], database._include)
            return
        if isinstance(database, Files):
            paths = [(*_split(table), path) for table, path in database._paths.items()]
            self._core.add_files(name, paths, grants, database._include)
            return
        if not database._computes_tables():
            self._core.add(name, database._core, grants, database._include)
            return
        schemas = {_split(table): schema for table, schema in database.tables().items()}
        keys = {_split(table): list(columns) for table, columns in database.primary_keys().items()}
        if unknown := sorted(f"{s}.{t}" for s, t in keys.keys() - schemas.keys()):
            raise ValueError(f"primary_keys names tables that tables() does not: {unknown}")
        tables = [
            (s, t, schema.serialize().to_pybytes(), keys.get((s, t), [])) for (s, t), schema in schemas.items()
        ]

        def scan(schema: str, table: str, columns: list[str], filters: list[Filter]) -> pa.Table | pa.RecordBatchReader:
            result = self._resolve(database.scan(f"{schema}.{table}", columns, filters))
            wanted = pa.schema([schemas[(schema, table)].field(c) for c in columns])
            if not isinstance(result, (pa.Table, pa.RecordBatchReader)):
                raise TypeError(f"{schema}.{table}: scan returned {type(result).__name__}, not a pyarrow Table")
            if result.schema.equals(wanted):
                return result
            try:
                if isinstance(result, pa.RecordBatchReader):
                    result.schema.empty_table().select(columns).cast(wanted)
                    return pa.RecordBatchReader.from_batches(wanted, (b.select(columns).cast(wanted) for b in result))
                return result.select(columns).cast(wanted)
            except (KeyError, pa.ArrowInvalid, pa.ArrowNotImplementedError) as exc:
                raise ValueError(f"{schema}.{table}: scan returned {result.schema}, not {wanted}") from exc

        def insert(schema: str, table: str, rows: Any) -> None:
            self._resolve(database.insert(f"{schema}.{table}", pa.table(rows)))

        def update(schema: str, table: str, rows: Any, columns: list[str]) -> None:
            self._resolve(database.update(f"{schema}.{table}", pa.table(rows), columns))

        def delete(schema: str, table: str, keys: Any) -> None:
            self._resolve(database.delete(f"{schema}.{table}", pa.table(keys)))

        def merge(schema: str, table: str, inserts: Any, updates: Any, columns: list[str], deletes: Any) -> None:
            rows = pa.table(inserts), pa.table(updates), columns, pa.table(deletes)
            self._resolve(database.merge(f"{schema}.{table}", *rows))

        self._core.add_scanning(
            name,
            tables,
            scan,
            insert if database._overrides("insert") else None,
            update if database._overrides("update") else None,
            delete if database._overrides("delete") else None,
            merge if database._overrides("merge") else None,
            grants,
            database._include,
        )

    def remove(self, name: str) -> None:
        """Stops serving ``name``, and tells the clients it was there for. A statement that runs on it finishes, and a
        transaction that has used it may still commit. The next statement on it is refused."""
        self._core.remove(name)

    def refresh(self, name: str) -> None:
        """Takes up changes to the tables of the ``Postgres`` database served as ``name``, such as an
        ``ALTER TABLE``. Attached clients are told, and need not attach again; open transactions go on.
        A granted table that is gone, or whose filter no longer fits it, is logged and not served until a
        refresh finds it whole. Blocks: from async code, use ``asyncio.to_thread``."""
        for problem in self._core.refresh(name):
            _log.warning("%s: not serving %s", name, problem)

    def _resolve(self, value: Any) -> Any:
        """``value``, awaited on the serving event loop if it is awaitable. Runs off that loop."""
        if not inspect.isawaitable(value):
            return value
        if self._loop is None:
            raise RuntimeError("an async database method ran before the server served")
        values = _context._current.get({})
        return asyncio.run_coroutine_threadsafe(_awaited(value, values), self._loop).result()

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

        ``text`` is ``{"mcp": handler}`` or ``{"jsonrpc": handler}``, for the text frames the client sends on the same
        socket. ``await handler(session)`` runs for a client that offers it, and is cancelled when the client leaves
        (``TextSession``). An error in it is logged, and the client's SQL goes on."""
        if context is not None and authenticate is not None:
            raise ValueError("serve takes a context or authenticate, not both")
        if text is not None and (len(text) != 1 or not text.keys() <= {"mcp", "jsonrpc"}):
            raise ValueError(f"text has one handler, for 'mcp' or 'jsonrpc', not {sorted(text)}")
        capability, handler = next(iter(text.items())) if text else (None, None)
        self._loop = asyncio.get_running_loop()
        if self._on_event is not None and (self._telling is None or self._telling.get_loop() is not self._loop):
            self._telling = self._loop.create_task(_tell(self._core, self._on_event))
        await websocket.accept()
        tasks: list[asyncio.Task[Any]] = []
        connection: Connection | None = None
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
                    connection = Connection(self._core, context, capability)
                except Exception as exc:
                    raise _broken(exc, token) from None
            else:
                connection = Connection(self._core, context or {}, capability)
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
                    if session is None and handler is not None and connection.takes_text():
                        session = TextSession(dict(context or {}), _unless_gone(send))
                        tasks.append(asyncio.create_task(_converse(handler, session)))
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
    return message["bytes"] if message.get("bytes") is not None else message["text"]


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


async def _converse(handler: TextHandler, session: TextSession) -> None:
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


async def _awaited(value: Any, values: dict[str, object]) -> Any:
    """Awaits on the serving loop, where the caller's context is not current: set it again."""
    token = _context._current.set(values)
    try:
        return await value
    finally:
        _context._current.reset(token)
