import asyncio
import contextlib
import inspect
import json
import logging
import traceback
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from typing import Any

from starlette.websockets import WebSocket, WebSocketDisconnect

from n6k_fusion import _context, _core
from n6k_fusion._core import Connection
from n6k_fusion._text import TextHandler, TextSession

log = logging.getLogger(__name__)

Authenticate = Callable[[str], Awaitable[dict[str, object]] | dict[str, object]]

MAX_WAITING_MESSAGES = 256


class RefusedError(Exception):
    def __init__(self, exception_type: str, message: str, code: int) -> None:
        self.exception_type, self.message, self.code = exception_type, message, code


class Client:
    """One client of a server, from its greeting until it leaves."""

    def __init__(
        self,
        core: _core.Server,
        websocket: WebSocket,
        name: str,
        *,
        context: dict[str, object],
        authenticate: Authenticate | None,
        text: Mapping[str, TextHandler],
    ) -> None:
        self.core = core
        self.websocket = websocket
        self.name = name
        self.context = context
        self.authenticate = authenticate
        self.text = text
        self.kept: dict[str, Any] = {}
        self.connection: Connection | None = None
        self.messages: asyncio.Queue[str] = asyncio.Queue(MAX_WAITING_MESSAGES)
        self.handler: asyncio.Task[None] | None = None
        self.has_left = False
        self.tasks: list[asyncio.Task[Any]] = []
        self.sending = asyncio.Lock()

    async def run(self) -> None:
        log.debug("%s: accepting", self.name)
        await self.websocket.accept()
        try:
            if (hello := await self.receive_hello()) is None:
                return
            following = self.start(self.receive())
            self.connection = await self.connect(hello, following)
            if self.connection is None:
                return
            await self.exchange(self.connection, hello, following)
        except RefusedError as refused:
            self.core.record_refused(refused.message)
            with contextlib.suppress(WebSocketDisconnect):
                await self.send(_core.hello_err(refused.exception_type, refused.message))
                await self.websocket.close(code=refused.code)
        except WebSocketDisconnect:
            log.debug("%s: left while it was sent to", self.name)
        finally:
            self.close()

    def close(self) -> None:
        log.debug("%s: over", self.name)
        self.has_left = True
        if self.connection is not None:
            self.connection.close()
        for task in self.tasks:
            task.cancel()

    def start[T](self, work: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
        task = asyncio.create_task(work)
        self.tasks.append(task)
        return task

    async def send(self, frame: bytes | str) -> None:
        async with self.sending:
            if isinstance(frame, str):
                await self.websocket.send_text(frame)
            else:
                await self.websocket.send_bytes(frame)

    async def receive(self) -> bytes | str | None:
        """``None`` once the client has left."""
        message = await self.websocket.receive()
        if message["type"] == "websocket.disconnect":
            log.debug("%s: disconnected (%s)", self.name, message.get("code"))
            return None
        received: bytes | str = message["bytes"] if message.get("bytes") is not None else message["text"]
        return received

    async def receive_hello(self) -> bytes | None:
        try:
            first = await asyncio.wait_for(self.receive(), _core.HELLO_TIMEOUT_MS / 1000)
        except TimeoutError:
            raise RefusedError("IOException", f"no FT_HELLO within {_core.HELLO_TIMEOUT_MS}ms", 1002) from None
        if isinstance(first, str):
            raise RefusedError("IOException", "the first frame must be FT_HELLO, not text", 1002)
        return first

    async def connect(self, hello: bytes, following: asyncio.Task[bytes | str | None]) -> Connection | None:
        if self.authenticate is None or (token := _core.token_of(hello)) is None:
            return Connection(self.core, self.context, list(self.text), self.kept)
        if (context := await self.authenticated(self.authenticate, token, following)) is None:
            return None
        self.context = context
        try:
            return Connection(self.core, self.context, list(self.text), self.kept)
        except Exception as exc:
            log_authenticate_failure(exc, token)
            raise internal_error() from None

    async def authenticated(
        self, authenticate: Authenticate, token: str, following: asyncio.Task[bytes | str | None]
    ) -> dict[str, object] | None:
        """What ``authenticate`` says, or ``None`` if the client leaves first. It sends nothing meanwhile, so ``following`` ends
        only if it leaves, or does not keep to the protocol: that is for later."""
        asking = asyncio.create_task(call_authenticate(authenticate, token))
        try:
            waiting: set[asyncio.Task[Any]] = {asking, following}
            while not asking.done():
                done, _ = await asyncio.wait(
                    waiting, timeout=_core.PENDING_INTERVAL_MS / 1000, return_when=asyncio.FIRST_COMPLETED
                )
                if following in done:
                    if following.exception() is None and following.result() is None:
                        return None
                    waiting.discard(following)
                elif not done:
                    await self.send(_core.hello_pending())
            try:
                return asking.result()
            except PermissionError as refused:
                reason = redact_token(token, str(refused)) or "unauthorized"
                raise RefusedError("PermissionException", reason, 1008) from None
            except Exception as exc:
                log_authenticate_failure(exc, token)
                raise internal_error() from None
        finally:
            asking.cancel()

    async def exchange(self, connection: Connection, hello: bytes, following: asyncio.Task[bytes | str | None]) -> None:
        try:
            async with asyncio.TaskGroup() as group:
                forwarding = group.create_task(self.forward_link_frames(connection))
                await self.serve(connection, hello, following)
                forwarding.cancel()
        except* WebSocketDisconnect:
            log.debug("%s: left while it was sent to", self.name)

    async def serve(
        self, connection: Connection, message: bytes | str, following: asyncio.Task[bytes | str | None]
    ) -> None:
        while True:
            if isinstance(message, bytes):
                frames, broken_by = connection.receive(message)
                for frame in frames:
                    await self.send(frame)
                if broken_by is not None:
                    log.warning("%s: closed, because it broke the protocol: %s", self.name, broken_by)
                    # All that a close frame holds.
                    reason = broken_by.encode()[:123].decode(errors="ignore")
                    await self.websocket.close(code=1002, reason=reason)
                    return
                if self.handler is None and (granted := connection.granted_text_capabilities()):
                    session = TextSession(dict(self.context), frozenset(granted), self.messages, self.send_text)
                    self.handler = self.start(self.run_text_handler(session))
            elif self.handler is not None and not await self.take_text(message, self.handler):
                return
            if (received := await following) is None:
                return
            message = received
            self.tasks.remove(following)
            following = self.start(self.receive())

    async def take_text(self, message: str, handler: asyncio.Task[None]) -> bool:
        """``False`` if too many wait already, and the socket is closed."""
        if handler.done():
            if (answer := error_to_request(message)) is not None:
                await self.send(answer)
            return True
        try:
            self.messages.put_nowait(message)
        except asyncio.QueueFull:
            await self.websocket.close(code=1008)
            return False
        return True

    async def forward_link_frames(self, connection: Connection) -> None:
        while (frame := await connection.next_frame()) is not None:
            await self.send(frame)

    async def send_text(self, message: str) -> None:
        if self.has_left:
            raise ConnectionError("the client has left")
        try:
            await self.send(message)
        except (WebSocketDisconnect, RuntimeError) as exc:
            raise ConnectionError("the client has left") from exc

    async def run_text_handler(self, session: TextSession) -> None:
        # For its task, which is all this is.
        _context.enter(dict(session.context), self.kept)
        handler = next(iter(self.text.values()))
        try:
            await handler(session)
        except ConnectionError:
            if not self.has_left:
                log.exception("a text handler raised")
        except Exception:
            log.exception("a text handler raised")


async def call_authenticate(authenticate: Authenticate, token: str) -> dict[str, object]:
    said = authenticate(token)
    context = await said if inspect.isawaitable(said) else said
    if not isinstance(context, dict):
        raise TypeError(f"authenticate returned {type(context).__name__}, not a dict")
    return context


def error_to_request(message: str) -> str | None:
    """Of a JSON-RPC request that no handler will answer; ``None`` if ``message`` is not one."""
    try:
        request = json.loads(message)
    except ValueError:
        return None
    if not isinstance(request, dict) or "method" not in request or "id" not in request:
        return None
    error = {"code": -32603, "message": "the server's handler has ended"}
    return json.dumps({"jsonrpc": "2.0", "id": request["id"], "error": error})


def redact_token(token: str, text: str) -> str:
    for spelled in {token, repr(token)[1:-1]} - {""}:
        text = text.replace(spelled, "<token>")
    return text


def log_authenticate_failure(exc: BaseException, token: str) -> None:
    said = redact_token(token, "".join(traceback.format_exception(exc)))
    log.error("a client was refused, because authenticate failed\n%s", said)


def internal_error() -> RefusedError:
    return RefusedError("InvalidInputException", "internal error", 1011)
