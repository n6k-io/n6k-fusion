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


class Refused(Exception):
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
        self.session: TextSession | None = None
        self.tasks: list[asyncio.Task[Any]] = []
        self.sending = asyncio.Lock()

    async def run(self) -> None:
        log.debug("%s: accepting", self.name)
        await self.websocket.accept()
        try:
            if (hello := await self.greeting()) is None:
                return
            following = self.start(self.receive())
            self.connection = await self.connect(hello, following)
            if self.connection is None:
                return
            await self.exchange(self.connection, hello, following)
        except Refused as refused:
            self.core.refused(refused.message)
            with contextlib.suppress(WebSocketDisconnect):
                await self.send(_core.hello_err(refused.exception_type, refused.message))
                await self.websocket.close(code=refused.code)
        except WebSocketDisconnect:
            log.debug("%s: left while it was sent to", self.name)
        finally:
            self.close()

    def close(self) -> None:
        log.debug("%s: over", self.name)
        if self.session is not None:
            self.session._over = True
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

    async def greeting(self) -> bytes | None:
        try:
            first = await asyncio.wait_for(self.receive(), _core.HELLO_TIMEOUT_MS / 1000)
        except TimeoutError:
            raise Refused("IOException", f"no FT_HELLO within {_core.HELLO_TIMEOUT_MS}ms", 1002) from None
        if isinstance(first, str):
            raise Refused("IOException", "the first frame must be FT_HELLO, not text", 1002)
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
            raise broken(exc, token) from None

    async def authenticated(
        self, authenticate: Authenticate, token: str, following: asyncio.Task[bytes | str | None]
    ) -> dict[str, object] | None:
        """What ``authenticate`` says, or ``None`` if the client leaves first. It sends nothing meanwhile, so ``following`` ends
        only if it leaves, or does not keep to the protocol: that is for later."""
        asking = asyncio.create_task(asked(authenticate, token))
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
                raise Refused("PermissionException", without(token, str(refused)) or "unauthorized", 1008) from None
            except Exception as exc:
                raise broken(exc, token) from None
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
                if self.session is None and (granted := connection.text()):
                    self.session = TextSession(dict(self.context), frozenset(granted), self.send_text)
                    self.start(self.converse(self.session))
            elif self.session is not None and self.session._over:
                if (answer := unanswered(message)) is not None:
                    await self.send(answer)
            elif self.session is not None and not self.session._take(message):
                await self.websocket.close(code=1008)
                return
            if (received := await following) is None:
                return
            message = received
            self.tasks.remove(following)
            following = self.start(self.receive())

    async def forward_link_frames(self, connection: Connection) -> None:
        while (frame := await connection.next_frame()) is not None:
            await self.send(frame)

    async def send_text(self, message: str) -> None:
        try:
            await self.send(message)
        except (WebSocketDisconnect, RuntimeError) as exc:
            raise ConnectionError("the client has left") from exc

    async def converse(self, session: TextSession) -> None:
        # For its task, which is all this is.
        _context.enter(dict(session.context), self.kept)
        handler = next(iter(self.text.values()))
        try:
            await handler(session)
        except ConnectionError:
            if not session._over:
                log.exception("a text handler raised")
        except Exception:
            log.exception("a text handler raised")
        finally:
            session._over = True


async def asked(authenticate: Authenticate, token: str) -> dict[str, object]:
    said = authenticate(token)
    context = await said if inspect.isawaitable(said) else said
    if not isinstance(context, dict):
        raise TypeError(f"authenticate returned {type(context).__name__}, not a dict")
    return context


def unanswered(message: str) -> str | None:
    """The error to a JSON-RPC request that has no handler any more; ``None`` if ``message`` waits for no answer."""
    try:
        request = json.loads(message)
    except ValueError:
        return None
    if not isinstance(request, dict) or "method" not in request or "id" not in request:
        return None
    error = {"code": -32603, "message": "the server's handler has ended"}
    return json.dumps({"jsonrpc": "2.0", "id": request["id"], "error": error})


def without(token: str, text: str) -> str:
    """``text``, which is the host's and may quote the token."""
    for spelled in {token, repr(token)[1:-1]} - {""}:
        text = text.replace(spelled, "<token>")
    return text


def broken(exc: BaseException, token: str) -> Refused:
    said = without(token, "".join(traceback.format_exception(exc)))
    log.error("a client was refused, because authenticate failed\n%s", said)
    return Refused("InvalidInputException", "internal error", 1011)
