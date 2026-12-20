import inspect
import json
from collections.abc import Awaitable, Callable, Mapping
from typing import Any


class TextSession:
    """One client, from ``on_session``, ``on_text`` or an ``on_method`` method: what is sent to it in text frames."""

    def __init__(
        self,
        context: dict[str, object],
        capabilities: frozenset[str],
        send: Callable[[str], Awaitable[None]],
    ) -> None:
        self.context = context
        """Who the client is, as ``n6k_fusion.context()`` has it."""
        self.capabilities = capabilities
        """Those of ``mcp`` and ``jsonrpc`` it was granted: what it offered and ``handle`` grants. None, and it is sent
        nothing."""
        self._send = send

    async def send(self, message: str) -> None:
        """Raises ``ConnectionError`` if the client did not ask for text, or has left."""
        if not isinstance(message, str):
            raise TypeError(f"a message is a str, not {type(message).__name__}")
        if not self.capabilities:
            raise ConnectionError("the client did not ask for text")
        await self._send(message)

    async def notify(self, method: str, params: object = None) -> None:
        """A JSON-RPC notification; raises as ``send`` does."""
        notification: dict[str, object] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            notification["params"] = params
        await self.send(json.dumps(notification))


class RpcError(Exception):
    """Raised by an ``on_method`` method: the error the client is answered with, and nothing is logged."""

    def __init__(self, message: str, *, code: int = -32000, data: object = None) -> None:
        super().__init__(message)
        self.message, self.code, self.data = message, code, data


OnSession = Callable[[TextSession], Awaitable[None] | None]
OnText = Callable[[TextSession, str], Awaitable[None] | None]
Method = Callable[[TextSession, Any], Any]
Methods = Mapping[str, Method]

TEXT_CAPABILITIES = frozenset({"mcp", "jsonrpc"})


async def called(fn: Callable[..., Any], *args: object) -> Any:
    said = fn(*args)
    return await said if inspect.isawaitable(said) else said


def request_of(frame: str) -> dict[str, Any] | None:
    """The JSON-RPC request or notification ``frame`` is; ``None`` if it is neither."""
    try:
        sent = json.loads(frame)
    except ValueError:
        return None
    if not isinstance(sent, dict) or not isinstance(sent.get("method"), str):
        return None
    return sent


def result(id: object, value: object) -> str:
    return json.dumps({"jsonrpc": "2.0", "id": id, "result": value})


def error(id: object, code: int, message: str, data: object = None) -> str:
    said: dict[str, object] = {"code": code, "message": message}
    if data is not None:
        said["data"] = data
    return json.dumps({"jsonrpc": "2.0", "id": id, "error": said})
