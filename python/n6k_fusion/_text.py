import asyncio
from collections.abc import Awaitable, Callable

WAITING = 256


class TextSession:
    """The text frames of one client: ``async for`` gives each it sends, and ``send`` answers."""

    def __init__(
        self, context: dict[str, object], capabilities: frozenset[str], send: Callable[[str], Awaitable[None]]
    ) -> None:
        self.context = context
        """Who the client is, as ``n6k_fusion.context()`` has it."""
        self.capabilities = capabilities
        """Those of ``mcp`` and ``jsonrpc`` it was granted: what it offered and ``handle`` has a handler for."""
        self._send = send
        self._messages: asyncio.Queue[str] = asyncio.Queue(WAITING)
        self._over = False

    def __aiter__(self) -> TextSession:
        return self

    async def __anext__(self) -> str:
        return await self._messages.get()

    async def send(self, message: str) -> None:
        """Raises ``ConnectionError`` once the client has left."""
        if not isinstance(message, str):
            raise TypeError(f"a message is a str, not {type(message).__name__}")
        if self._over:
            raise ConnectionError("the client has left")
        await self._send(message)

    def _take(self, message: str) -> bool:
        """``False`` if too many wait already."""
        if self._over:
            return True
        try:
            self._messages.put_nowait(message)
        except asyncio.QueueFull:
            return False
        return True


TextHandler = Callable[[TextSession], Awaitable[None]]
