import asyncio
from collections.abc import Awaitable, Callable


class TextSession:
    """The text frames of one client: ``async for`` gives each it sends, and ``send`` answers."""

    def __init__(
        self,
        context: dict[str, object],
        capabilities: frozenset[str],
        messages: asyncio.Queue[str],
        send: Callable[[str], Awaitable[None]],
    ) -> None:
        self.context = context
        """Who the client is, as ``n6k_fusion.context()`` has it."""
        self.capabilities = capabilities
        """Those of ``mcp`` and ``jsonrpc`` it was granted: what it offered and ``handle`` has a handler for."""
        self._messages = messages
        self._send = send

    def __aiter__(self) -> TextSession:
        return self

    async def __anext__(self) -> str:
        return await self._messages.get()

    async def send(self, message: str) -> None:
        """Raises ``ConnectionError`` once the client has left."""
        if not isinstance(message, str):
            raise TypeError(f"a message is a str, not {type(message).__name__}")
        await self._send(message)


TextHandler = Callable[[TextSession], Awaitable[None]]
