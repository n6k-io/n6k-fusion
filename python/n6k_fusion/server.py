import asyncio

from starlette.websockets import WebSocket, WebSocketDisconnect

from n6k_fusion import _core
from n6k_fusion._core import Connection
from n6k_fusion.database import Database


class Server:
    """Serves databases over the n6k protocol, each under the name a client attaches."""

    def __init__(self) -> None:
        self._core = _core.Server()

    def add(self, name: str, database: Database) -> None:
        """``name`` is what a client's ``ATTACH … AS name`` (or its ``catalog`` option) names."""
        self._core.add(name, database._core)

    async def serve(self, websocket: WebSocket) -> None:
        await websocket.accept()
        connection = Connection(self._core)
        sending = asyncio.Lock()

        async def send(frame: bytes) -> None:
            async with sending:
                await websocket.send_bytes(frame)

        async def forward_link_frames() -> None:
            while (frame := await connection.next_frame()) is not None:
                await send(frame)

        writer = asyncio.create_task(forward_link_frames())
        try:
            while True:
                frames, close = connection.receive(await websocket.receive_bytes())
                for frame in frames:
                    await send(frame)
                if close:
                    await websocket.close(code=1002)
                    return
        except WebSocketDisconnect:
            pass
        finally:
            connection.close()
            writer.cancel()
