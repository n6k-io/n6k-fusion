import asyncio
from collections.abc import Callable, Sequence

import pyarrow as pa
from starlette.websockets import WebSocket, WebSocketDisconnect

from n6k_fusion._core import Catalog, Connection


class Server:
    def __init__(self) -> None:
        self._catalog = Catalog()

    def table(
        self,
        schema: str,
        name: str,
        fn: Callable[[], pa.Table],
        *,
        primary_keys: Sequence[str] = (),
        arrow_schema: pa.Schema | None = None,
    ) -> None:
        """``fn`` is called for every query that reads the table. Without ``arrow_schema``,
        it is also called once here to learn the schema."""
        resolved = arrow_schema if arrow_schema is not None else fn().schema
        if missing := [k for k in primary_keys if k not in resolved.names]:
            raise ValueError(f"{schema}.{name}: primary keys {missing} are not columns of {resolved.names}")
        self._catalog.add_table(schema, name, resolved.serialize().to_pybytes(), list(primary_keys), fn)

    async def serve(self, websocket: WebSocket) -> None:
        await websocket.accept()
        connection = Connection(self._catalog)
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
