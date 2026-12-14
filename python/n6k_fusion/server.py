from collections.abc import Callable, Sequence

import pyarrow as pa
from starlette.websockets import WebSocket, WebSocketDisconnect

from n6k_fusion._core import Catalog, Connection


class Server:
    def __init__(self) -> None:
        self._catalog = Catalog()
        self._sources: dict[tuple[str, str], Callable[[], pa.Table]] = {}

    def table(
        self,
        schema: str,
        name: str,
        fn: Callable[[], pa.Table],
        *,
        primary_keys: Sequence[str] = (),
        arrow_schema: pa.Schema | None = None,
    ) -> None:
        """Without ``arrow_schema``, ``fn`` is called once here to learn it."""
        resolved = arrow_schema if arrow_schema is not None else fn().schema
        if missing := [k for k in primary_keys if k not in resolved.names]:
            raise ValueError(f"{schema}.{name}: primary keys {missing} are not columns of {resolved.names}")
        self._catalog.add_table(schema, name, resolved.serialize().to_pybytes(), list(primary_keys))
        self._sources[(schema, name)] = fn

    async def serve(self, websocket: WebSocket) -> None:
        await websocket.accept()
        connection = Connection(self._catalog)
        try:
            while True:
                frames, close = connection.receive(await websocket.receive_bytes())
                for frame in frames:
                    await websocket.send_bytes(frame)
                if close:
                    await websocket.close(code=1002)
                    return
        except WebSocketDisconnect:
            pass
