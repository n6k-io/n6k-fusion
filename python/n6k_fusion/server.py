import asyncio
import inspect
from collections.abc import Callable, Sequence

import pyarrow as pa
from starlette.websockets import WebSocket, WebSocketDisconnect

from n6k_fusion._core import Catalog, Connection

_SQL_TYPES: dict[object, str] = {bool: "BOOLEAN", int: "BIGINT", float: "DOUBLE", str: "VARCHAR"}


def _sql_literal(value: object) -> str:
    """A Python default as `duckdb_functions()` spells a parameter default."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    raise ValueError(f"default {value!r} has no SQL literal")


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
        on_insert: Callable[[pa.Table], object] | None = None,
    ) -> None:
        """``fn`` is called for every query that reads the table. Without ``arrow_schema``,
        it is also called once here to learn the schema.

        ``on_insert`` is called at COMMIT, once per INSERT statement the transaction ran, with
        that statement's rows in the table's schema; columns the INSERT left out are null.
        Raising fails the commit."""
        resolved = arrow_schema if arrow_schema is not None else fn().schema
        if missing := [k for k in primary_keys if k not in resolved.names]:
            raise ValueError(f"{schema}.{name}: primary keys {missing} are not columns of {resolved.names}")
        insert = None if on_insert is None else (lambda rows: on_insert(pa.table(rows)))
        self._catalog.add_table(schema, name, resolved.serialize().to_pybytes(), list(primary_keys), fn, insert)

    def rpc(self, schema: str, name: str, fn: Callable[..., pa.Table], *, returns: pa.Schema) -> None:
        """``fn``'s parameters, each annotated ``int``, ``float``, ``str`` or ``bool``, are the SQL
        arguments; a Python default makes one optional. It must return a table of ``returns``."""
        params = []
        for param in inspect.signature(fn).parameters.values():
            if param.annotation is inspect.Parameter.empty:
                raise ValueError(f"{schema}.{name}: parameter {param.name!r} has no type annotation")
            sql_type = _SQL_TYPES.get(param.annotation)
            if sql_type is None:
                raise ValueError(
                    f"{schema}.{name}: parameter {param.name!r} is {param.annotation!r}; "
                    f"expected one of {[t.__name__ for t in _SQL_TYPES]}"
                )
            default = None if param.default is inspect.Parameter.empty else _sql_literal(param.default)
            params.append((param.name, sql_type, default))

        def call(kwargs: dict[str, object]) -> pa.Table:
            result = fn(**kwargs)
            if not isinstance(result, pa.Table):
                raise TypeError(f"rpc {schema}.{name} returned {type(result).__name__}, not a pyarrow Table")
            if result.schema.equals(returns):
                return result
            try:
                return result.select(returns.names).cast(returns)
            except (KeyError, pa.ArrowInvalid, pa.ArrowNotImplementedError) as exc:
                raise ValueError(f"rpc {schema}.{name} returned {result.schema}, not {returns}") from exc

        self._catalog.add_rpc(schema, name, params, returns.serialize().to_pybytes(), call)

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
