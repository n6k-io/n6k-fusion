import inspect
from collections.abc import Callable, Sequence
from typing import Any, overload

import pyarrow as pa

from n6k_fusion import _core
from n6k_fusion.grants import split_name
from n6k_fusion.provider import Provider

_SQL_TYPES: dict[object, str] = {bool: "BOOLEAN", int: "BIGINT", float: "DOUBLE", str: "VARCHAR"}

TableFn = Callable[[], pa.Table | pa.RecordBatchReader]
RpcFn = Callable[..., pa.Table]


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


InsertFn = Callable[[pa.Table], object]
UpdateFn = Callable[[pa.Table, list[str]], object]
DeleteFn = Callable[[pa.Table], object]
MergeFn = Callable[[pa.Table, pa.Table, list[str], pa.Table], object]


class Functions(Provider):
    """Tables and RPCs made from Python functions. Those added where it is served already are told to attached clients,
    who see one if a grant of ``"*"`` is for it or ``Server.set_grants`` names it. One that the grant of ``"*"`` does not fit
    is not added.

    It has no transactions: a client's transaction may write to it once, and then write nothing else."""

    def __init__(self) -> None:
        super().__init__()
        self._core = _core.FunctionDatabase()

    def _open(self) -> _core.Database:
        return _core.open_functions(self._core)

    def _added(self, schema: str, name: str, remove: Callable[[str, str], None]) -> None:
        try:
            self._replace(self._open(), added=f"{schema}.{name}")
        except ValueError:
            remove(schema, name)
            raise

    @overload
    def table(
        self,
        name: str,
        fn: TableFn,
        *,
        primary_keys: Sequence[str] = (),
        arrow_schema: pa.Schema | None = None,
        on_insert: InsertFn | None = None,
        on_update: UpdateFn | None = None,
        on_delete: DeleteFn | None = None,
        on_merge: MergeFn | None = None,
    ) -> TableFn: ...

    @overload
    def table(
        self,
        name: str,
        fn: None = None,
        *,
        primary_keys: Sequence[str] = (),
        arrow_schema: pa.Schema | None = None,
        on_insert: InsertFn | None = None,
        on_update: UpdateFn | None = None,
        on_delete: DeleteFn | None = None,
        on_merge: MergeFn | None = None,
    ) -> Callable[[TableFn], TableFn]: ...

    def table(
        self,
        name: str,
        fn: TableFn | None = None,
        *,
        primary_keys: Sequence[str] = (),
        arrow_schema: pa.Schema | None = None,
        on_insert: InsertFn | None = None,
        on_update: UpdateFn | None = None,
        on_delete: DeleteFn | None = None,
        on_merge: MergeFn | None = None,
    ) -> Any:
        """``fn`` is called for each scan of the table, so twice by a query that joins it to itself. It returns a
        table, or a reader, which is read only as far as the client's memory goes.
        Without ``arrow_schema``, it is also called once here to learn the schema. Without ``fn``, a decorator.

        A transaction writes once to a database of Python tables. The write hook is called at
        COMMIT; raising fails the commit. ``on_insert(rows)`` gets the rows in the table's schema, columns the
        INSERT left out null; it is called for an INSERT of no rows too. ``on_update(rows, columns)`` gets the primary key, then the
        ``columns`` the UPDATE set, with their new values. ``on_delete(keys)`` gets the primary
        keys. UPDATE and DELETE need ``primary_keys``. ``on_merge(inserts, updates, columns, deletes)`` is called
        instead for a statement that changes rows in more than one way, as ``CustomProvider.merge`` says.

        ``RETURNING`` answers with the rows the hook will be given, before it is: store them as they are. An INSERT
        that leaves a column out cannot have one, since a hook may fill the column in."""
        if fn is None:
            return lambda f: self.table(
                name,
                f,
                primary_keys=primary_keys,
                arrow_schema=arrow_schema,
                on_insert=on_insert,
                on_update=on_update,
                on_delete=on_delete,
                on_merge=on_merge,
            )
        schema, table = split_name(name)
        resolved = arrow_schema if arrow_schema is not None else fn().schema
        if missing := [k for k in primary_keys if k not in resolved.names]:
            raise ValueError(f"{name}: primary keys {missing} are not columns of {resolved.names}")
        with self._lock:
            self._core.add_table(
                schema,
                table,
                resolved.serialize().to_pybytes(),
                list(primary_keys),
                fn,
                None if on_insert is None else (lambda rows: on_insert(pa.table(rows))),
                None if on_update is None else (lambda rows, columns: on_update(pa.table(rows), columns)),
                None if on_delete is None else (lambda keys: on_delete(pa.table(keys))),
                None
                if on_merge is None
                else (
                    lambda inserts, updates, columns, deletes: on_merge(
                        pa.table(inserts), pa.table(updates), columns, pa.table(deletes)
                    )
                ),
            )
            self._added(schema, table, self._core.remove_table)
        return fn

    @overload
    def rpc(self, name: str, fn: RpcFn, *, returns: pa.Schema) -> RpcFn: ...

    @overload
    def rpc(self, name: str, fn: None = None, *, returns: pa.Schema) -> Callable[[RpcFn], RpcFn]: ...

    def rpc(self, name: str, fn: RpcFn | None = None, *, returns: pa.Schema) -> Any:
        """``fn``'s parameters, each annotated ``int``, ``float``, ``str`` or ``bool``, are the SQL
        arguments; a Python default makes one optional. It must return a table of ``returns``.
        Without ``fn``, a decorator."""
        if fn is None:
            return lambda f: self.rpc(name, f, returns=returns)
        schema, function = split_name(name)
        params = []
        for param in inspect.signature(fn).parameters.values():
            if param.annotation is inspect.Parameter.empty:
                raise ValueError(f"{name}: parameter {param.name!r} has no type annotation")
            sql_type = _SQL_TYPES.get(param.annotation)
            if sql_type is None:
                raise ValueError(
                    f"{name}: parameter {param.name!r} is {param.annotation!r}; "
                    f"expected one of {[t.__name__ for t in _SQL_TYPES]}"
                )
            default = None if param.default is inspect.Parameter.empty else _sql_literal(param.default)
            params.append((param.name, sql_type, default))

        def call(kwargs: dict[str, object]) -> pa.Table:
            result = fn(**kwargs)
            if not isinstance(result, pa.Table):
                raise TypeError(f"rpc {name} returned {type(result).__name__}, not a pyarrow Table")
            if result.schema.equals(returns):
                return result
            try:
                return result.select(returns.names).cast(returns)
            except (KeyError, pa.ArrowInvalid, pa.ArrowNotImplementedError) as exc:
                raise ValueError(f"rpc {name} returned {result.schema}, not {returns}") from exc

        with self._lock:
            self._core.add_rpc(schema, function, params, returns.serialize().to_pybytes(), call)
            self._added(schema, function, self._core.remove_rpc)
        return fn
