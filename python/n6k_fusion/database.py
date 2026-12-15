import inspect
from collections.abc import Callable, Sequence
from typing import Any, overload

import pyarrow as pa

from n6k_fusion._core import FunctionDatabase

_SQL_TYPES: dict[object, str] = {bool: "BOOLEAN", int: "BIGINT", float: "DOUBLE", str: "VARCHAR"}

TableFn = Callable[[], pa.Table]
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


def _split(name: str) -> tuple[str, str]:
    """``schema.name``, or ``name`` in ``main``."""
    parts = name.split(".")
    if len(parts) == 1:
        return "main", parts[0]
    if len(parts) == 2 and all(parts):
        return parts[0], parts[1]
    raise ValueError(f"{name!r} is not 'name' or 'schema.name'")


Grants = dict[str, dict[str, bool | str]]


def _grant_specs(grants: Grants) -> list[tuple[str, str, str, str | None]]:
    """``{"schema.table": {verb: True | "filter"}}`` as ``(schema, table, verb, filter or None)``."""
    specs = []
    for name, verbs in grants.items():
        schema, table = _split(name)
        for verb, rows in verbs.items():
            if rows is True:
                specs.append((schema, table, verb, None))
            elif isinstance(rows, str):
                specs.append((schema, table, verb, rows))
            elif rows is not False:
                raise ValueError(f"{name}: {verb} must be True, False or a filter string, not {rows!r}")
    return specs


Filter = tuple[str, str, object]


class Database:
    """What a client attaches: tables and RPCs made from Python functions (``table``, ``rpc``),
    or, in a subclass that overrides ``tables`` and ``scan`` (and optionally ``insert``),
    tables it computes itself.

    ``grants`` (``{"schema.table": {verb: True | False | "filter"}}``) limits a client to the
    listed tables and verbs; a filter is a SQL expression over the table's columns. ``select``
    reaches only the rows it keeps, ``insert`` refuses rows it does not keep. Without ``grants``,
    every table and verb is reachable."""

    def __init__(self, grants: Grants | None = None) -> None:
        self._core = FunctionDatabase()
        self._grants = grants

    def tables(self) -> dict[str, pa.Schema]:
        """``{"schema.table": schema}``; read once, when the database is added to a server."""
        raise NotImplementedError

    def scan(self, table: str, columns: list[str], filters: list[Filter]) -> pa.Table:
        """``table``'s rows, ``columns`` only. ``filters`` (``(column, op, value)``) may be used to
        read less; every row returned is filtered again, so ignoring them is correct. May be async."""
        raise NotImplementedError

    def insert(self, table: str, rows: pa.Table) -> None:
        """Rows a transaction inserted, at COMMIT; raising fails the commit. May be async.
        Without an override, the database is read-only."""
        raise NotImplementedError

    def _computes_tables(self) -> bool:
        return type(self).scan is not Database.scan

    def _takes_inserts(self) -> bool:
        return type(self).insert is not Database.insert

    def _refuse_if_computed(self) -> None:
        if self._computes_tables():
            raise TypeError(f"{type(self).__name__} overrides scan, so it cannot also hold function tables or rpcs")

    @overload
    def table(
        self,
        name: str,
        fn: TableFn,
        *,
        primary_keys: Sequence[str] = (),
        arrow_schema: pa.Schema | None = None,
        on_insert: Callable[[pa.Table], object] | None = None,
    ) -> TableFn: ...

    @overload
    def table(
        self,
        name: str,
        fn: None = None,
        *,
        primary_keys: Sequence[str] = (),
        arrow_schema: pa.Schema | None = None,
        on_insert: Callable[[pa.Table], object] | None = None,
    ) -> Callable[[TableFn], TableFn]: ...

    def table(
        self,
        name: str,
        fn: TableFn | None = None,
        *,
        primary_keys: Sequence[str] = (),
        arrow_schema: pa.Schema | None = None,
        on_insert: Callable[[pa.Table], object] | None = None,
    ) -> Any:
        """``fn`` is called for every query that reads the table. Without ``arrow_schema``,
        it is also called once here to learn the schema. Without ``fn``, a decorator.

        ``on_insert`` is called at COMMIT, once per INSERT statement the transaction ran, with
        that statement's rows in the table's schema; columns the INSERT left out are null.
        Raising fails the commit."""
        self._refuse_if_computed()
        if fn is None:
            return lambda f: self.table(
                name, f, primary_keys=primary_keys, arrow_schema=arrow_schema, on_insert=on_insert
            )
        schema, table = _split(name)
        resolved = arrow_schema if arrow_schema is not None else fn().schema
        if missing := [k for k in primary_keys if k not in resolved.names]:
            raise ValueError(f"{name}: primary keys {missing} are not columns of {resolved.names}")
        insert = None if on_insert is None else (lambda rows: on_insert(pa.table(rows)))
        self._core.add_table(schema, table, resolved.serialize().to_pybytes(), list(primary_keys), fn, insert)
        return fn

    @overload
    def rpc(self, name: str, fn: RpcFn, *, returns: pa.Schema) -> RpcFn: ...

    @overload
    def rpc(self, name: str, fn: None = None, *, returns: pa.Schema) -> Callable[[RpcFn], RpcFn]: ...

    def rpc(self, name: str, fn: RpcFn | None = None, *, returns: pa.Schema) -> Any:
        """``fn``'s parameters, each annotated ``int``, ``float``, ``str`` or ``bool``, are the SQL
        arguments; a Python default makes one optional. It must return a table of ``returns``.
        Without ``fn``, a decorator."""
        self._refuse_if_computed()
        if fn is None:
            return lambda f: self.rpc(name, f, returns=returns)
        schema, function = _split(name)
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

        self._core.add_rpc(schema, function, params, returns.serialize().to_pybytes(), call)
        return fn
