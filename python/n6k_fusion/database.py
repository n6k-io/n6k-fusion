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
InsertFn = Callable[[pa.Table], object]
UpdateFn = Callable[[pa.Table, list[str]], object]
DeleteFn = Callable[[pa.Table], object]
MergeFn = Callable[[pa.Table, pa.Table, list[str], pa.Table], object]


class Database:
    """What a client attaches: tables and RPCs made from Python functions (``table``, ``rpc``),
    or, in a subclass that overrides ``tables`` and ``scan`` (and optionally ``primary_keys``,
    ``insert``, ``update``, ``delete``), tables it computes itself.

    It has no transactions: a client's transaction may write to it once, and then write nothing else.

    ``grants`` (``{"schema.table": {verb: True | False | "filter"}}``) limits a client to the
    listed tables and verbs; a filter is a SQL expression over the table's columns. ``select``,
    ``update`` and ``delete`` reach only the rows it keeps; ``insert`` and ``update`` refuse new
    rows it does not keep. ``update`` and ``delete`` need ``select`` granted too, and reach only
    the rows its filter keeps as well. Without ``grants``, every table and verb is reachable.
    ``grants`` do not limit RPCs: any client can call them all."""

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

    def primary_keys(self) -> dict[str, list[str]]:
        """``{"schema.table": [column, ...]}``; UPDATE and DELETE address rows by them."""
        return {}

    def insert(self, table: str, rows: pa.Table) -> None:
        """Rows a transaction inserted, at COMMIT; raising fails the commit. May be async.
        Called for an INSERT of no rows too; ``update`` and ``delete`` are not called for none.
        Not overridden: the database takes no inserts. Likewise ``update`` and ``delete``."""
        raise NotImplementedError

    def update(self, table: str, rows: pa.Table, columns: list[str]) -> None:
        """An UPDATE, at COMMIT: ``rows`` holds the primary key, then the ``columns`` it set, new values."""
        raise NotImplementedError

    def delete(self, table: str, keys: pa.Table) -> None:
        """A DELETE, at COMMIT: the primary keys of the rows it deleted."""
        raise NotImplementedError

    def merge(
        self, table: str, inserts: pa.Table, updates: pa.Table, columns: list[str], deletes: pa.Table
    ) -> None:
        """One statement that changes rows in more than one way (``MERGE``, ``ON CONFLICT DO UPDATE``), at COMMIT:
        ``inserts`` is what ``insert`` is given, ``updates`` and ``columns`` what ``update`` is, and ``deletes`` what
        ``delete`` is. Any may hold no rows. Raising fails the commit, and must leave nothing changed."""
        raise NotImplementedError

    def _computes_tables(self) -> bool:
        return type(self).scan is not Database.scan

    def _overrides(self, method: str) -> bool:
        return getattr(type(self), method) is not getattr(Database, method)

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
        """``fn`` is called for each scan of the table, so twice by a query that joins it to itself.
        Without ``arrow_schema``, it is also called once here to learn the schema. Without ``fn``, a decorator.

        A transaction writes once to a database of Python tables. The write hook is called at
        COMMIT; raising fails the commit. ``on_insert(rows)`` gets the rows in the table's schema, columns the
        INSERT left out null; it is called for an INSERT of no rows too. ``on_update(rows, columns)`` gets the primary key, then the
        ``columns`` the UPDATE set, with their new values. ``on_delete(keys)`` gets the primary
        keys. UPDATE and DELETE need ``primary_keys``. ``on_merge(inserts, updates, columns, deletes)`` is called
        instead for a statement that changes rows in more than one way, as ``Database.merge`` says.

        ``RETURNING`` answers with the rows the hook will be given, before it is: store them as they are. An INSERT
        that leaves a column out cannot have one, since a hook may fill the column in."""
        self._refuse_if_computed()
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
        schema, table = _split(name)
        resolved = arrow_schema if arrow_schema is not None else fn().schema
        if missing := [k for k in primary_keys if k not in resolved.names]:
            raise ValueError(f"{name}: primary keys {missing} are not columns of {resolved.names}")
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
