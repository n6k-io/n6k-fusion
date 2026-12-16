from collections.abc import Callable, Sequence
from typing import Any, overload

import pyarrow as pa

from n6k_fusion import _core
from n6k_fusion._arguments import Parameters
from n6k_fusion._rpc import AsyncSteps, Steps, is_async
from n6k_fusion.grants import Verbs, specs_of, split_name
from n6k_fusion.provider import Provider

TableFn = Callable[[], pa.Table | pa.RecordBatchReader]
RpcFn = Callable[..., Any]
InsertFn = Callable[[pa.Table], object]
UpdateFn = Callable[[pa.Table, list[str]], object]
DeleteFn = Callable[[pa.Table], object]
MergeFn = Callable[[pa.Table, pa.Table, list[str], pa.Table], object]


class Functions(Provider):
    """Tables and RPCs made from Python functions. Attached clients are told of one added where it is served already, if
    the grants of the server, where it has any, are for it. One that those do not fit is not added.

    ``grants`` are those of the one table or RPC, ``{verb: ...}``. Without, every client reaches all of it: each verb it
    has a hook for, or ``call``.

    It has no transactions: a client's transaction may write to it once, and then write nothing else."""

    def __init__(self) -> None:
        super().__init__({})
        self._core = _core.FunctionDatabase()

    def _open(self) -> _core.Database:
        return _core.open_functions(self._core)

    def _current(self) -> _core.Database:
        return self._open()

    def _added(self, schema: str, name: str, verbs: Verbs, remove: Callable[[str, str], None]) -> None:
        before = self._grants
        try:
            self._grants = [*before, *specs_of({f"{schema}.{name}": verbs})]
            self._replace(self._open(), added=f"{schema}.{name}")
        except ValueError:
            self._grants = before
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
        grants: Verbs | None = None,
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
        grants: Verbs | None = None,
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
        grants: Verbs | None = None,
    ) -> Any:
        """``fn`` is called for each scan of the table, so twice by a query that joins it to itself. It returns a
        table, or a reader, which is read only as far as the client's memory goes.
        Without ``arrow_schema``, it is also called once here to learn the schema. Without ``fn``, a decorator.
        Text of any Arrow type, dictionaries too, is served as ``VARCHAR``, and hooks get it as ``string``.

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
                grants=grants,
            )
        schema, table = split_name(name)
        resolved = arrow_schema if arrow_schema is not None else fn().schema
        if missing := [k for k in primary_keys if k not in resolved.names]:
            raise ValueError(f"{name}: primary keys {missing} are not columns of {resolved.names}")
        hooks = {"insert": on_insert, "update": on_update, "delete": on_delete}
        there = {"select": True, **{verb: True for verb, hook in hooks.items() if hook is not None}}
        for verb, rows in (grants or {}).items():
            if verb in hooks and verb not in there and rows is not False:
                raise ValueError(f"{name}: {verb} is granted, but there is no on_{verb}")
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
            self._added(schema, table, there if grants is None else grants, self._core.remove_table)
        return fn

    @overload
    def rpc(self, name: str, fn: RpcFn, *, returns: pa.Schema, grants: Verbs | None = None) -> RpcFn: ...

    @overload
    def rpc(
        self, name: str, fn: None = None, *, returns: pa.Schema, grants: Verbs | None = None
    ) -> Callable[[RpcFn], RpcFn]: ...

    def rpc(self, name: str, fn: RpcFn | None = None, *, returns: pa.Schema, grants: Verbs | None = None) -> Any:
        """``fn``'s parameters are the SQL arguments; a Python default makes one optional. Each is annotated ``bool``,
        ``int``, ``float``, ``str``, ``date``, ``time``, ``datetime`` (without an offset) or ``UUID``, or a ``list`` of one
        of those. Only one annotated ``T | None`` too, or whose default is ``None``, takes ``NULL``. One annotated ``Any``
        takes what the client sends, as it comes: dates, times, UUIDs and lists as text. A value of another type is
        refused before ``fn`` is called.

        It returns a table or a record batch of ``returns``, or yields any number of them, each sent to the client once it
        is there. The next is asked for as the client takes what there is. A generator is closed when the client stops
        it, or leaves. ``fn`` may be async, in either form: it then runs on the event loop of a server that serves it, in
        one task to its end. One that is not holds a thread at each step, of 512 for all that blocks, and a step cannot
        be interrupted: let one that waits long, or has no end, be async.

        Without ``fn``, a decorator."""
        if fn is None:
            return lambda f: self.rpc(name, f, returns=returns, grants=grants)
        schema, function = split_name(name)
        params = Parameters(name, fn)

        def checked(rows: object) -> pa.Table:
            if isinstance(rows, pa.RecordBatch):
                rows = pa.Table.from_batches([rows])
            if not isinstance(rows, pa.Table):
                raise TypeError(f"rpc {name} returned {type(rows).__name__}, not a pyarrow Table")
            if rows.schema.equals(returns):
                return rows
            try:
                return rows.select(returns.names).cast(returns)
            except (KeyError, pa.ArrowInvalid, pa.ArrowNotImplementedError) as exc:
                raise ValueError(f"rpc {name} returned {rows.schema}, not {returns}") from exc

        def call(sent: dict[str, object]) -> Steps | AsyncSteps:
            values = params.values(sent)
            return AsyncSteps(self._loop(), fn, values, checked) if is_async(fn) else Steps(fn, values, checked)

        with self._lock:
            self._core.add_rpc(schema, function, params.listed, returns.serialize().to_pybytes(), call)
            self._added(schema, function, {"call": True} if grants is None else grants, self._core.remove_rpc)
        return fn
