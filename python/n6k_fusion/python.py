from collections.abc import Callable, Sequence
from typing import Any, overload

from n6k_fusion import _core
from n6k_fusion._arguments import Parameters
from n6k_fusion._backend import Backend
from n6k_fusion._cache import Source
from n6k_fusion._members import Rpc, Table
from n6k_fusion._rows import Rows
from n6k_fusion._rpc import AsyncSteps, Steps, is_async
from n6k_fusion.grants import Verbs, specs_of, split_name
from n6k_fusion.provider import Provider

InsertFn = Callable[[Rows], object]
UpdateFn = Callable[[Rows, list[str]], object]
DeleteFn = Callable[[Rows], object]
MergeFn = Callable[[Rows, Rows, list[str], Rows], object]


class _PythonBackend(Backend):
    def __init__(self) -> None:
        super().__init__({})
        self.core = _core.FunctionDatabase()
        self.tables: set[tuple[str, str]] = set()
        # Adds each table whose function is yet to tell its columns.
        self.pending: list[Callable[[], None]] = []

    def open(self) -> _core.Database:
        while self.pending:
            self.pending[0]()
            del self.pending[0]
        return _core.open_functions(self.core)

    def database(self) -> _core.Database | None:
        return None if self.pending else self.open()

    def grant_or_remove(self, schema: str, name: str, verbs: Verbs, remove: Callable[[str, str], None]) -> None:
        of = f"{schema}.{name}"
        try:
            self.provided.add_grants(specs_of({of: verbs}), _core.open_functions(self.core), of)
        except ValueError:
            remove(schema, name)
            raise


class PythonDatabase(Provider):
    """Tables and RPCs made from Python functions. Attached clients are told of one added where it is served already, if
    the grants of the server, where it has any, are for it. One that those do not fit is not added.

    A function returns a dict of columns, each a list or a numpy array, or an Arrow table of any library (pyarrow, Polars,
    …). ``returns`` says what the columns are: ``{"id": int, "price": "DECIMAL(18,2)"}``, or an Arrow schema. A type is
    ``bool``, ``int``, ``float``, ``str``, ``bytes``, ``date``, ``time``, ``datetime`` (without a timezone), ``Decimal``
    (``DECIMAL(38,9)``), a ``list`` of one, or the name of a SQL type. Any column may hold ``None``. Columns are found by
    name, and others left out. A value that does not fit its column exactly is an error.

    ``grants`` are those of the one table or RPC, ``{verb: ...}``. Without, every client reaches all of it: each verb it
    has a hook for, or ``call``.

    It has no transactions: a client's transaction may write to it once, and then write nothing else."""

    _backend: _PythonBackend

    def __init__(self) -> None:
        super().__init__(_PythonBackend())

    @overload
    def table[R](
        self,
        name: str,
        fn: Callable[[], R],
        *,
        returns: Any = None,
        primary_keys: Sequence[str] = (),
        cache: bool = True,
        on_insert: InsertFn | None = None,
        on_update: UpdateFn | None = None,
        on_delete: DeleteFn | None = None,
        on_merge: MergeFn | None = None,
        grants: Verbs | None = None,
    ) -> Table[R]: ...

    @overload
    def table[R](
        self,
        name: str,
        fn: None = None,
        *,
        returns: Any = None,
        primary_keys: Sequence[str] = (),
        cache: bool = True,
        on_insert: InsertFn | None = None,
        on_update: UpdateFn | None = None,
        on_delete: DeleteFn | None = None,
        on_merge: MergeFn | None = None,
        grants: Verbs | None = None,
    ) -> Callable[[Callable[[], R]], Table[R]]: ...

    def table(
        self,
        name: str,
        fn: Callable[[], Any] | None = None,
        *,
        returns: Any = None,
        primary_keys: Sequence[str] = (),
        cache: bool = True,
        on_insert: InsertFn | None = None,
        on_update: UpdateFn | None = None,
        on_delete: DeleteFn | None = None,
        on_merge: MergeFn | None = None,
        grants: Verbs | None = None,
    ) -> Any:
        """``fn`` is called when the table is first read, and its rows kept for all clients until a write hook has been
        called, or ``clear()`` is. They are in no client's memory limit, nor in the server's. ``fn`` cannot ask for the
        ``context()`` or the ``session()``.

        With ``cache=False`` it is called for each scan of the table, so twice by a query that joins it to itself. So it is
        if it returns a reader, which is read only as far as the client's memory goes.

        Without ``returns``, ``fn`` tells the columns: it is first called when a server opens this, or here if one has.
        What is wrong with them is then an error there (``Server.wait_until_open``). Without ``fn``, a decorator.
        Text of any Arrow type, dictionaries too, is served as ``VARCHAR``, and hooks get it as ``str``.

        A transaction writes once to a database of Python tables. The write hook is called at
        COMMIT; raising fails the commit. ``on_insert(rows)`` gets the rows in the table's schema, columns the
        INSERT left out null; it is called for an INSERT of no rows too. ``on_update(rows, columns)`` gets the primary key, then the
        ``columns`` the UPDATE set, with their new values. ``on_delete(keys)`` gets the primary
        keys. UPDATE and DELETE need ``primary_keys``. ``on_merge(inserts, updates, columns, deletes)`` is called
        instead for a statement that changes rows in more than one way, as ``CustomProvider.merge`` says.

        ``RETURNING`` answers with the rows the hook will be given, before it is: store them as they are. An INSERT
        that leaves a column out cannot have one, since a hook may fill the column in."""

        def add(fn: Callable[[], Any]) -> Table[Any]:
            return self._add_table(
                name,
                fn,
                returns=returns,
                primary_keys=primary_keys,
                cache=cache,
                on_insert=on_insert,
                on_update=on_update,
                on_delete=on_delete,
                on_merge=on_merge,
                grants=grants,
            )

        return add if fn is None else add(fn)

    def _add_table(
        self,
        name: str,
        fn: Callable[[], Any],
        *,
        returns: Any,
        primary_keys: Sequence[str],
        cache: bool,
        grants: Verbs | None,
        on_insert: InsertFn | None = None,
        on_update: UpdateFn | None = None,
        on_delete: DeleteFn | None = None,
        on_merge: MergeFn | None = None,
        parent: Source | None = None,
    ) -> Table[Any]:
        backend = self._backend
        schema, table = split_name(name)
        source = Source(f"{schema}.{table}", fn, returns, keep=cache, parent=parent)
        hooks = {"insert": on_insert, "update": on_update, "delete": on_delete}
        there = {"select": True, **{verb: True for verb, hook in hooks.items() if hook is not None}}
        for verb, rows in (grants or {}).items():
            if verb not in there and rows is not False:
                why = f"there is no on_{verb}" if verb in hooks else "it is a table"
                raise ValueError(f"{schema}.{table}: {verb} is granted, but {why}")

        def clearing(hook: Callable[..., object] | None) -> Callable[..., None] | None:
            if hook is None:
                return None

            def call(*changes: Any) -> None:
                try:
                    hook(*changes)
                finally:
                    # One that raises may have saved some rows.
                    source.clear()

            return call

        verbs = there if grants is None else grants

        def tell() -> None:
            try:
                columns = source.schema()
            except Exception as exc:
                why = str(exc) if isinstance(exc, (TypeError, ValueError)) else f"{type(exc).__name__}: {exc}"
                what = f"{schema}.{table}: "
                raise ValueError(why if why.startswith(what) else what + why) from exc
            if missing := [k for k in primary_keys if k not in columns.names]:
                raise ValueError(f"{name}: primary keys {missing} are not columns of {columns.names}")
            written = map(clearing, (on_insert, on_update, on_delete, on_merge))
            backend.core.add_table(schema, table, columns, list(primary_keys), source.rows, *written)

        def remove(schema: str, table: str) -> None:
            backend.core.remove_table(schema, table)
            backend.tables.discard((schema, table))

        with backend.locked_after_opening():
            if (schema, table) in backend.tables:
                raise ValueError(f"{schema}.{table} is already registered")
            if returns is None and backend.provided.database() is None:
                of = f"{schema}.{table}"
                backend.provided.add_grants(specs_of({of: verbs}), None, of)
                backend.pending.append(tell)
                backend.tables.add((schema, table))
            else:
                tell()
                backend.tables.add((schema, table))
                backend.grant_or_remove(schema, table, verbs, remove)
            source.attach_to_parent()
        return Table(self, schema, table, source, self._add_table)

    @overload
    def rpc[**P, R](self, name: str, fn: Callable[P, R], *, returns: Any, grants: Verbs | None = None) -> Rpc[P, R]: ...

    @overload
    def rpc[**P, R](
        self, name: str, fn: None = None, *, returns: Any, grants: Verbs | None = None
    ) -> Callable[[Callable[P, R]], Rpc[P, R]]: ...

    def rpc(self, name: str, fn: Callable[..., Any] | None = None, *, returns: Any, grants: Verbs | None = None) -> Any:
        """``fn``'s parameters are the SQL arguments; a Python default makes one optional. Each is annotated ``bool``,
        ``int``, ``float``, ``str``, ``date``, ``time``, ``datetime`` (without an offset) or ``UUID``, or a ``list`` of one
        of those. Only one annotated ``T | None`` too, or whose default is ``None``, takes ``NULL``. One annotated ``Any``
        takes what the client sends, as it comes: dates, times, UUIDs and lists as text. A value of another type is
        refused before ``fn`` is called.

        It returns rows as a table's function does, or yields them any number of times, each sent to the client once it
        is there. The next is asked for as the client takes what there is. A generator is closed when the client stops
        it, or leaves. ``fn`` may be async, in either form: it then runs on the event loop of a server that serves it, in
        one task to its end. One that is not holds a thread at each step, of 512 for all that blocks, and a step cannot
        be interrupted: let one that waits long, or has no end, be async.

        Without ``fn``, a decorator."""
        if fn is None:
            return lambda f: self.rpc(name, f, returns=returns, grants=grants)
        if isinstance(fn, Rpc):
            fn = fn.function
        backend = self._backend
        schema, function = split_name(name)
        params = Parameters(name, fn)

        def call(sent: dict[str, object]) -> Steps | AsyncSteps:
            values, what = params.convert(sent), f"rpc {schema}.{function}"
            return AsyncSteps(backend.running_loop(), fn, values, what) if is_async(fn) else Steps(fn, values, what)

        with backend.locked_after_opening():
            backend.core.add_rpc(schema, function, params.listed, _core.Schema(returns), call)
            backend.grant_or_remove(
                schema, function, {"call": True} if grants is None else grants, backend.core.remove_rpc
            )
        return Rpc(self, schema, function, fn, params)
