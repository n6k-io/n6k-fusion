from collections.abc import Callable, Sequence
from typing import Any, Literal, NamedTuple, overload

from n6k_fusion import _core
from n6k_fusion._arguments import Parameters
from n6k_fusion._backend import Backend, log_unserved
from n6k_fusion._cache import Source
from n6k_fusion._members import Rpc, Table
from n6k_fusion._rows import Rows
from n6k_fusion._rpc import AsyncSteps, Steps, is_async
from n6k_fusion.custom import Filter
from n6k_fusion.grants import Grants, Verbs, specs_of, split_name
from n6k_fusion.provider import Provider

InsertFn = Callable[[Rows], object]
UpdateFn = Callable[[Rows, list[str]], object]
DeleteFn = Callable[[Rows], object]
MergeFn = Callable[[Rows, Rows, list[str], Rows], object]
ScanFn = Callable[[list[str], list[Filter]], object]


class _Unopened(NamedTuple):
    """A table whose function is yet to tell its columns."""

    columns: Callable[[], _core.Schema]
    add_to: Callable[[_core.FunctionDatabase, _core.Schema], None]


class _PythonBackend(Backend):
    def __init__(self) -> None:
        super().__init__({})
        # What is served is not changed, but a copy served in its place.
        self.core = _core.FunctionDatabase()
        self.tables: dict[tuple[str, str], Table[Any]] = {}
        self.unopened: dict[tuple[str, str], _Unopened] = {}
        # Tables whose grants are only what their hooks allow.
        self.granted_by_default: set[tuple[str, str]] = set()

    def open(self) -> _core.Provider:
        while self.unopened:
            of, table = next(iter(self.unopened.items()))
            columns = table.columns()
            # Its function may have replaced or removed it.
            if self.unopened.get(of) is table:
                table.add_to(self.core, columns)
                del self.unopened[of]
        return _core.open_functions(self.core)

    def database(self) -> _core.Provider | None:
        return None if self.unopened else self.open()


class PythonDatabase(Provider):
    """Tables and RPCs made from Python functions. Attached clients are told of one added where it is served already, if
    its grants are for it. One that those do not fit is not added. Tables may be replaced and removed too, also by the
    function of an RPC.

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
        scan: Literal[False] = False,
        on_insert: InsertFn | None = None,
        on_update: UpdateFn | None = None,
        on_delete: DeleteFn | None = None,
        on_merge: MergeFn | None = None,
        grants: Verbs | None = None,
        comment: str | None = None,
        replace: bool = False,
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
        scan: Literal[False] = False,
        on_insert: InsertFn | None = None,
        on_update: UpdateFn | None = None,
        on_delete: DeleteFn | None = None,
        on_merge: MergeFn | None = None,
        grants: Verbs | None = None,
        comment: str | None = None,
        replace: bool = False,
    ) -> Callable[[Callable[[], R]], Table[R]]: ...

    @overload
    def table(
        self,
        name: str,
        fn: ScanFn,
        *,
        returns: Any,
        primary_keys: Sequence[str] = (),
        scan: Literal[True],
        on_insert: InsertFn | None = None,
        on_update: UpdateFn | None = None,
        on_delete: DeleteFn | None = None,
        on_merge: MergeFn | None = None,
        grants: Verbs | None = None,
        comment: str | None = None,
        replace: bool = False,
    ) -> Table[Any]: ...

    @overload
    def table(
        self,
        name: str,
        fn: None = None,
        *,
        returns: Any,
        primary_keys: Sequence[str] = (),
        scan: Literal[True],
        on_insert: InsertFn | None = None,
        on_update: UpdateFn | None = None,
        on_delete: DeleteFn | None = None,
        on_merge: MergeFn | None = None,
        grants: Verbs | None = None,
        comment: str | None = None,
        replace: bool = False,
    ) -> Callable[[ScanFn], Table[Any]]: ...

    def table(
        self,
        name: str,
        fn: Callable[..., Any] | None = None,
        *,
        returns: Any = None,
        primary_keys: Sequence[str] = (),
        cache: bool = True,
        scan: bool = False,
        on_insert: InsertFn | None = None,
        on_update: UpdateFn | None = None,
        on_delete: DeleteFn | None = None,
        on_merge: MergeFn | None = None,
        grants: Verbs | None = None,
        comment: str | None = None,
        replace: bool = False,
    ) -> Any:
        """``fn`` is called when the table is first read, and its rows kept for all clients until a write hook has been
        called, or ``clear()`` is. They are in no client's memory limit, nor in the server's. ``fn`` cannot ask for the
        ``context()`` or the ``session()``.

        With ``cache=False`` it is called for each scan of the table, so twice by a query that joins it to itself. So it is
        if it returns a reader, which is read only as far as the client's memory goes.

        With ``scan=True`` it is ``fn(columns, filters)``, called for each scan as ``CustomProvider.scan`` is: it returns
        ``columns`` only, and may use ``filters`` to read less. It may be async. It needs ``returns``, and is never
        cached; a table cannot be derived from it, nor is it called through its ``Table``.

        ``fn`` where it is not cached, and the write hooks, see ``context()`` and ``session()``. A hook may be async; what
        is async runs on the event loop of a server that serves it.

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
        that leaves a column out cannot have one, since a hook may fill the column in.

        Clients see ``comment``.

        With ``replace``, a table of that name may be there, and this takes its place, with other columns or the same.
        Attached clients are told once. If anything is wrong with the new one, the old one stays. Without ``grants``, it
        keeps those that were given for it. Tables derived from the old one are then of the new one, and their functions are
        called again when next needed; their own columns stay as they are. A ``Table`` given for the old one is of the
        new one too."""

        def add(fn: Callable[..., Any]) -> Table[Any]:
            return self._add_table(
                name,
                fn,
                returns=returns,
                primary_keys=primary_keys,
                cache=cache,
                scan=scan,
                on_insert=on_insert,
                on_update=on_update,
                on_delete=on_delete,
                on_merge=on_merge,
                grants=grants,
                comment=comment,
                replace=replace,
            )

        return add if fn is None else add(fn)

    def _add_table(
        self,
        name: str,
        fn: Callable[..., Any],
        *,
        returns: Any,
        primary_keys: Sequence[str],
        cache: bool,
        grants: Verbs | None,
        scan: bool = False,
        on_insert: InsertFn | None = None,
        on_update: UpdateFn | None = None,
        on_delete: DeleteFn | None = None,
        on_merge: MergeFn | None = None,
        comment: str | None = None,
        parent: Table[Any] | None = None,
        replace: bool,
    ) -> Table[Any]:
        backend = self._backend
        key = schema, table = split_name(name)
        of = f"{schema}.{table}"
        if scan and returns is None:
            raise ValueError(f"{of}: scan=True needs returns")
        if scan and not cache:
            raise ValueError(f"{of}: scan=True is never cached: leave cache out")
        hooks = {"insert": on_insert, "update": on_update, "delete": on_delete}
        there = {"select": True, **{verb: True for verb, hook in hooks.items() if hook is not None}}
        for verb, rows in (grants or {}).items():
            if verb not in there and rows is not False:
                why = f"there is no on_{verb}" if verb in hooks else "it is a table"
                raise ValueError(f"{of}: {verb} is granted, but {why}")

        with backend.locked_after_opening():
            before = backend.tables.get(key)
            if before is not None and not replace:
                raise ValueError(f"{of} is already registered")
            if parent is not None:
                self._check_parent(parent, key)
            if (
                scan
                and before is not None
                and (
                    derived := [
                        f"{t.schema}.{t.name}" for t in backend.tables.values() if t._source.parent is before._source
                    ]
                )
            ):
                raise ValueError(f"{of}: scan=True, but {', '.join(derived)} is derived from it")
            source = Source(
                of, fn, returns, keep=cache and not scan, parent=None if parent is None else parent._source, scans=scan
            )
            made = before or Table(self, schema, table, source, self._add_table)

            def clearing(hook: Callable[..., object] | None) -> Callable[..., None] | None:
                if hook is None:
                    return None

                def call(*changes: Any) -> None:
                    try:
                        backend.await_on_server_loop(hook(*changes))
                    finally:
                        # One that raises may have saved some rows.
                        made.clear()

                return call

            def columns() -> _core.Schema:
                try:
                    told = source.schema()
                except Exception as exc:
                    why = str(exc) if isinstance(exc, (TypeError, ValueError)) else f"{type(exc).__name__}: {exc}"
                    raise ValueError(why if why.startswith(f"{of}: ") else f"{of}: {why}") from exc
                if missing := [k for k in primary_keys if k not in told.names]:
                    raise ValueError(f"{name}: primary keys {missing} are not columns of {told.names}")
                return told

            def add_to(core: _core.FunctionDatabase, columns: _core.Schema) -> None:
                written = map(clearing, (on_insert, on_update, on_delete, on_merge))
                if scan:

                    def rows(columns: list[str], filters: list[Filter]) -> Any:
                        return backend.await_on_server_loop(fn(columns, filters))

                    core.add_table(
                        schema, table, columns, list(primary_keys), rows, *written, scans=True, comment=comment
                    )
                else:
                    core.add_table(schema, table, columns, list(primary_keys), source.rows, *written, comment=comment)

            is_opened = returns is not None or backend.provided.database() is not None
            # It may call the host's function, which may change the database: before that is copied.
            told = columns() if is_opened else None
            core = backend.core.copy()
            if before is not None:
                core.remove_table(schema, table)
            if told is not None:
                add_to(core, told)
            database = _core.open_functions(core) if is_opened else None
            is_default = grants is None and (before is None or key in backend.granted_by_default)
            specs = specs_of({of: there if grants is None else grants})
            if before is None:
                backend.provided.add_grants(specs, database, of)
            else:
                given = None if grants is None and not is_default else specs
                is_rpc_too = core.has_rpc(schema, table)
                log_unserved(backend.provided.replace_table(schema, table, given, is_rpc_too, database, of), [])

            backend.core = core
            backend.tables[key] = made
            backend.unopened.pop(key, None)
            if not is_opened:
                backend.unopened[key] = _Unopened(columns, add_to)
            (backend.granted_by_default.add if is_default else backend.granted_by_default.discard)(key)
            replaced, made._source = made._source, source
            if replaced is not source:
                replaced.detach_from_parent()
                source.take_children_of(replaced)
            source.attach_to_parent()
        return made

    def _check_parent(self, parent: Table[Any], key: tuple[str, str]) -> None:
        if self._backend.tables.get((parent.schema, parent.name)) is not parent:
            raise ValueError(f"{parent.schema}.{parent.name} has been removed")
        before = self._backend.tables.get(key)
        source: Source | None = parent._source
        while source is not None:
            if before is not None and source is before._source:
                raise ValueError(f"{'.'.join(key)} would be derived from itself")
            source = source.parent

    def remove_table(self, name: str) -> None:
        """Attached clients are told. The grants given for it go with it, but not those of a server (``Server.add``), which
        hold again for another table of its name. ``ValueError`` if a table is derived from it. A view that reads it is
        logged and stays listed: what reads it fails with that, until there is another."""
        backend = self._backend
        key = schema, table = split_name(name)
        of = f"{schema}.{table}"
        with backend.locked_after_opening():
            if (removed := backend.tables.get(key)) is None:
                raise ValueError(f"{of} is not a table")
            source = removed._source
            if derived := [f"{t.schema}.{t.name}" for t in backend.tables.values() if t._source.parent is source]:
                raise ValueError(f"{of}: {', '.join(derived)} is derived from it")
            core = backend.core.copy()
            core.remove_table(schema, table)
            database = None if backend.provided.database() is None else _core.open_functions(core)
            is_rpc_too = core.has_rpc(schema, table)
            log_unserved(backend.provided.replace_table(schema, table, [], is_rpc_too, database, None), [])
            backend.core = core
            del backend.tables[key]
            backend.unopened.pop(key, None)
            backend.granted_by_default.discard(key)
            source.detach_from_parent()

    def set_grants(self, grants: Grants) -> None:
        with self._backend.locked_after_opening():
            super().set_grants(grants)
            self._backend.granted_by_default.clear()

    @overload
    def rpc[**P, R](
        self, name: str, fn: Callable[P, R], *, returns: Any, grants: Verbs | None = None, comment: str | None = None
    ) -> Rpc[P, R]: ...

    @overload
    def rpc[**P, R](
        self, name: str, fn: None = None, *, returns: Any, grants: Verbs | None = None, comment: str | None = None
    ) -> Callable[[Callable[P, R]], Rpc[P, R]]: ...

    def rpc(
        self,
        name: str,
        fn: Callable[..., Any] | None = None,
        *,
        returns: Any,
        grants: Verbs | None = None,
        comment: str | None = None,
    ) -> Any:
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

        Clients see ``comment``. Without ``fn``, a decorator."""
        if fn is None:
            return lambda f: self.rpc(name, f, returns=returns, grants=grants, comment=comment)
        if isinstance(fn, Rpc):
            fn = fn.function
        backend = self._backend
        schema, function = split_name(name)
        params = Parameters(name, fn)

        def call(sent: dict[str, object]) -> Steps | AsyncSteps:
            values, what = params.convert(sent), f"rpc {schema}.{function}"
            return AsyncSteps(backend.running_loop(), fn, values, what) if is_async(fn) else Steps(fn, values, what)

        with backend.locked_after_opening():
            core = backend.core.copy()
            core.add_rpc(schema, function, params.listed, _core.Schema(returns), call, comment)
            of = f"{schema}.{function}"
            specs = specs_of({of: {"call": True} if grants is None else grants})
            backend.provided.add_grants(specs, _core.open_functions(core), of)
            backend.core = core
        return Rpc(self, schema, function, fn, params)
