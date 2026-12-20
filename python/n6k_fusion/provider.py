from collections.abc import Callable
from typing import NamedTuple

from n6k_fusion._backend import Backend, log_unserved
from n6k_fusion._members import View
from n6k_fusion.grants import Grants, Verbs, specs_of, split_name

ViewFn = Callable[[], str]


class Description(NamedTuple):
    """What a provider has, by ``schema.name``."""

    tables: dict[str, dict[str, str]]
    """The SQL type of each column."""
    views: dict[str, dict[str, str]]
    rpcs: dict[str, list[str]]
    """The names of the parameters."""


class Provider:
    """What ``Server.add`` serves: ``Postgres``, ``Files``, ``PythonDatabase``, a ``CustomProvider`` of your own, or what
    another server serves (``Server.provider``). One may be added to several servers, or to one under several names.

    Its grants (``{"schema.name": {verb: True | False | "filter"}}``) are all that a client reaches: ``select``,
    ``insert``, ``update`` and ``delete`` of a table, and ``call`` of an RPC, which takes no filter. ``"*"`` is for every
    table and RPC that has no entry of its own.

    A filter is a SQL expression over the table's columns. ``select``, ``update`` and ``delete`` reach only the rows it
    keeps; ``insert`` and ``update`` refuse new rows it does not keep. An ``update`` may have one for each,
    ``{"using": "filter", "check": "filter"}``: the rows it reaches, and what they must be afterwards. Without
    ``check``, ``using`` is for both; without ``using``, it reaches every row. An ``insert`` may be
    ``{"check": "filter"}``. ``update`` and ``delete`` need ``select`` granted too, and reach only the rows its filter
    keeps as well. What they name must exist when a server opens it, and be able to do what is granted,
    and their filters fit it."""

    def __init__(self, backend: Backend) -> None:
        self._backend = backend

    def fail(self, exc: BaseException) -> None:
        """Refuses every client's statements on this with what went wrong, wherever it is served."""
        self._backend.fail(exc)

    def view(self, name: str, *, grants: Verbs | None = None) -> Callable[[ViewFn], View]:
        """A decorator of a function that gives the SQL of a view: one ``SELECT``, as DataFusion reads it, over the tables
        of this and the views before it, as ``schema.name`` or, in ``main``, ``name``. It is called once, here. A view is
        read only, and its columns are those of its ``SELECT``.

        ``grants`` is ``{"select": True | "filter"}``, over the view's columns. Without, every client reads all of it.

        A view reads its tables as the owner: what they are granted is not asked, and **their filters do not apply**. One
        over a table that each client sees its own rows of shows all of them, unless it has a filter too. But what
        another server serves (``Server.provider``) shows here only what that server grants.

        Where it is served already, attached clients are told. SQL or a grant that does not fit fails here; where it is
        not yet served, when a server opens it (``Server.wait_until_open``). Of a ``PythonDatabase`` here too, unless a
        table's columns are not known yet."""

        def add(fn: ViewFn) -> View:
            self._add_view(name, fn(), {"select": True} if grants is None else grants)
            return View(self, *split_name(name))

        return add

    def add_view(self, name: str, sql: str, *, grants: Verbs | None = None) -> None:
        """As ``view``, but without ``grants`` a grant of ``"*"`` is for it, or it is not served until ``set_grants`` names
        it."""
        self._add_view(name, sql, grants)

    def _add_view(self, name: str, sql: str, verbs: Verbs | None) -> None:
        of = split_name(name)
        added = ".".join(of)
        if unfit := [verb for verb, rows in (verbs or {}).items() if verb != "select" and rows is not False]:
            raise ValueError(f"{added}: a view is read only, and {unfit[0]} cannot be granted")
        own = None if verbs is None else specs_of({added: verbs})
        with self._backend.locked_after_opening():
            self._backend.provided.add_view((*of, sql), own, self._backend.database())

    def describe(self) -> Description:
        """All it has, whatever its grants; of ``Server.provider``, what that server grants. One not yet served is opened
        to find out, so ``Postgres`` and ``N6kRemote`` connect. That blocks: from async code, use
        ``asyncio.to_thread``."""
        with self._backend.locked_after_opening():
            served = self._backend.database()
            database, unfit = self._backend.provided.viewed(served or self._backend.open())
            if unfit and served is None:
                raise ValueError("\n".join(f"{of}: {why}" for of, why in unfit))
        listed, rpcs = database.described()
        tables: dict[str, dict[str, str]] = {}
        views: dict[str, dict[str, str]] = {}
        for schema, name, is_view, columns in listed:
            (views if is_view else tables)[f"{schema}.{name}"] = dict(columns)
        return Description(tables, views, {f"{schema}.{name}": names for schema, name, names in rpcs})

    def set_grants(self, grants: Grants) -> None:
        """Replaces all the grants of this, those given with a table or an RPC too, from each client's next statement on.
        Attached clients are told. A table that the grants of what serves this again (``Server.provider``) then no longer
        fit is logged, and what reads it there fails with that."""
        specs = specs_of(grants)
        with self._backend.locked_after_opening():
            log_unserved(self._backend.provided.set_grants(specs, self._backend.database()), [])
