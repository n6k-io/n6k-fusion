import re
from typing import NamedTuple

from n6k_fusion._backend import Backend, FailureKind, FoundKind, log_unserved
from n6k_fusion.grants import _VERBS, Grants, specs_of


class ColumnDescription(NamedTuple):
    type: str
    """In SQL."""
    nullable: bool
    """``True`` too where it is not known, as of ``N6kRemote``."""
    comment: str | None
    enum: list[str] | None
    """The values it may have, in their order, if it is an ``ENUM``."""


class TableDescription(NamedTuple):
    columns: dict[str, ColumnDescription]
    comment: str | None
    primary_key: list[str]
    unique_keys: list[list[str]]
    """The columns of each unique constraint but the primary key."""


class ParamDescription(NamedTuple):
    type: str
    """In SQL."""
    default: str | None
    """In SQL; ``None`` if it has to be given."""


class RpcDescription(NamedTuple):
    params: dict[str, ParamDescription]
    comment: str | None


class Description(NamedTuple):
    """What a provider has, by ``schema.name``."""

    tables: dict[str, TableDescription]
    rpcs: dict[str, RpcDescription]


_TableDetails = tuple[list[tuple[str, str, bool, str | None, list[str] | None]], str | None, list[str], list[list[str]]]
_RpcDetails = tuple[list[tuple[str, str, str | None]], str | None]


class CheckFailed(NamedTuple):
    """Why ``Provider.check`` could not reach it."""

    kind: FailureKind
    reason: str


class Found(NamedTuple):
    """One of what ``Provider.search`` finds: ``schema.name`` of a table or view, or a path from ``root`` of a file or
    folder."""

    kind: FoundKind
    name: str


def _like(pattern: str) -> re.Pattern[str]:
    """SQL LIKE: ``%`` any text, ``_`` one character, ``\\`` before either takes it as it is."""
    parts = re.findall(r"\\.|%|_|[^\\%_]+|\\", pattern, re.DOTALL)
    wild = {"%": ".*", "_": "."}
    return re.compile(
        "".join(wild.get(part) or re.escape(part.removeprefix("\\") or part) for part in parts), re.DOTALL
    )


class Provider:
    """What ``Server.add`` serves: ``Postgres``, ``MySQL``, ``Files``, ``PythonDatabase``, a ``CustomProvider`` of your
    own, or what another server serves (``Server.provider``). One may be added to several servers, or to one under several names.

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

    def describe(self) -> Description:
        """All it has, whatever its grants; of ``Server.provider``, what that server grants. One not yet served is opened
        to find out, so ``Postgres``, ``MySQL``, ``Databricks`` and ``N6kRemote`` connect. That blocks: from async code,
        use ``asyncio.to_thread``."""
        listed, rpcs = self._described()
        return Description(
            {
                f"{schema}.{name}": TableDescription(
                    {column[0]: ColumnDescription(*column[1:]) for column in columns}, comment, primary_key, unique_keys
                )
                for schema, name, (columns, comment, primary_key, unique_keys) in listed
            },
            {
                f"{schema}.{name}": RpcDescription(
                    {param[0]: ParamDescription(*param[1:]) for param in params}, comment
                )
                for schema, name, (params, comment) in rpcs
            },
        )

    def check(self) -> CheckFailed | None:
        """Connects to its source, or finds its files, as a server opening it would, but reads no schema. ``None`` once it
        has; otherwise why not. ``Postgres``, ``MySQL``, ``Files``, ``DuckDB``, ``Databricks`` and ``N6kRemote`` providers
        connect; others have nothing to connect to. One of ``Databricks`` asks for its warehouse and does not start it,
        nor look for its catalog. Blocks: from async code, use ``asyncio.to_thread``."""
        failed = self._backend.check()
        return None if failed is None else CheckFailed(*failed)

    def search(self, query: str, limit: int = 100, root: str | None = None) -> list[Found]:
        """The tables and views whose name is ``query``, a SQL LIKE pattern, by ``schema.name``: of the schema ``root``,
        or of all. Its grants do not apply: ``Postgres`` finds those its user may not read too, ``MySQL`` only
        those its user may see. ``Files`` finds the files under the folder ``root`` instead, and the folders they are in, by their path from it, which ``query`` is
        of. Others are searched as ``describe`` gives them, and what another server serves (``N6kRemote``,
        ``Server.provider``) by what that server grants. Raises if it cannot be reached. Blocks: from async code, use
        ``asyncio.to_thread``."""
        found = self._backend.search(query, limit, root)
        if found is None:
            listed, _ = self._described()
            like = _like(query)
            of = sorted(
                (schema, name)
                for schema, name, _ in listed
                if (root is None or schema == root) and like.fullmatch(name)
            )
            return [Found("table", f"{schema}.{name}") for schema, name in of[:limit]]
        return [Found(*one) for one in found]

    def _described(self) -> tuple[list[tuple[str, str, _TableDetails]], list[tuple[str, str, _RpcDetails]]]:
        with self._backend.locked_after_opening():
            provider = self._backend.open()
        if problems := provider.set_grants(specs_of({"*": dict.fromkeys(_VERBS, True)})):
            raise ValueError("\n".join(f"{of}: {why}" for of, why in problems))
        described: tuple[list[tuple[str, str, _TableDetails]], list[tuple[str, str, _RpcDetails]]]
        described = provider.described()
        return described

    def set_grants(self, grants: Grants) -> None:
        """Replaces all the grants of this, those given with a table or an RPC too, from each client's next statement on.
        Attached clients are told. A table that the grants of what serves this again (``Server.provider``) then no longer
        fit is logged, and what reads it there fails with that."""
        specs = specs_of(grants)
        with self._backend.locked_after_opening():
            log_unserved(self._backend.provided.set_grants(specs, self._backend.database()), [])
