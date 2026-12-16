from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from n6k_fusion._arguments import Parameters
from n6k_fusion._cache import Source
from n6k_fusion.grants import Verbs

if TYPE_CHECKING:
    from n6k_fusion.provider import Provider
    from n6k_fusion.python import PythonDatabase


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


@dataclass(frozen=True)
class Ref:
    """A query of all a table, a view or a call of an RPC gives. Under what name a client attaches ``provider`` is for
    the client to say: ``sql(catalog)``."""

    provider: Provider
    schema: str
    name: str
    arguments: str | None = None
    """Of a call, as SQL."""

    def sql(self, catalog: str) -> str:
        of = ".".join(map(_quoted, (catalog, self.schema, self.name)))
        return f"SELECT * FROM {of}" + ("" if self.arguments is None else f"({self.arguments})")


class Table[R]:
    """A table of a ``PythonDatabase``. Called, it gives what its function returns: the same object each time while it is
    cached, which must not be changed."""

    def __init__(self, provider: PythonDatabase, schema: str, name: str, source: Source) -> None:
        self.provider = provider
        self.schema = schema
        self.name = name
        self._source = source

    def __call__(self) -> R:
        value: R = self._source.value()
        return value

    def ref(self) -> Ref:
        return Ref(self.provider, self.schema, self.name)

    def clear(self) -> None:
        """Forgets the rows kept of it and of all derived from it: each function is called again when next needed. For
        when what they come from has changed by another way than its write hooks."""
        self._source.clear()

    def derive[S](
        self,
        name: str,
        *,
        returns: Any = None,
        primary_keys: Sequence[str] = (),
        grants: Verbs | None = None,
    ) -> Callable[[Callable[[R], S]], Table[S]]:
        """A decorator of a function that makes another table of what this one's returns. It is cached if this one is, and
        cleared with it. Clients only read it.

        **The filters of this table's grants do not apply to it**: without ``grants``, every client reads all of it."""

        def add(fn: Callable[[R], S]) -> Table[S]:
            return self.provider._table(
                name,
                lambda: fn(self()),
                returns=returns,
                primary_keys=primary_keys,
                grants=grants,
                cache=True,
                parent=self._source,
            )

        return add


class Rpc[**P, R]:
    """An RPC of a ``PythonDatabase``. Called, it calls its function."""

    def __init__(
        self, provider: PythonDatabase, schema: str, name: str, fn: Callable[P, R], parameters: Parameters
    ) -> None:
        self.provider = provider
        self.schema = schema
        self.name = name
        self._fn = fn
        self._parameters = parameters

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        return self._fn(*args, **kwargs)

    def ref(self, **arguments: object) -> Ref:
        return Ref(self.provider, self.schema, self.name, self._parameters.sql(arguments))


class View:
    """A view of a provider, whose rows only a client's query gives."""

    def __init__(self, provider: Provider, schema: str, name: str) -> None:
        self.provider = provider
        self.schema = schema
        self.name = name

    def ref(self) -> Ref:
        return Ref(self.provider, self.schema, self.name)
