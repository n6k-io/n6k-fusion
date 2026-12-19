from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

from n6k_fusion._arguments import Parameters
from n6k_fusion._cache import Source
from n6k_fusion.grants import Verbs

if TYPE_CHECKING:
    from n6k_fusion.provider import Provider
    from n6k_fusion.python import PythonDatabase


named_catalogs: ContextVar[Mapping[str, Provider] | None] = ContextVar("n6k_fusion_catalogs", default=None)


@contextmanager
def catalogs(names: Mapping[str, Provider]) -> Iterator[None]:
    """Within it, ``ref()`` and ``catalog`` know each provider by its name here: the one a client attaches it as."""
    token = named_catalogs.set(names)
    try:
        yield
    finally:
        named_catalogs.reset(token)


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


class Member:
    _is_callable = True

    def __init__(self, provider: Provider, schema: str, name: str) -> None:
        self.provider = provider
        self.schema = schema
        self.name = name

    @property
    def catalog(self) -> str:
        """What ``catalogs`` names the provider. ``RuntimeError`` if it does not."""
        names = named_catalogs.get()
        if names is None:
            instead = f" To get the data here, call {self.name}() instead." if self._is_callable else ""
            raise RuntimeError(
                f"{self.name}.ref() only works inside a page or an action: the name of its database is not known "
                f"until then. Move the call into the function.{instead}"
            )
        for name, provider in names.items():
            if provider is self.provider:
                return name
        served = ", ".join(names) or "none"
        raise RuntimeError(f"{self.name}.ref(): this page does not serve its database (it serves: {served}).")

    def _select(self) -> str:
        return "SELECT * FROM " + ".".join(map(quote_identifier, (self.catalog, self.schema, self.name)))


class Table[R](Member):
    """A table of a ``PythonDatabase``. Called, it gives what its function returns: the same object each time while it is
    cached, which must not be changed."""

    provider: PythonDatabase

    def __init__(
        self, provider: PythonDatabase, schema: str, name: str, source: Source, add_table: Callable[..., Table[Any]]
    ) -> None:
        super().__init__(provider, schema, name)
        # Of what last replaced it: those derived from it read it here.
        self._source = source
        self._add_table = add_table

    def __call__(self) -> R:
        value: R = self._source.value()
        return value

    def ref(self) -> str:
        """SQL of all its rows, for a client. Only within ``catalogs``."""
        return self._select()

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
        replace: bool = False,
    ) -> Callable[[Callable[[R], S]], Table[S]]:
        """A decorator of a function that makes another table of what this one's returns. It is cached if this one is, and
        cleared with it. Clients only read it. ``replace`` is as ``PythonDatabase.table`` says.

        **The filters of this table's grants do not apply to it**: without ``grants``, every client reads all of it.
        ``ValueError`` if this one has ``scan=True``."""
        if self._source.scans:
            raise ValueError(f"{self.schema}.{self.name} has scan=True: no table can be derived from it")

        def add(fn: Callable[[R], S]) -> Table[S]:
            return self._add_table(
                name,
                lambda: fn(self()),
                returns=returns,
                primary_keys=primary_keys,
                grants=grants,
                cache=True,
                parent=self,
                replace=replace,
            )

        return add


class Rpc[**P, R](Member):
    """An RPC of a ``PythonDatabase``. Called, it calls its function."""

    def __init__(
        self, provider: PythonDatabase, schema: str, name: str, function: Callable[P, R], parameters: Parameters
    ) -> None:
        super().__init__(provider, schema, name)
        self.function = function
        self._parameters = parameters

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        return self.function(*args, **kwargs)

    def ref(self, **arguments: object) -> str:
        """SQL of a call, for a client. Only within ``catalogs``."""
        return f"{self._select()}({self._parameters.sql(arguments)})"


class View(Member):
    """A view of a provider, whose rows only a client's query gives."""

    _is_callable = False

    def ref(self) -> str:
        """SQL of all its rows, for a client. Only within ``catalogs``."""
        return self._select()
