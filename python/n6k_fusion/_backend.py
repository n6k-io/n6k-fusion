"""What servers use of a ``Provider``, and those who subclass one do not see."""

import asyncio
import inspect
import logging
import threading
import weakref
from collections.abc import Iterator
from concurrent.futures import Future, wait
from contextlib import contextmanager
from typing import Any, Literal

from n6k_fusion import _context, _core
from n6k_fusion.grants import _VERBS, Grants, Specs, specs_of

log = logging.getLogger(__name__)

Problems = list[tuple[str, str]]
FailureKind = Literal["unreachable", "auth", "not_found", "blocked", "timeout", "other"]
FoundKind = Literal["table", "view", "file", "folder"]
Checked = tuple[FailureKind, str] | None
Searched = list[tuple[FoundKind, str]]
# What servers do not serve of what changed, by the name it is served as: (schema.name, why, whether clients still see it,
# and are told so).
ProblemsByServedName = list[tuple[str, list[tuple[str, str, bool]]]]


def log_unserved(changed: ProblemsByServedName, gone: Problems) -> None:
    for name, problems in changed:
        # The first reason given is the source's own.
        why_gone: dict[str, str] = {}
        for of, why in gone:
            why_gone.setdefault(of, why)
        for of, why, is_broken in problems:
            gone_for = why_gone.pop(of, why)
            if is_broken:
                log.error("%s: %s cannot be served: %s", name, of, gone_for)
            else:
                log.warning("%s: not serving %s: %s", name, of, gone_for)
        for of, why in why_gone.items():
            log.warning("%s: not serving %s: %s", name, of, why)


def _named(of: tuple[str, str] | None) -> str:
    return "*" if of is None else ".".join(of)


def _fits(problems: Problems, names: set[str]) -> None:
    """Raises if one of ``problems`` is of ``names``."""
    for of, why in problems:
        if of in names:
            raise ValueError(f"{of}: {why}")


class _Serving:
    def __init__(self, server: _core.Server, name: str, entry: _core.Entry) -> None:
        self.server = weakref.ref(server)
        self.name = name
        self.entry = entry


class Provision:
    """A provider's grants, and where it is served: what a server serves of it again too. A provider holds its own
    grants, so each change is of all the servers it is served in. On an error, nothing has changed."""

    def __init__(self, specs: Specs, passes: bool) -> None:
        self.specs = specs
        # All it has is granted, but for what ``specs`` names.
        self.passes = passes
        self.provider: _core.Provider | None = None
        self.servings: list[_Serving] = []
        # Of one served again: the provision it is of, and the entry it is served as there.
        self.again: tuple[Provision, _core.Entry] | None = None
        self.dependents: weakref.WeakSet[Provision] = weakref.WeakSet()
        self._failure: str | None = None
        # Of one served again: what reads the source.
        self.reads: _core.Served | None = None

    def all_specs(self) -> Specs:
        everything: Specs = [(None, [(verb, None, None) for verb in _VERBS])] if self.passes else []
        return [*everything, *self.specs]

    def govern(self, provider: _core.Provider, before: _core.Provider | None = None) -> Problems:
        """``before``: what it is to be served in place of."""
        problems: Problems = provider.set_grants(self.all_specs(), before)
        return problems

    def served_from(self, entry: _core.Entry) -> Provision:
        again = Provision([], True)
        again.again = (self, entry)
        self.dependents.add(again)
        return again

    def _alive(self) -> list[tuple[_core.Server, _Serving]]:
        alive = [(server, serving) for serving in self.servings if (server := serving.server()) is not None]
        self.servings = [serving for _, serving in alive]
        return alive

    def database(self) -> _core.Provider | None:
        """What is served, while it is."""
        if not self._alive():
            self.provider = None
        return self.provider

    def source(self) -> _core.Provider | None:
        """Of one served again: what that server serves; ``None`` once it does not."""
        if self.again is None:
            return None
        of, entry = self.again
        if not any(serving.entry is entry for _, serving in of._alive()):
            return None
        return of.provider

    def failure(self) -> str | None:
        return self._failure

    def serve(self, server: _core.Server, name: str, entry: _core.Entry, provider: _core.Provider) -> bool:
        if problems := self.govern(provider):
            of, why = problems[0]
            raise ValueError(f"{name}: {of}: {why}")
        if not server.serve(name, entry, provider):
            return False
        self.servings.append(_Serving(server, name, entry))
        self.provider = provider
        return True

    def replace(self, provider: _core.Provider, gone: Problems | None = None) -> ProblemsByServedName:
        """Serves ``provider`` wherever this is served. With ``gone``, it has its grants already: ``reopened`` gave it,
        and what of them no longer fits."""
        before = None if self.provider is None else {f"{s}.{n}" for s, n, _ in self.provider.described()[0]}
        problems = self.govern(provider) if gone is None else gone
        self._failure = None
        return self._publish(provider, problems, before)

    def _publish(self, provider: _core.Provider, problems: Problems, before: set[str] | None) -> ProblemsByServedName:
        self.provider = provider
        broken = set(provider.unservable())
        now = {f"{s}.{n}" for s, n, _ in provider.described()[0]}
        gone = sorted((before or set()) - now - {of for of, _ in problems})
        told = [(of, why, of in broken) for of, why in problems] + [(of, "it is gone", False) for of in gone]
        unserved: ProblemsByServedName = []
        for server, serving in self._alive():
            server.replace(serving.name, provider)
            unserved.append((serving.name, told))
        for dependent in list(self.dependents):
            unserved.extend(dependent.source_replaced(self, provider))
        return unserved

    def _fits_over(self, source: _core.Provider, names: set[str]) -> None:
        """Raises if its grants, over ``source``, do not fit ``names``; and so of those served again of it."""
        if self.provider is None:
            return
        tried = _core.Served(source).provider()
        _fits(self.govern(tried), names)
        for dependent in list(self.dependents):
            dependent._fits_over(tried, names)

    def source_replaced(self, of: Provision, source: _core.Provider) -> ProblemsByServedName:
        if self.again is None or self.again[0] is not of or self.reads is None:
            return []
        self.reads.serve(source)
        if self.provider is None:
            return []
        return self.replace(self.provider)

    def fail(self, why: str) -> None:
        self._failure = why
        for server, serving in self._alive():
            server.fail(serving.name, f"{serving.name}: {why}")
        for dependent in list(self.dependents):
            dependent.fail(why)

    def remove(self, server: _core.Server, name: str) -> list[tuple[int, str]]:
        """Stops ``server`` serving this as ``name``, and whatever serves that again: the server and name of each."""
        removed: list[tuple[int, str]] = []
        at = next((serving for serving in self.servings if serving.server() is server and serving.name == name), None)
        if at is not None:
            self.servings.remove(at)
            for dependent in list(self.dependents):
                if dependent.again is not None and dependent.again[1] is at.entry:
                    for again, serving in dependent._alive():
                        removed.extend(dependent.remove(again, serving.name))
        server.remove(name)
        removed.append((server.id, name))
        return removed

    def _change(self, change: Any, database: _core.Provider | None, names: set[str]) -> ProblemsByServedName:
        before = (list(self.specs), self.passes)
        change()
        if database is None:
            return []
        try:
            _fits(self.govern(database), names)
            for dependent in list(self.dependents):
                dependent._fits_over(database, names)
        except BaseException:
            self.specs, self.passes = before
            if self.provider is not None:
                self.govern(self.provider)
            raise
        if database is self.provider:
            return self._publish(database, self.govern(database), None)
        return self.replace(database)

    def set_grants(self, specs: Specs, database: _core.Provider | None) -> ProblemsByServedName:
        """Replaces all its grants. An error if one does not fit what it names."""

        def change() -> None:
            self.specs, self.passes = specs, False

        return self._change(change, database, {_named(of) for of, _ in specs})

    def add_grants(self, specs: Specs, database: _core.Provider | None, added: str) -> None:
        """With ``specs`` too, those of ``added``, which ``database`` now has."""
        self._change(lambda: self.specs.extend(specs), database, {added})

    def replace_table(
        self,
        schema: str,
        table: str,
        specs: Specs | None,
        is_rpc_too: bool,
        database: _core.Provider | None,
        replaced: str | None,
    ) -> ProblemsByServedName:
        """Serves ``database``, where a table is replaced or removed, with ``specs`` in place of the table's; without, it
        keeps those it has. ``is_rpc_too``: what is granted of the RPC of its name stays."""

        def change() -> None:
            if specs is None:
                return
            kept: Specs = []
            for of, verbs in self.specs:
                if of != (schema, table):
                    kept.append((of, verbs))
                elif is_rpc_too:
                    # One of nothing keeps a grant of everything from the RPC.
                    kept.append((of, [verb for verb in verbs if verb[0] == "call"]))
            self.specs = [*kept, *specs]

        return self._change(change, database, set() if replaced is None else {replaced})


def why_of(exc: BaseException) -> str:
    return str(exc) if isinstance(exc, ValueError) else f"{type(exc).__name__}: {exc}"


class ServingLoop:
    """The event loop a server last served a client on."""

    def __init__(self) -> None:
        self.loop: asyncio.AbstractEventLoop | None = None


class Backend:
    def __init__(self, grants: Grants | None, provided: Provision | None = None) -> None:
        # Its grants, and where it is served. Without grants all it has is granted: those of another server hold
        # already.
        self.provided = provided or Provision(specs_of(grants or {}), grants is None)
        # Held while it is opened or changed, which may call the host's functions.
        self.lock = threading.RLock()
        # Of the servers it was ever added to: a transaction may commit after ``Server.remove``.
        self.loops: list[weakref.ref[ServingLoop]] = []
        # Of each server it is being added to (``Served.opening``).
        self.openings: list[Future[str | None]] = []
        self.opener: int | None = None

    def open(self) -> _core.Provider:
        """Nothing of it granted."""
        raise NotImplementedError

    def reopen(self, database: _core.Provider) -> tuple[_core.Provider, Problems]:
        reopened: tuple[_core.Provider, Problems] = database.reopened()
        return reopened

    def check(self) -> Checked:
        """``(kind, why)`` where its source cannot be reached."""
        return None

    def search(self, query: str, limit: int, root: str | None) -> Searched | None:
        """``(kind, name)``s found in its source; ``None`` to search what it describes."""
        return None

    def wait_until_ready(self) -> None:
        """Waits for what ``open`` needs, without the lock."""

    def database(self) -> _core.Provider | None:
        """What is served of it; ``None`` while nothing is. ``ValueError`` if it has failed."""
        self.raise_if_failed()
        return self.provided.database()

    def context_conditions(self) -> list[str]:
        """Conditions on a client's context, wherever this is served."""
        return []

    def add_loop(self, loop: weakref.ref[ServingLoop]) -> None:
        if loop not in self.loops:
            self.loops.append(loop)

    def add_opening(self, opening: Future[str | None]) -> None:
        self.openings = [*(one for one in self.openings if not one.done()), opening]

    @contextmanager
    def opened_by_this_thread(self) -> Iterator[None]:
        """With the lock."""
        self.opener = threading.get_ident()
        try:
            yield
        finally:
            self.opener = None

    @contextmanager
    def locked_after_opening(self) -> Iterator[None]:
        """Holds the lock, once each server this was added to has opened it or failed to. But a host's function that is
        called to open it may change it."""
        if self.opener != threading.get_ident():
            wait(self.openings)
            self.wait_until_ready()
        with self.lock:
            yield

    def running_loop(self) -> asyncio.AbstractEventLoop:
        """That of a server that serves this: what is async runs there."""
        loops = [serving.loop for ref in self.loops if (serving := ref()) is not None]
        loop = next((loop for loop in loops if loop is not None and loop.is_running()), None)
        if loop is None:
            raise RuntimeError("what is async ran before its server served")
        return loop

    def await_on_server_loop(self, value: Any) -> Any:
        """``value``, awaited on the event loop of a server that serves if it is awaitable. Runs off that loop."""
        if not inspect.isawaitable(value):
            return value
        current = _context.current.get()
        return asyncio.run_coroutine_threadsafe(_await_in_context(value, current), self.running_loop()).result()

    def fail(self, exc: BaseException) -> None:
        with self.lock:
            self.provided.fail(why_of(exc))

    def raise_if_failed(self) -> None:
        if (failure := self.provided.failure()) is not None:
            raise ValueError(failure)

    def replace(self, database: _core.Provider, gone: Problems) -> None:
        """Serves ``database``, as ``reopen`` gave it with its grants and without ``gone``, wherever this is served. With
        the lock."""
        log_unserved(self.provided.replace(database, gone), gone)

    def sync(self) -> None:
        with self.locked_after_opening():
            before = self.database()
            if before is None:
                return
            database, gone = self.reopen(before)
            self.replace(database, gone)


async def _await_in_context(value: Any, current: _context.Current | str) -> Any:
    """On the serving loop the caller's context is not current."""
    with _context.current_set_to(current):
        return await value
