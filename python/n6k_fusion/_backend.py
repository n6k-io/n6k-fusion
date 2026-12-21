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
from n6k_fusion.grants import Grants, specs_of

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
        why_gone = dict(gone)
        for of, why, is_broken in problems:
            gone_for = why_gone.pop(of, why)
            if is_broken:
                log.error("%s: %s cannot be served: %s", name, of, why)
            else:
                log.warning("%s: not serving %s: %s", name, of, gone_for)
        for of, why in why_gone.items():
            log.warning("%s: not serving %s: %s", name, of, why)


def why_of(exc: BaseException) -> str:
    return str(exc) if isinstance(exc, ValueError) else f"{type(exc).__name__}: {exc}"


class ServingLoop:
    """The event loop a server last served a client on."""

    def __init__(self) -> None:
        self.loop: asyncio.AbstractEventLoop | None = None


class Backend:
    def __init__(self, grants: Grants | None, provided: _core.Provided | None = None) -> None:
        # Its views and grants, and where it is served. Without grants all it has is granted: those of another server
        # hold already.
        self.provided = provided or _core.Provided(specs_of(grants or {}), grants is None)
        # Held while it is opened or changed, which may call the host's functions.
        self.lock = threading.RLock()
        # Of the servers it was ever added to: a transaction may commit after ``Server.remove``.
        self.loops: list[weakref.ref[ServingLoop]] = []
        # Of each server it is being added to (``Served.opening``).
        self.openings: list[Future[str | None]] = []
        self.opener: int | None = None

    def open(self) -> _core.Database:
        raise NotImplementedError

    def reopen(self, database: _core.Database) -> tuple[_core.Database, Problems]:
        reopened: tuple[_core.Database, Problems] = database.reopened()
        return reopened

    def check(self) -> Checked:
        """``(kind, why)`` where its source cannot be reached."""
        return None

    def search(self, query: str, limit: int, root: str | None) -> Searched | None:
        """``(kind, name)``s found in its source; ``None`` to search what it describes."""
        return None

    def wait_until_ready(self) -> None:
        """Waits for what ``open`` needs, without the lock."""

    def database(self) -> _core.Database | None:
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

    def replace(self, database: _core.Database, gone: Problems) -> None:
        """Serves ``database``, which is without ``gone``, wherever this is served. With the lock."""
        log_unserved(self.provided.replace(database), gone)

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
