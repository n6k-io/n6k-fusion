import asyncio
import inspect
import logging
import threading
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal

from n6k_fusion.provider import Provider

_log = logging.getLogger(__name__)

ChangeKind = Literal["opened", "open_failed", "replaced", "replace_failed", "removed"]


@dataclass(frozen=True, slots=True)
class Change:
    """What became of a database that a server was to serve."""

    kind: ChangeKind
    """``opened`` and ``open_failed`` are of ``Server.add``, ``replaced`` and ``replace_failed`` of ``Server.replace``.
    After ``replace_failed`` what was there is as it was: open, still opening, or failed. ``removed`` is also of one that
    came from another server, which removed it."""
    name: str
    provider: Provider
    """The one given to ``add`` or ``replace``; of ``removed``, the one that was served."""
    error: str | None
    duration: float | None
    """In seconds, since ``add`` or ``replace`` was called. ``None`` for ``removed``."""


OnChange = Callable[[Change], Awaitable[None] | None]


class Changes:
    """Told from any thread, and delivered on the host's event loop: held until there is one."""

    def __init__(self, on_change: OnChange) -> None:
        self._on_change = on_change
        self._waiting: deque[Change] = deque()
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._delivering: asyncio.Task[None] | None = None

    def offer_running_loop(self) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        with self._lock:
            if self._loop is not None and self._loop.is_running():
                return
            self._loop = loop
            self._wake()

    def tell(self, change: Change) -> None:
        with self._lock:
            self._waiting.append(change)
            self._wake()

    def _wake(self) -> None:
        """With the lock."""
        if self._loop is not None and not self._loop.is_closed():
            try:
                self._loop.call_soon_threadsafe(self._start_delivering)
            except RuntimeError:
                _log.debug("the event loop closed: changes wait for another")

    def _start_delivering(self) -> None:
        loop = asyncio.get_running_loop()
        if self._delivering is None or self._delivering.done() or self._delivering.get_loop() is not loop:
            self._delivering = loop.create_task(self._deliver())

    async def _deliver(self) -> None:
        while self._waiting:
            try:
                told = self._on_change(self._waiting.popleft())
                if inspect.isawaitable(told):
                    await told
            except Exception:
                _log.exception("on_change raised")
