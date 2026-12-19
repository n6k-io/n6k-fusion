import threading
from collections.abc import Callable
from typing import Any

from n6k_fusion import _context, _core


class Source:
    """The function of a table, and what it returned last, if that is kept."""

    def __init__(
        self, what: str, fn: Callable[..., Any], returns: Any, *, keep: bool, parent: Source | None, scans: bool = False
    ) -> None:
        self._what = what
        self.scans = scans
        self._fn = fn
        self._returns = None if returns is None else _core.Schema(returns)
        self._keep = keep
        self.parent = parent
        self._children: list[Source] = []
        # Held by a load, which others wait for. `_lock` is never held while a host's function runs.
        self._loading = threading.RLock()
        self._lock = threading.Lock()
        self._kept: tuple[Any, _core.Loaded] | None = None
        self._cleared = 0

    @property
    def keeps(self) -> bool:
        return self._keep and (self.parent is None or self.parent.keeps)

    def schema(self) -> _core.Schema:
        if self._returns is None:
            value, _ = self._load()
            self._returns = self._returns or _core.Schema.of_rows(self._what, value)
        return self._returns

    def value(self) -> Any:
        if self.scans:
            raise TypeError(f"{self._what} has scan=True: only a client's scan has its rows")
        return self._load()[0]

    def rows(self) -> Any:
        """For a scan."""
        value, loaded = self._load()
        return value if loaded is None else loaded

    def attach_to_parent(self) -> None:
        if self.parent is not None:
            self.parent._children.append(self)

    def detach_from_parent(self) -> None:
        if self.parent is not None:
            self.parent._children = [child for child in self.parent._children if child is not self]

    def take_children_of(self, other: Source) -> None:
        """And forgets what is kept of them."""
        self._children, other._children = other._children, []
        for child in self._children:
            child.parent = self
            child.clear()

    def clear(self) -> None:
        """Does not wait for a load: what one that began before gives is not kept."""
        with self._lock:
            self._cleared += 1
            self._kept = None
        for child in self._children:
            child.clear()

    def _load(self) -> tuple[Any, _core.Loaded | None]:
        if not self.keeps:
            return self._fn(), None
        if (kept := self._kept) is not None:
            return kept
        with self._loading:
            with self._lock:
                if self._kept is not None:
                    return self._kept
                before = self._cleared
            with _context.current_set_to(
                f"{self._what}, whose rows are kept for all clients: use a filter in its grants, or cache=False"
            ):
                value = self._fn()
            if not hasattr(value, "__len__"):
                # It can be read once.
                self._keep = False
            if not self.keeps:
                return value, None
            if self._returns is None:
                self._returns = _core.Schema.of_rows(self._what, value)
            loaded = _core.Loaded(self._what, value, self._returns)
            with self._lock:
                if self._cleared == before:
                    self._kept = value, loaded
            return value, loaded
