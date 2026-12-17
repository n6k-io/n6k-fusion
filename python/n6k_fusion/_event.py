from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal


@dataclass(frozen=True, slots=True)
class Event:
    """Something a client did, once it has ended. It has no SQL, but ``error`` can quote a value."""

    kind: Literal["connection", "transaction", "statement", "request"]
    context: dict[str, object]
    """What the host said of the client (``Server.handle``)."""
    catalog: str | None
    """The database the client asked, by the name it is served as."""
    verb: str | None
    """Of a statement ``select``, ``insert``, ``update``, ``delete`` or ``merge``; of a transaction ``commit`` or
    ``rollback``; of a request ``call`` for an RPC, or what it looked up. ``None`` if it could not be read."""
    tables: list[str]
    """Those a statement names, as ``catalog.schema.table``, the one it writes first; or the RPC called."""
    rows: int | None
    """Written, or else sent to the client."""
    started: datetime
    duration: float
    """In seconds."""
    outcome: Literal["ok", "error", "cancelled", "idle"]
    """``cancelled``: the client stopped it, or left. ``idle``: it waited longer than ``idle_timeout`` for the client."""
    error: str | None
    """What the client was told."""
    dropped: int
    """How many events before this one were dropped, because 1,024 were waiting for ``on_event``."""


OnEvent = Callable[[Event], Awaitable[None] | None]


def event_of(fields: dict[str, Any]) -> Event:
    return Event(**{**fields, "started": datetime.fromtimestamp(fields["started"], UTC)})
