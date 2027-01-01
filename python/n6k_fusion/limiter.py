import math
from dataclasses import dataclass

from n6k_fusion import _core


@dataclass(frozen=True, kw_only=True)
class Limits:
    """``None`` is no limit.

    ``memory`` is in bytes. What is held for clients is counted, not all that the process uses: leave room for the rest.

    ``query_cores`` is how many parts a query is split into where n6k-fusion joins, groups or sorts, to run side by
    side; without, one for each core. It is not a cap on the processor's use, nor on what a database does.

    ``query_time`` is how many seconds n6k-fusion and the databases may work on a query, a write, or a call of a function.
    Waiting for its client, or for others to let go of a pooled connection to Postgres, does not count. Then it is stopped,
    and its transaction rolls back. A ``COMMIT`` is never stopped, nor the writes that some providers only make in one; and
    Python code that blocks goes on, though its client is told."""

    memory: int | None = None
    query_cores: int | None = None
    query_time: float | None = None

    def __post_init__(self) -> None:
        limits = {"memory": self.memory, "query_cores": self.query_cores, "query_time": self.query_time}
        for name, limit in limits.items():
            if limit is not None and not 0 < limit < math.inf:
                raise ValueError(f"{name} is a positive number, or None")


class Limiter:
    """Limits that every ``Server`` given it shares: one for a process that has many servers.

    ``limits`` are for all of them together, and ``per_connection`` for each connection, or ``HostSession``. Where a
    server has limits of its own, the smallest holds.

    What needs more memory than ``limits`` has left raises ``LimitReached``, and than ``per_connection`` has,
    ``OutOfMemory``. What takes longer than either ``query_time`` raises ``LimitReached``."""

    def __init__(self, *, limits: Limits | None = None, per_connection: Limits | None = None) -> None:
        limits, per_connection = limits or Limits(), per_connection or Limits()
        if limits.query_cores is not None:
            raise ValueError("query_cores is a limit of each connection: give it in per_connection")
        query_time = min((of.query_time for of in (limits, per_connection) if of.query_time is not None), default=None)
        self._core = _core.Limiter(limits.memory, per_connection.memory, per_connection.query_cores, query_time)
