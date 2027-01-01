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
    Python code that blocks goes on, though its client is told.

    ``parallel_queries`` is how many queries, writes and calls of a function may run at once. A transaction counts as one,
    from its first statement until it ends, and so a ``Server`` needs an ``idle_timeout`` with this. What a callback asks
    of a ``HostSession`` counts too, beside the query that called it."""

    memory: int | None = None
    query_cores: int | None = None
    query_time: float | None = None
    parallel_queries: int | None = None

    def __post_init__(self) -> None:
        for name, limit in vars(self).items():
            if limit is not None and not 0 < limit < math.inf:
                raise ValueError(f"{name} is a positive number, or None")


class Limiter:
    """Limits that every ``Server`` given it shares: one for a process that has many servers.

    ``limits`` are for all of them together, and ``per_connection`` for each connection, or ``HostSession``. Where a
    server has limits of its own, the smallest holds.

    What needs more memory than ``limits`` has left raises ``LimitReached``, and than ``per_connection`` has,
    ``OutOfMemory``. What takes longer than either ``query_time`` raises ``LimitReached``.

    Where ``parallel_queries`` run, of either, the next waits for one to end, and first come is first served. After
    ``queue_time`` seconds it raises ``LimitReached``; with 0, at once.

    A provider may have one too, such as ``Postgres(..., limiter=...)``: its ``limits``, of ``parallel_queries`` and
    ``query_time``, are then for all queries on the providers given it, from whichever server. A query on several databases
    runs once there is a place for it in each, and has none of them while it waits. In a transaction, a later statement
    on another database waits with the places the transaction has."""

    def _of_databases(self) -> Limiter:
        """This, for a provider."""
        if self._is_of_servers:
            raise ValueError("a provider's limiter has only limits, of parallel_queries and query_time")
        return self

    def __init__(
        self, *, limits: Limits | None = None, per_connection: Limits | None = None, queue_time: float = 10
    ) -> None:
        limits, per_connection = limits or Limits(), per_connection or Limits()
        if limits.query_cores is not None:
            raise ValueError("query_cores is a limit of each connection: give it in per_connection")
        if not 0 <= queue_time < math.inf:
            raise ValueError("queue_time is a number of seconds, or 0")
        self._counts_queries = (limits.parallel_queries or per_connection.parallel_queries) is not None
        self._is_of_servers = per_connection != Limits() or limits.memory is not None
        query_time = min((of.query_time for of in (limits, per_connection) if of.query_time is not None), default=None)
        self._core = _core.Limiter(
            limits.memory,
            per_connection.memory,
            per_connection.query_cores,
            query_time,
            limits.parallel_queries,
            per_connection.parallel_queries,
            queue_time,
        )
