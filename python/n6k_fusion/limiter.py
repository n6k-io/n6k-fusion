from dataclasses import dataclass

from n6k_fusion import _core


@dataclass(frozen=True, kw_only=True)
class Limits:
    """``None`` is no limit.

    ``memory`` is in bytes. What is held for clients is counted, not all that the process uses: leave room for the rest.

    ``query_cores`` is how many parts a query is split into where n6k-fusion joins, groups or sorts, to run side by
    side; without, one for each core. It is not a cap on the processor's use, nor on what a database does."""

    memory: int | None = None
    query_cores: int | None = None

    def __post_init__(self) -> None:
        for name, limit in (("memory", self.memory), ("query_cores", self.query_cores)):
            if limit is not None and limit <= 0:
                raise ValueError(f"{name} is a positive number, or None")


class Limiter:
    """Limits that every ``Server`` given it shares: one for a process that has many servers.

    ``limits`` are for all of them together, and ``per_connection`` for each connection, or ``HostSession``. Where a
    server has limits of its own, the smallest holds.

    What does not fit in ``limits`` raises ``LimitReached``, and in ``per_connection``, ``OutOfMemory``."""

    def __init__(self, *, limits: Limits | None = None, per_connection: Limits | None = None) -> None:
        limits, per_connection = limits or Limits(), per_connection or Limits()
        if limits.query_cores is not None:
            raise ValueError("query_cores is a limit of each connection: give it in per_connection")
        self._core = _core.Limiter(limits.memory, per_connection.memory, per_connection.query_cores)
