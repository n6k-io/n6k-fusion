class OutOfMemory(ValueError):
    """A statement needs more memory than its client may use."""


class Unavailable(ValueError):
    """A database cannot be reached."""


class LimitReached(Unavailable):
    """A limit of a ``Limiter``: the servers that share it leave no memory for this now, and it may run once others need
    less; or too many queries ran for ``queue_time``; or it ran for longer than ``query_time``."""


class InternalError(ValueError):
    """A bug in n6k-fusion: its log may say more."""
