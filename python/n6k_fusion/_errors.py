class OutOfMemory(ValueError):
    """A statement needs more memory than its client may use."""


class Unavailable(ValueError):
    """A database cannot be reached."""


class LimitReached(Unavailable):
    """A limit that servers share, of a ``Limiter``, leaves no room for it now. It may run once others need less."""


class InternalError(ValueError):
    """A bug in n6k-fusion: its log may say more."""
