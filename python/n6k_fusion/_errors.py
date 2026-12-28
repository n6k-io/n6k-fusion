class OutOfMemory(ValueError):
    """A statement needs more memory than its client may use."""


class Unavailable(ValueError):
    """A database cannot be reached."""


class InternalError(ValueError):
    """A bug in n6k-fusion: its log may say more."""
