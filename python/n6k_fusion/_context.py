from contextvars import ContextVar

_current: ContextVar[dict[str, object]] = ContextVar("n6k_fusion_context")


def context() -> dict[str, object]:
    """The context the host gave this connection (``Server.serve(..., context=...)``); empty for
    none. Only inside a callback a client's statement runs: a table function, ``scan``, a write
    hook or an rpc."""
    try:
        return dict(_current.get())
    except LookupError:
        raise LookupError("n6k_fusion.context() is only set inside a callback a client's statement runs") from None
