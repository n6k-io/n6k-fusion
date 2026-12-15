from collections.abc import Callable
from contextvars import ContextVar
from typing import Any

_current: ContextVar[dict[str, object]] = ContextVar("n6k_fusion_context")


def context() -> dict[str, object]:
    """The context the host gave this connection (``Server.serve(..., context=...)``); empty for
    none. Only inside a callback a client's statement runs: a table function, ``scan``, a write
    hook or an rpc."""
    try:
        return dict(_current.get())
    except LookupError:
        raise LookupError("n6k_fusion.context() is only set inside a callback a client's statement runs") from None


def _call(values: dict[str, object], function: Callable[..., Any], args: tuple[Any, ...]) -> Any:
    token = _current.set(values)
    try:
        return function(*args)
    finally:
        _current.reset(token)
