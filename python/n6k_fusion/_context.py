from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar, Token
from typing import Any, NamedTuple


class Current(NamedTuple):
    context: dict[str, object]
    session: dict[str, Any]


# A str says why there is none.
_current: ContextVar[Current | str] = ContextVar("n6k_fusion_context")


def enter(context: dict[str, object], session: dict[str, Any]) -> Token[Current | str]:
    return _current.set(Current(context, session))


def leave(token: Token[Current | str]) -> None:
    _current.reset(token)


@contextmanager
def refused(why: str) -> Iterator[None]:
    token = _current.set(why)
    try:
        yield
    finally:
        _current.reset(token)


def _of_connection(name: str) -> Current:
    current = _current.get(None)
    if current is None:
        raise LookupError(f"n6k_fusion.{name}() is only set inside a callback a client's statement runs")
    if isinstance(current, Current):
        return current
    raise LookupError(f"n6k_fusion.{name}() is not set in {current}")


def context() -> dict[str, object]:
    """The context the host gave this connection (``Server.handle(..., context=...)``); empty for
    none. Only inside a callback a client's statement runs: the function of a table that is not cached, ``scan``, a write
    hook or an rpc; and inside a text handler."""
    return dict(_of_connection("context").context)


def session() -> dict[str, Any]:
    """What this connection keeps: a dict of your own, empty at first, and gone once the client has left. It is there
    where ``context()`` is, and the same one for each database the client attaches over the connection. No client sees it.

    What is not async runs on threads, so calls that overlap need a lock to change it safely. A server reached through
    ``ConnectN6k`` has sessions of its own, for the connections this one makes to it."""
    return _of_connection("session").session
