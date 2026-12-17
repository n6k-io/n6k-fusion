from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar, Token
from typing import Any, NamedTuple


class Current(NamedTuple):
    context: dict[str, object]
    session: dict[str, Any]


# A str says why there is none.
current: ContextVar[Current | str] = ContextVar("n6k_fusion_context")


def enter(context: dict[str, object], session: dict[str, Any]) -> Token[Current | str]:
    return current.set(Current(context, session))


def leave(token: Token[Current | str]) -> None:
    current.reset(token)


@contextmanager
def current_set_to(there: Current | str) -> Iterator[None]:
    token = current.set(there)
    try:
        yield
    finally:
        current.reset(token)


def of_connection(name: str) -> Current:
    there = current.get(None)
    if there is None:
        raise LookupError(f"n6k_fusion.{name}() is only set inside a callback a client's statement runs")
    if isinstance(there, Current):
        return there
    raise LookupError(f"n6k_fusion.{name}() is not set in {there}")


def context() -> dict[str, object]:
    """The context the host gave this connection (``Server.handle(..., context=...)``); empty for
    none. Only inside a callback a client's statement runs: the function of a table that is not cached, ``scan``, a write
    hook or an rpc; and inside a text handler."""
    return dict(of_connection("context").context)


def session() -> dict[str, Any]:
    """What this connection keeps: a dict of your own, empty at first, and gone once the client has left. It is there
    where ``context()`` is, and the same one for each database the client attaches over the connection. No client sees it.

    What is not async runs on threads, so calls that overlap need a lock to change it safely. A server reached through
    ``N6kRemote`` has sessions of its own, for the connections this one makes to it."""
    return of_connection("session").session
