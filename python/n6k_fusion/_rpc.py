"""A call of an RPC, whose rows are asked for a step at a time, and which may be stopped between steps or in one."""

import asyncio
import contextvars
import inspect
import logging
import threading
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterator
from typing import Any

log = logging.getLogger(__name__)

Outcome = tuple[object, BaseException | None]


def is_async(fn: Callable[..., object]) -> bool:
    return inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn)


def require_rows(what: str, rows: object) -> object:
    # `None` says there are no more.
    if rows is None:
        raise TypeError(f"{what} returned None, not a dict of columns or an Arrow table")
    return rows


def results_of(fn: Callable[..., Any], values: dict[str, object]) -> Iterator[object]:
    result = fn(**values)
    if isinstance(result, Iterator):
        yield from result
    else:
        yield result


async def results_of_async(fn: Callable[..., Any], values: dict[str, object]) -> AsyncGenerator[object]:
    yield await fn(**values)


class Steps:
    """Runs where it is asked to, which may be another thread each time."""

    is_async = False

    def __init__(self, fn: Callable[..., object], values: dict[str, object], what: str) -> None:
        self._results = results_of(fn, values)
        self._what = what
        # One for all steps, as a generator has in one thread.
        self._context = contextvars.copy_context()
        self._running = threading.Lock()
        self._stopped = False

    def next(self) -> object:
        """``None`` at the end."""
        try:
            with self._running:
                return self._context.run(self._step)
        finally:
            if self._stopped:
                self._close()

    def _step(self) -> object:
        for rows in self._results:
            return require_rows(self._what, rows)
        return None

    def stop(self) -> None:
        """Python cannot interrupt a step: one that runs is the last, and closes it."""
        self._stopped = True
        self._close()

    def _close(self) -> None:
        if not self._running.acquire(blocking=False):
            return
        try:
            self._context.run(self._results.close)  # type: ignore[attr-defined]
        except Exception:
            log.exception("an RPC raised when it was stopped")
        finally:
            self._running.release()


class AsyncSteps:
    """Runs on an event loop, all of it in one task: a timeout or a task group of the function's may span its steps."""

    is_async = True

    def __init__(
        self, loop: asyncio.AbstractEventLoop, fn: Callable[..., Any], values: dict[str, object], what: str
    ) -> None:
        self._loop = loop
        self._results = fn(**values) if inspect.isasyncgenfunction(fn) else results_of_async(fn, values)
        self._what = what
        self._context = contextvars.copy_context()
        self._asked: asyncio.Queue[Callable[[object, BaseException | None], None]] = asyncio.Queue()
        self._task: asyncio.Task[None] | None = None
        self._stopped = False

    def ask(self, answer: Callable[[object, BaseException | None], None]) -> None:
        """``answer(rows, error)`` is called on the loop; ``rows`` is ``None`` at the end. From any thread."""
        self._loop.call_soon_threadsafe(self._ask, answer)

    def _ask(self, answer: Callable[[object, BaseException | None], None]) -> None:
        self._asked.put_nowait(answer)
        if self._task is None:
            self._task = self._loop.create_task(self._run(), context=self._context)

    def stop(self) -> None:
        """From any thread."""
        if not self._loop.is_closed():
            self._loop.call_soon_threadsafe(self._stop)

    def _stop(self) -> None:
        self._stopped = True
        if self._task is not None:
            self._task.cancel()

    async def _run(self) -> None:
        ahead: Outcome | None = None
        try:
            while not self._stopped:
                try:
                    answer = await self._asked.get()
                except asyncio.CancelledError as exc:
                    if self._stopped:
                        raise
                    # By a timeout that the function has open across a `yield`, where it would look for this.
                    ahead = await self._step(self._results.athrow(exc))
                    continue
                rows, error = ahead or await self._step(anext(self._results))
                ahead = None
                answer(rows, error)
                if rows is None:
                    return
        finally:
            try:
                await self._results.aclose()
            except Exception:
                log.exception("an RPC raised when it was stopped")

    async def _step(self, step: Awaitable[object]) -> Outcome:
        try:
            return require_rows(self._what, await step), None
        except StopAsyncIteration:
            return None, None
        except asyncio.CancelledError as exc:
            if self._stopped:
                raise
            return None, exc
        except Exception as exc:
            return None, exc
