"""`Server(on_event=...)`. What is told of each thing that ends is tested in Rust."""

import asyncio
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta

import duckdb
import n6k_fusion
import pytest
from conftest import Web
from helpers import connect, run_within
from n6k_fusion import Event, Server
from providers import PROVIDERS, Grants, Row

ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y")]
ALL = {"select": True, "insert": True, "update": True, "delete": True}


@pytest.fixture
def hosted(web: Web) -> Iterator[Callable[..., str]]:
    """Serves ``d``, telling ``on_event``, and gives its host."""
    numbers = []

    def hosted(on_event: object, provider: n6k_fusion.Provider, grants: Grants) -> str:
        server = Server(on_event=on_event)  # type: ignore[arg-type]
        provider.set_grants(grants)
        server.add("d", provider)
        numbers.append(next(web.numbers))
        web.servers[numbers[-1]] = server
        return f"127.0.0.1:{web.port}/{numbers[-1]}"

    yield hosted
    for number in numbers:
        del web.servers[number]


def wait_for_events(events: list[Event], kind: str, count: int = 1) -> list[Event]:
    """Those of ``kind``, once there are ``count``."""
    deadline = time.monotonic() + 5
    while len(found := [e for e in events if e.kind == kind]) < count:
        assert time.monotonic() < deadline, events
        time.sleep(0.01)
    return found


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
def test_statement_is_told_of(hosted: Callable[..., str], is_async: bool) -> None:
    events: list[Event] = []

    async def later(event: Event) -> None:
        await asyncio.sleep(0)
        events.append(event)

    host = hosted(later if is_async else events.append, PROVIDERS["functions"]().make(ROWS), {"main.items": ALL})
    client = connect(host, "ann/7")
    before = datetime.now(UTC)
    run_within(client, "SELECT * FROM d.main.items")
    [event] = wait_for_events(events, "statement")
    assert event.context == {"sub": "ann", "tenant": 7}
    assert (event.catalog, event.verb, event.tables, event.rows) == ("d", "select", ["d.main.items"], 2)
    assert (event.outcome, event.error, event.dropped) == ("ok", None, 0)
    assert before - timedelta(seconds=1) < event.started < datetime.now(UTC) and 0 < event.duration < 10
    client.close()
    assert wait_for_events(events, "connection")[0].outcome == "ok"


def test_merge_the_client_splits_is_one_statement(hosted: Callable[..., str], reset_postgres: None) -> None:
    provider = PROVIDERS["postgres"]()
    events: list[Event] = []
    client = connect(hosted(events.append, provider.make(ROWS), {"main.items": ALL}), "ann/7")
    merge = """MERGE INTO d.main.items t USING (VALUES (1, 'new'), (9, 'nine')) s(id, name) ON t.id = s.id
               WHEN MATCHED THEN UPDATE SET name = md5(s.name) WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, md5(s.name))"""
    assert run_within(client, merge) == [(2,)]
    wait_for_events(events, "transaction")
    written = [e for e in wait_for_events(events, "statement") if e.verb != "select"]
    assert [(e.verb, e.tables[0], e.rows) for e in written] == [("merge", "d.main.items", 2)]


def test_hook_that_raises_is_logged_and_called_again(
    hosted: Callable[..., str], caplog: pytest.LogCaptureFixture
) -> None:
    events: list[Event] = []

    def raises(event: Event) -> None:
        events.append(event)
        raise RuntimeError("host's mistake")

    client = connect(hosted(raises, PROVIDERS["functions"]().make(ROWS), {"main.items": ALL}), "ann/7")
    for _ in range(2):
        assert len(run_within(client, "SELECT * FROM d.main.items")) == 2
    assert len(wait_for_events(events, "statement", 2)) == 2
    assert "host's mistake" in caplog.text


def test_slow_hook_does_not_hold_up_a_client(hosted: Callable[..., str]) -> None:
    async def slow(_: Event) -> None:
        await asyncio.sleep(30)

    client = connect(hosted(slow, PROVIDERS["functions"]().make(ROWS), {"main.items": ALL}), "ann/7")
    since = time.monotonic()
    for _ in range(5):
        run_within(client, "SELECT * FROM d.main.items")
    assert time.monotonic() - since < 5


def test_refused_write_is_told_of_with_what_the_client_was_told(hosted: Callable[..., str]) -> None:
    events: list[Event] = []
    grants = {"main.items": {"select": True, "insert": "price > 0"}}
    client = connect(hosted(events.append, PROVIDERS["functions"]().make(ROWS), grants), "ann/7")
    with pytest.raises(duckdb.Error, match="insert policy") as refused:
        run_within(client, "INSERT INTO d.main.items VALUES (9, 'n', -1, 'x')")
    [event] = [e for e in wait_for_events(events, "statement") if e.verb == "insert"]
    assert event.outcome == "error" and event.error is not None and event.error in str(refused.value)
