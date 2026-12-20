"""`Server.handle(websocket, authenticate=...)`: who a client is, from the token it attached with."""

import asyncio
import logging
import threading
import time
from collections.abc import Callable

import duckdb
import helpers
import pytest
import websockets
from conftest import Web
from helpers import assert_eventually_equals, hello_frame, recv, run_within
from n6k_fusion import Event, Server, _core
from providers import PROVIDERS, Row

ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y")]
OWN = {"main.items": {"select": "name = $sub"}}
Hosting = Callable[..., str]
SECRET = "tok-8c1f'5e\\2a"


@pytest.fixture
def server() -> Server:
    server = Server()
    provided = PROVIDERS["functions"]().make(ROWS)
    provided.set_grants(OWN)
    server.add("d", provided)
    return server


def attached(host: str, token: str) -> duckdb.DuckDBPyConnection:
    client = helpers.client()
    quoted = token.replace("'", "''")
    client.execute(f"ATTACH 'n6k://{host}' AS d (TYPE n6k, TOKEN '{quoted}')")
    return client


async def by_name(token: str) -> dict[str, object]:
    if token not in ("ann", "bob"):
        raise PermissionError("who is that?")
    return {"sub": token}


def by_name_at_once(token: str) -> dict[str, object]:
    return {"sub": token}


@pytest.mark.parametrize("authenticate", [by_name, by_name_at_once], ids=["async", "sync"])
def test_token_says_who_a_client_is(hosting: Hosting, authenticate: object) -> None:
    host = hosting(authenticate=authenticate)
    for name, id in [("ann", 1), ("bob", 2)]:
        assert run_within(attached(host, name), "SELECT id FROM d.main.items") == [(id,)]


def test_refused_client_is_told_why(hosting: Hosting) -> None:
    with pytest.raises(duckdb.Error, match="who is that"):
        attached(hosting(authenticate=by_name), "eve")


async def refused(host: str, first: bytes | str) -> tuple[dict[str, object], int | None]:
    """What a client is sent instead of an ACK, and the code its socket is closed with."""
    async with websockets.connect(f"ws://{host}/ws") as ws:
        await ws.send(first)
        header = (await recv(ws))[0]
        with pytest.raises(websockets.ConnectionClosed) as closed:
            await recv(ws)
        return header, closed.value.rcvd.code if closed.value.rcvd else None


async def test_refusal_on_the_wire(hosting: Hosting) -> None:
    said, code = await refused(hosting(authenticate=by_name), hello_frame("eve"))
    assert said == {"t": 13, "exception_type": "PermissionException", "exception_message": "who is that?"}
    assert code == 1008


@pytest.mark.parametrize(
    "broken",
    [
        lambda token: {}[token],
        lambda token: "ann",
        lambda token: {"sub": [token]},
        lambda token: None,
    ],
    ids=["raises", "a str", "a value no context takes", "None"],
)
async def test_error_of_the_hosts_says_only_that(
    hosting: Hosting, caplog: pytest.LogCaptureFixture, broken: Callable[[str], object]
) -> None:
    said, code = await refused(hosting(authenticate=broken), hello_frame(SECRET))
    assert (said["exception_message"], code) == ("internal error", 1011)
    assert "authenticate failed" in caplog.text
    assert SECRET not in caplog.text and repr(SECRET)[1:-1] not in caplog.text


async def test_token_is_never_told(web: Web, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, "n6k_fusion")
    events: list[Event] = []
    server = Server(on_event=events.append)

    def quotes(token: str) -> dict[str, object]:
        raise PermissionError(f"bad token {token}")

    class Quoting:
        async def handle(self, websocket: object) -> None:
            await server.handle(websocket, authenticate=quotes)  # type: ignore[arg-type]

    number = next(web.numbers)
    web.servers[number] = Quoting()  # type: ignore[assignment]
    said, _ = await refused(f"127.0.0.1:{web.port}/{number}", hello_frame(SECRET))
    assert said["exception_message"] == "bad token <token>"
    told = [("connection", "error", "bad token <token>")]
    await asyncio.to_thread(assert_eventually_equals, lambda: [(e.kind, e.outcome, e.error) for e in events], told)
    assert SECRET not in caplog.text


@pytest.mark.integration
def test_slow_answer_does_not_time_a_client_out(hosting: Hosting) -> None:
    """Longer than a client waits without being told to go on."""

    async def slow(token: str) -> dict[str, object]:
        await asyncio.sleep(8)
        return {"sub": token}

    since = time.monotonic()
    assert run_within(attached(hosting(authenticate=slow), "ann"), "SELECT id FROM d.main.items") == [(1,)]
    assert time.monotonic() - since >= 8


async def test_pending_is_told_until_the_answer(hosting: Hosting, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_core, "PENDING_INTERVAL_MS", 50)
    go = threading.Event()

    async def slow(token: str) -> dict[str, object]:
        assert await asyncio.to_thread(go.wait, 20)
        return {}

    async with websockets.connect(f"ws://{hosting(authenticate=slow)}/ws") as ws:
        await ws.send(hello_frame("ann"))
        assert [(await recv(ws))[0]["t"] for _ in range(3)] == [19] * 3
        go.set()
        while (answer := (await recv(ws))[0]["t"]) == 19:
            pass
    assert answer == 12


async def test_authentication_stops_when_the_client_leaves(hosting: Hosting) -> None:
    started = threading.Event()
    stopped: list[str] = []

    async def endless(token: str) -> dict[str, object]:
        started.set()
        try:
            await asyncio.sleep(60)
        finally:
            stopped.append(token)
        return {}

    async with websockets.connect(f"ws://{hosting(authenticate=endless)}/ws") as ws:
        await ws.send(hello_frame("ann"))
        assert await asyncio.to_thread(started.wait, 5)
        assert stopped == []
    await asyncio.to_thread(assert_eventually_equals, lambda: stopped, ["ann"])


@pytest.mark.parametrize("first", ["text", b"junk", b""], ids=repr)
async def test_bad_hello_is_not_authenticated(hosting: Hosting, first: bytes | str) -> None:
    asked: list[str] = []

    def authenticate(token: str) -> dict[str, object]:
        asked.append(token)
        return {}

    said, code = await refused(hosting(authenticate=authenticate), first)
    assert (said["t"], code, asked) == (13, 1002, [])


async def test_client_that_says_nothing_is_closed(hosting: Hosting, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_core, "HELLO_TIMEOUT_MS", 100)
    async with websockets.connect(f"ws://{hosting()}/ws") as ws:
        header = (await recv(ws))[0]
        assert header["t"] == 13 and "no FT_HELLO" in header["exception_message"]
        with pytest.raises(websockets.ConnectionClosed):
            await recv(ws)


async def test_context_and_authenticate_are_not_given_together(server: Server) -> None:
    with pytest.raises(ValueError, match="not both"):
        await server.handle(None, {}, authenticate=by_name)  # type: ignore[arg-type]


async def test_client_that_breaks_the_protocol_is_told_why(hosting: Hosting, caplog: pytest.LogCaptureFixture) -> None:
    async with websockets.connect(f"ws://{hosting()}/ws") as ws:
        await ws.send(hello_frame("ann"))
        await recv(ws)
        await ws.send(b"\x00")
        with pytest.raises(websockets.ConnectionClosed) as closed:
            await recv(ws)
    assert closed.value.rcvd is not None and closed.value.rcvd.code == 1002
    assert closed.value.rcvd.reason == "frame header is not a map"
    assert "frame header is not a map" in caplog.text


async def test_text_in_place_of_a_greeting(hosting: Hosting) -> None:
    said, code = await refused(hosting(), "hello")
    assert "text" in str(said["exception_message"]) and code == 1002
