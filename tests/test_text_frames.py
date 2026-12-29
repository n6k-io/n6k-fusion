"""`Server.handle(websocket, on_session=..., on_text=..., on_method=...)`: text frames on the socket SQL is on."""

import asyncio
import json
import logging
import threading
from queue import SimpleQueue
from typing import Any

import pytest
import websockets
from helpers import HANGS_S, SCAN, Hosting, Logs, control_frame, hello_frame, recv
from n6k_fusion import PythonDatabase, RpcError, Server, TextSession
from n6k_protocol import pack_frame
from providers import table_of

PING = pack_frame({"t": 9, "id": 1})


async def echo(session: TextSession, frame: str) -> None:
    await session.send(f"{session.context.get('sub')}: {frame}")


async def greeted(ws: websockets.ClientConnection, *capabilities: str) -> list[str]:
    await ws.send(hello_frame("ann", ("crossing", *capabilities)))
    return (await recv(ws))[0]["capabilities"]  # type: ignore[no-any-return]


async def said(ws: websockets.ClientConnection) -> str | bytes:
    return await asyncio.wait_for(ws.recv(), HANGS_S)


async def answer(ws: websockets.ClientConnection) -> dict[str, Any]:
    message = await said(ws)
    assert isinstance(message, str)
    return json.loads(message)  # type: ignore[no-any-return]


def request(method: str, params: object = None, id: int | None = None) -> str:
    sent: dict[str, object] = {"jsonrpc": "2.0", "method": method, "params": params}
    if id is not None:
        sent["id"] = id
    return json.dumps(sent)


async def test_text_and_sql_at_once(hosting: Hosting, database: PythonDatabase) -> None:
    database.table("main.items", lambda: table_of([(1, "served", 1.0, "x")] * 5000))
    host = hosting(authenticate=lambda token: {"sub": token}, on_text=echo, capabilities=("mcp",))
    async with websockets.connect(f"ws://{host}/ws") as ws:
        assert await greeted(ws, "mcp", "jsonrpc") == ["crossing", "mcp"]
        await ws.send(pack_frame({"t": 15, "ns": 1, "catalog": "db", "capabilities": []}))
        assert (await recv(ws))[0]["t"] == 16
        await ws.send(pack_frame({"t": 20, "ns": 1, "link": 1}))
        plan = control_frame(f"PLAN\n1\n1\n0\n{json.dumps(SCAN)}")
        await ws.send(pack_frame({"t": 24, "ns": 1, "link": 1, "stream": 0, "fin": True}, plan))
        for n in range(20):
            await ws.send(f"message {n}")
        texts: list[str] = []
        ended = False
        while not (ended and len(texts) == 20):
            message = await said(ws)
            if isinstance(message, str):
                texts.append(message)
            else:
                ended |= message[:20].find(b"\xa1t\x17") >= 0
        assert texts == [f"ann: message {n}" for n in range(20)]


@pytest.mark.parametrize("offers", [[], ["jsonrpc"], ["mcp"], ["jsonrpc", "mcp"]], ids=lambda o: "+".join(o) or "none")
async def test_on_session_once_for_every_client(hosting: Hosting, offers: list[str]) -> None:
    sessions: list[TextSession] = []
    begun = threading.Event()

    async def on_session(session: TextSession) -> None:
        sessions.append(session)
        begun.set()

    async with websockets.connect(f"ws://{hosting(context={'sub': 'ann'}, on_session=on_session)}/ws") as ws:
        granted = await greeted(ws, *offers)
        assert sorted(granted[1:]) == sorted(offers)
        await ws.send(PING)
        assert (await recv(ws))[0]["t"] == 10
        assert await asyncio.to_thread(begun.wait, HANGS_S)
        await ws.send(PING)
        assert (await recv(ws))[0]["t"] == 10
    assert len(sessions) == 1
    assert sessions[0].context == {"sub": "ann"} and sessions[0].capabilities == frozenset(offers)


async def test_client_that_did_not_offer_text_cannot_be_sent_to(hosting: Hosting) -> None:
    outcome: SimpleQueue[str] = SimpleQueue()
    frames: list[str] = []

    async def on_session(session: TextSession) -> None:
        for send in (session.send("hi"), session.notify("hi")):
            try:
                await send
            except ConnectionError as exc:
                outcome.put(str(exc))

    async def on_text(session: TextSession, frame: str) -> None:
        frames.append(frame)

    async with websockets.connect(f"ws://{hosting(on_session=on_session, on_text=on_text)}/ws") as ws:
        assert await greeted(ws) == ["crossing"]
        for _ in range(2):
            assert await asyncio.to_thread(outcome.get, timeout=HANGS_S) == "the client did not ask for text"
        await ws.send("hello?")
        await ws.send(PING)
        assert (await recv(ws))[0]["t"] == 10
    assert frames == []


async def test_on_session_is_cancelled_and_cannot_send_when_the_client_leaves(hosting: Hosting) -> None:
    outcome: SimpleQueue[str] = SimpleQueue()

    async def on_session(session: TextSession) -> None:
        try:
            await asyncio.Future()
        finally:
            try:
                await session.notify("goodbye")
            except ConnectionError as exc:
                outcome.put(str(exc))

    async with websockets.connect(f"ws://{hosting(on_session=on_session)}/ws") as ws:
        await greeted(ws, "jsonrpc")
        await ws.send(PING)
        assert (await recv(ws))[0]["t"] == 10
    assert await asyncio.to_thread(outcome.get, timeout=HANGS_S) == "the client has left"


async def test_server_may_speak_first(hosting: Hosting) -> None:
    async def on_session(session: TextSession) -> None:
        await session.notify("news", {"n": 1})
        await session.send("plain")

    async with websockets.connect(f"ws://{hosting(on_session=on_session)}/ws") as ws:
        await greeted(ws, "jsonrpc")
        assert await answer(ws) == {"jsonrpc": "2.0", "method": "news", "params": {"n": 1}}
        assert await said(ws) == "plain"


async def test_methods_answer_requests_and_not_notifications(hosting: Hosting) -> None:
    noted: list[object] = []

    async def add(session: TextSession, params: Any) -> int:
        return params["a"] + params["b"]  # type: ignore[no-any-return]

    def note(session: TextSession, params: Any) -> None:
        noted.append(params)

    async with websockets.connect(f"ws://{hosting(on_method={'add': add, 'note': note})}/ws") as ws:
        await greeted(ws, "jsonrpc")
        await ws.send(request("note", [1]))
        await ws.send(request("add", {"a": 1, "b": 2}, id=7))
        assert await answer(ws) == {"jsonrpc": "2.0", "id": 7, "result": 3}
        await ws.send(request("add", {"a": 2, "b": 2}, id=8))
        assert await answer(ws) == {"jsonrpc": "2.0", "id": 8, "result": 4}
    assert noted == [[1]]


async def test_a_slow_method_does_not_hold_up_others(hosting: Hosting) -> None:
    async def slow(session: TextSession, params: Any) -> str:
        await asyncio.Event().wait()
        return "slow"

    async def fast(session: TextSession, params: Any) -> str:
        return "fast"

    async with websockets.connect(f"ws://{hosting(on_method={'slow': slow, 'fast': fast})}/ws") as ws:
        await greeted(ws, "jsonrpc")
        await ws.send(request("slow", id=1))
        await ws.send(request("fast", id=2))
        assert await answer(ws) == {"jsonrpc": "2.0", "id": 2, "result": "fast"}


async def test_method_that_raises_is_an_internal_error(hosting: Hosting, caplog: pytest.LogCaptureFixture) -> None:
    async def fails(session: TextSession, params: Any) -> None:
        raise RuntimeError("cannot answer")

    async with websockets.connect(f"ws://{hosting(on_method={'fails': fails})}/ws") as ws:
        await greeted(ws, "jsonrpc")
        await ws.send(request("fails", id=1))
        reply = await answer(ws)
        assert reply["id"] == 1 and reply["error"]["code"] == -32603
        assert "cannot answer" not in json.dumps(reply)
        await ws.send(PING)
        assert (await recv(ws))[0]["t"] == 10
    assert "cannot answer" in caplog.text


async def test_method_that_raises_rpc_error_is_answered_with_it(
    hosting: Hosting, caplog: pytest.LogCaptureFixture, logs: Logs
) -> None:
    async def refuses(session: TextSession, params: Any) -> None:
        if params == "data":
            raise RpcError("no such item", code=4, data={"item": 1})
        raise RpcError("refused")

    caplog.set_level(logging.DEBUG, logger="n6k_fusion")
    async with websockets.connect(f"ws://{hosting(on_method={'refuses': refuses})}/ws") as ws:
        await greeted(ws, "jsonrpc")
        await ws.send(request("refuses", "data", id=1))
        assert (await answer(ws))["error"] == {"code": 4, "message": "no such item", "data": {"item": 1}}
        await ws.send(request("refuses", id=2))
        assert (await answer(ws))["error"] == {"code": -32000, "message": "refused"}
        await ws.send(request("refuses"))
        await asyncio.to_thread(logs.wait_for, "for a notification")
    assert all(record.levelno == logging.DEBUG for record in caplog.records if "refuse" in record.getMessage())


async def test_unknown_method_without_on_text(hosting: Hosting) -> None:
    async with websockets.connect(f"ws://{hosting(on_method={})}/ws") as ws:
        await greeted(ws, "jsonrpc")
        await ws.send(request("nothing"))
        await ws.send(request("nothing", id=3))
        reply = await answer(ws)
        assert reply["id"] == 3 and reply["error"]["code"] == -32601


async def test_on_text_gets_every_frame_and_unknown_methods_are_its_own(hosting: Hosting) -> None:
    frames: list[str] = []

    async def on_text(session: TextSession, frame: str) -> None:
        frames.append(frame)

    async def known(session: TextSession, params: Any) -> str:
        return "known"

    async with websockets.connect(f"ws://{hosting(on_text=on_text, on_method={'known': known})}/ws") as ws:
        await greeted(ws, "mcp")
        sent = ["plain", request("unknown", id=1), request("known", id=2)]
        for frame in sent:
            await ws.send(frame)
        assert await answer(ws) == {"jsonrpc": "2.0", "id": 2, "result": "known"}
    assert frames == sent


async def test_on_text_that_raises_is_logged_and_text_goes_on(hosting: Hosting, logs: Logs) -> None:
    async def raises(session: TextSession, frame: str) -> None:
        raise RuntimeError(f"cannot answer {frame}")

    async with websockets.connect(f"ws://{hosting(on_text=raises)}/ws") as ws:
        await greeted(ws, "jsonrpc")
        for n in range(3):
            await ws.send(f"m{n}")
        await ws.send(PING)
        assert (await recv(ws))[0]["t"] == 10
        for n in range(3):
            await asyncio.to_thread(logs.wait_for, f"cannot answer m{n}")


async def test_a_method_notifies_another_client(hosting: Hosting) -> None:
    peers: set[TextSession] = set()
    joined, left = threading.Semaphore(0), threading.Semaphore(0)

    async def on_session(session: TextSession) -> None:
        peers.add(session)
        joined.release()
        try:
            await asyncio.Future()
        finally:
            peers.discard(session)
            left.release()

    async def submit(session: TextSession, params: Any) -> dict[str, bool]:
        for peer in peers - {session}:
            await peer.notify("collab.update", params)
        return {"ok": True}

    host = hosting(
        authenticate=lambda token: {"sub": token}, on_session=on_session, on_method={"collab.submit": submit}
    )
    async with websockets.connect(f"ws://{host}/ws") as a, websockets.connect(f"ws://{host}/ws") as b:
        await greeted(a, "jsonrpc")
        await greeted(b, "jsonrpc")
        assert await asyncio.to_thread(lambda: all(joined.acquire(timeout=HANGS_S) for _ in range(2)))
        await a.send(request("collab.submit", {"x": 1}, id=1))
        assert await answer(a) == {"jsonrpc": "2.0", "id": 1, "result": {"ok": True}}
        assert await answer(b) == {"jsonrpc": "2.0", "method": "collab.update", "params": {"x": 1}}
    assert await asyncio.to_thread(lambda: all(left.acquire(timeout=HANGS_S) for _ in range(2)))
    assert not peers


async def test_nothing_is_granted_without_callbacks(hosting: Hosting) -> None:
    async with websockets.connect(f"ws://{hosting()}/ws") as ws:
        assert await greeted(ws, "mcp", "jsonrpc") == ["crossing"]


async def test_too_many_frames_close_the_socket(hosting: Hosting) -> None:
    taken = threading.Event()

    async def deaf(session: TextSession, frame: str) -> None:
        taken.set()
        await asyncio.Event().wait()

    async with websockets.connect(f"ws://{hosting(on_text=deaf)}/ws") as ws:
        await greeted(ws, "mcp")
        await ws.send("taken")
        assert await asyncio.to_thread(taken.wait, HANGS_S)
        for n in range(256):
            await ws.send(f"m{n}")
        await ws.send(PING)
        assert (await recv(ws))[0]["t"] == 10
        with pytest.raises(websockets.ConnectionClosed) as closed:
            await ws.send("one more")
            await said(ws)
        assert closed.value.rcvd is not None and closed.value.rcvd.code == 1008


@pytest.mark.parametrize(
    "options, raised, why",
    [
        ({"capabilities": ("soap",)}, ValueError, "soap"),
        ({"on_method": {"m": 1}}, TypeError, "callable"),
        ({"on_method": {1: echo}}, TypeError, "str"),
    ],
    ids=["unknown capability", "not callable", "not named"],
)
async def test_options_that_are_refused(
    server: Server, options: dict[str, object], raised: type[Exception], why: str
) -> None:
    with pytest.raises(raised, match=why):
        await server.handle(None, **options)  # type: ignore[arg-type]
