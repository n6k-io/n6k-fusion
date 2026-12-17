"""`Server.handle(websocket, text=...)`: text frames on the socket SQL is on."""

import asyncio
import json

import pytest
import websockets
from helpers import SCAN, control_frame, hello_frame, recv
from n6k_fusion import PythonDatabase, Server, TextSession
from n6k_protocol import pack_frame
from providers import table_of
from test_authenticate import Hosting

PING = pack_frame({"t": 9, "id": 1})


async def echo(session: TextSession) -> None:
    async for message in session:
        await session.send(f"{session.context.get('sub')}: {message}")


async def greeted(ws: websockets.ClientConnection, *capabilities: str) -> list[str]:
    await ws.send(hello_frame("ann", ("crossing", *capabilities)))
    return (await recv(ws))[0]["capabilities"]  # type: ignore[no-any-return]


async def said(ws: websockets.ClientConnection) -> str | bytes:
    return await asyncio.wait_for(ws.recv(), 5)


async def test_text_and_sql_at_once(hosting: Hosting, database: PythonDatabase) -> None:
    database.table("main.items", lambda: table_of([(1, "served", 1.0, "x")] * 5000))
    host = hosting(authenticate=lambda token: {"sub": token}, text={"mcp": echo})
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


@pytest.mark.parametrize("offers", [[], ["jsonrpc"]], ids=["nothing", "another"])
async def test_client_that_did_not_offer_it(hosting: Hosting, offers: list[str]) -> None:
    started = []

    async def handler(session: TextSession) -> None:
        started.append(session)

    async with websockets.connect(f"ws://{hosting(text={'mcp': handler})}/ws") as ws:
        assert await greeted(ws, *offers) == ["crossing"]
        await ws.send("hello?")
        await ws.send(PING)
        assert (await recv(ws))[0]["t"] == 10
    assert started == []


async def test_handler_that_raises_ends_only_the_text(hosting: Hosting, caplog: pytest.LogCaptureFixture) -> None:
    async def raises(session: TextSession) -> None:
        async for message in session:
            raise RuntimeError(f"cannot answer {message}")

    async with websockets.connect(f"ws://{hosting(text={'jsonrpc': raises})}/ws") as ws:
        await greeted(ws, "jsonrpc")
        for n in range(300):
            await ws.send(f"m{n}")
            await asyncio.sleep(0)
        await ws.send(PING)
        assert (await recv(ws))[0]["t"] == 10
    assert "cannot answer m0" in caplog.text and "cannot answer m1" not in caplog.text


async def test_handler_is_cancelled_and_cannot_send_when_the_client_leaves(hosting: Hosting) -> None:
    outcome: list[str] = []

    async def handler(session: TextSession) -> None:
        try:
            async for _ in session:
                pass
        finally:
            try:
                await session.send("goodbye")
            except ConnectionError as exc:
                outcome.append(str(exc))

    async with websockets.connect(f"ws://{hosting(text={'mcp': handler})}/ws") as ws:
        await greeted(ws, "mcp")
        await ws.send("hi")
    for _ in range(100):
        if outcome:
            break
        await asyncio.sleep(0.01)
    assert outcome == ["the client has left"]


async def test_server_may_speak_first(hosting: Hosting) -> None:
    async def speaks(session: TextSession) -> None:
        await session.send("news")

    async with websockets.connect(f"ws://{hosting(text={'jsonrpc': speaks})}/ws") as ws:
        await greeted(ws, "jsonrpc")
        assert await said(ws) == "news"


async def test_too_many_messages_close_the_socket(hosting: Hosting) -> None:
    async def deaf(session: TextSession) -> None:
        await asyncio.sleep(60)

    async with websockets.connect(f"ws://{hosting(text={'mcp': deaf})}/ws") as ws:
        await greeted(ws, "mcp")
        with pytest.raises(websockets.ConnectionClosed) as closed:
            for n in range(256):
                await ws.send(f"m{n}")
            await ws.send(PING)
            assert (await recv(ws))[0]["t"] == 10
            await ws.send("one more")
            await said(ws)
        assert closed.value.rcvd is not None and closed.value.rcvd.code == 1008


@pytest.mark.parametrize("offers", [["mcp"], ["jsonrpc"], ["jsonrpc", "mcp"]], ids="+".join)
async def test_one_handler_for_both(hosting: Hosting, offers: list[str]) -> None:
    class Host:
        sessions = 0

        async def handler(self, session: TextSession) -> None:
            self.sessions += 1
            async for message in session:
                await session.send(f"{sorted(session.capabilities)} {message}")

    host = Host()
    async with websockets.connect(f"ws://{hosting(text={'mcp': host.handler, 'jsonrpc': host.handler})}/ws") as ws:
        granted = await greeted(ws, *offers)
        assert granted[0] == "crossing" and sorted(granted[1:]) == sorted(offers)
        for message in ("a", "b"):
            await ws.send(message)
            assert await said(ws) == f"{sorted(offers)} {message}"
    assert host.sessions == 1


async def other(session: TextSession) -> None:
    pass


@pytest.mark.parametrize(
    "text, why",
    [
        ({}, "handler for"),
        ({"soap": echo}, "soap"),
        ({"mcp": echo, "soap": echo}, "soap"),
        ({"mcp": echo, "jsonrpc": other}, "one handler"),
    ],
    ids=["none", "unknown", "one unknown", "different"],
)
async def test_handlers_that_are_refused(server: Server, text: dict[str, object], why: str) -> None:
    with pytest.raises(ValueError, match=why):
        await server.handle(None, text=text)  # type: ignore[arg-type]


async def test_request_to_a_handler_that_is_over_is_answered(hosting: Hosting) -> None:
    async def leaves(session: TextSession) -> None:
        return

    async with websockets.connect(f"ws://{hosting(text={'mcp': leaves})}/ws") as ws:
        await greeted(ws, "mcp")
        await asyncio.sleep(0.1)
        await ws.send(json.dumps({"jsonrpc": "2.0", "method": "note"}))
        await ws.send(json.dumps({"jsonrpc": "2.0", "id": 7, "method": "ask"}))
        answer = json.loads(await said(ws))
        assert answer["id"] == 7 and answer["error"]["code"] == -32603
