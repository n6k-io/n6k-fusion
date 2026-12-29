"""``N6kRemote``: its connections."""

import asyncio
from collections.abc import Callable

import pytest
from helpers import EVERYTHING, HANGS_S, Cut, Hosted, connect, run_within, wait_until_open
from n6k_fusion import N6kRemote, Server, Unavailable
from n6k_remotes import Kept, functions


def test_token(
    remote_hosts: Callable[[Server], str], server: Server, host: str, caplog: pytest.LogCaptureFixture
) -> None:
    def authenticate(token: str) -> dict[str, object]:
        if token != "s3cret":
            raise PermissionError(f"{token} is no one")
        return {"sub": "fusion"}

    remote = Server()
    provided = functions()
    provided.set_grants({"main.items": {"select": "id = 1 AND $sub = 'fusion'"}})
    remote.add("src", provided)
    url = remote_hosts(Hosted(remote, authenticate=authenticate))  # type: ignore[arg-type]
    server.add("d", N6kRemote(url, token="s3cret").provider("src", grants=EVERYTHING))
    assert run_within(connect(host, "ann/1"), "SELECT id FROM d.items") == [(1,)]
    with pytest.raises(ValueError, match="<token> is no one") as refused:
        server.add("e", N6kRemote(url, token="wr0ng").provider("src", grants=EVERYTHING))
        wait_until_open(server)
    assert "wr0ng" not in str(refused.value) + caplog.text


def test_what_cannot_be_connected_to(url: str, server: Server) -> None:
    for bad in ("http://host", "host", ""):
        with pytest.raises(ValueError, match="n6k url"):
            N6kRemote(bad)
    with pytest.raises(ValueError, match="cannot be reached"):
        server.add("d", N6kRemote("n6k://127.0.0.1:1").provider("src", grants=EVERYTHING))
        wait_until_open(server)
    server.remove("d")
    with pytest.raises(ValueError, match="nope"):
        server.add("d", N6kRemote(url).provider("nope", grants=EVERYTHING))
        wait_until_open(server)


async def test_a_session_on_a_remote_that_is_not_there(
    remote_hosts: Callable[[Server], str], through: Callable[[str], Cut]
) -> None:
    remote, server = Server(), Server()
    remote.add("src", Kept().functions)
    cut = through(remote_hosts(remote))
    server.add("d", N6kRemote(cut.url).provider("src", grants=EVERYTHING))
    await server.wait_until_open()
    cut.open = False
    cut.cut()
    async with server.session() as s:
        with pytest.raises(Unavailable, match="cannot be reached"):
            await s.query("SELECT * FROM d.main.items")


async def test_a_remote_lost_during_commit(
    remote_hosts: Callable[[Server], str], through: Callable[[str], Cut]
) -> None:
    remote, server = Server(), Server()
    remote.add("src", Kept().functions)
    cut = through(remote_hosts(remote))
    server.add("d", N6kRemote(cut.url).provider("src", grants=EVERYTHING))
    await server.wait_until_open()
    async with server.session() as s:
        await s.execute("INSERT INTO d.main.items (id) VALUES (6)")
        cut.held.clear()
        cut.flows.clear()
        committing = asyncio.ensure_future(s.commit())
        assert await asyncio.to_thread(cut.held.wait, HANGS_S)
        cut.cut()
        with pytest.raises(Unavailable, match="lost during COMMIT.*may or may not be saved"):
            await committing


def test_through_a_server(url: str, server: Server, host: str) -> None:
    inner = Server()
    inner.add("a", N6kRemote(url).provider("src", grants={"main.items": {"select": "cat = 'x'"}}))
    through = inner.provider("a")
    through.set_grants({"*": {"select": "id > 1"}})
    server.add("d", through)
    assert run_within(connect(host, "ann/1"), "SELECT id FROM d.items") == [(3,)]
