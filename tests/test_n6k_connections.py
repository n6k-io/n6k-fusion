"""``N6kRemote``: its connections, and what it hears of changes."""

import asyncio
import contextlib
import gc
import logging
import re
import socket
import threading
from collections.abc import Callable, Iterator

import duckdb
import psycopg
import pytest
from helpers import EVERYTHING, Hosted, add_postgres, connect, run_within, wait_until_open
from n6k_fusion import N6kRemote, Server, Unavailable
from n6k_fusion.n6k import _listen
from n6k_remotes import ALL_ROWS, DATA, Kept, assert_eventually_equals, functions


class Cut:
    """Stands between this server and a remote: the connections through it can be cut, or stalled."""

    def __init__(self, url: str) -> None:
        self.to = url.removeprefix("n6k://").partition("/")
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.sockets: list[socket.socket] = []
        self.flows = threading.Event()
        self.flows.set()
        self.held = threading.Event()
        self.open = True
        threading.Thread(target=self.accept, daemon=True).start()
        self.url = f"n6k://127.0.0.1:{self.listener.getsockname()[1]}/{self.to[2]}"

    def accept(self) -> None:
        while True:
            try:
                near, _ = self.listener.accept()
            except OSError:
                return
            if not self.open:
                near.close()
                continue
            address, _, port = self.to[0].partition(":")
            far = socket.create_connection((address, int(port)))
            self.sockets += [near, far]
            for one, other in ((near, far), (far, near)):
                threading.Thread(target=self.forward, args=(one, other), daemon=True).start()

    def forward(self, one: socket.socket, other: socket.socket) -> None:
        try:
            while data := one.recv(1 << 16):
                if not self.flows.is_set():
                    self.held.set()
                self.flows.wait()
                other.sendall(data)
        except OSError:
            pass
        finally:
            for end in (one, other):
                with contextlib.suppress(OSError):
                    end.shutdown(socket.SHUT_RDWR)

    def cut(self) -> None:
        for end in self.sockets:
            with contextlib.suppress(OSError):
                end.shutdown(socket.SHUT_RDWR)
        self.sockets.clear()


@pytest.fixture
def through() -> Iterator[Callable[[str], Cut]]:
    made: list[Cut] = []

    def through(url: str) -> Cut:
        made.append(Cut(url))
        return made[-1]

    yield through
    for cut in made:
        cut.flows.set()
        cut.listener.close()
        cut.cut()


def tables(client: duckdb.DuckDBPyConnection) -> list[object]:
    found = run_within(client, "SELECT table_name FROM duckdb_tables() WHERE database_name = 'd' ORDER BY 1")
    return [row[0] for row in found]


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


def cut_until_noticed(cut: Cut, caplog: pytest.LogCaptureFixture) -> None:
    def sockets(said: str) -> set[str]:
        return set(re.findall(rf"socket (\d+): {said}", caplog.text))

    connected = sockets("connect done")
    assert connected - sockets("over")
    cut.cut()
    assert_eventually_equals(lambda: connected - sockets("over"), set())


def test_lost_connection(
    url: str, server: Server, host: str, through: Callable[[str], Cut], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, "n6k_fusion")
    cut = through(url)
    server.add("d", N6kRemote(cut.url).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    count = "SELECT count(*) FROM d.items"
    assert run_within(client, count) == [(5,)]
    assert "sync of src: done" not in caplog.text
    cut_until_noticed(cut, caplog)
    assert run_within(client, count) == [(5,)]
    # A cut during the sync has clients refused until the next.
    assert_eventually_equals(lambda: "sync of src: done" in caplog.text, True)
    client.execute("BEGIN")
    run_within(client, "INSERT INTO d.items (id) VALUES (6)")
    cut_until_noticed(cut, caplog)
    with pytest.raises(duckdb.Error, match="COMMIT.*may or may not|cannot be reached"):
        client.execute("COMMIT")
    assert run_within(client, count) == [(5,)]


def test_commit_elsewhere_when_a_remote_it_read_is_lost(
    url: str,
    server: Server,
    host: str,
    through: Callable[[str], Cut],
    admin: psycopg.Connection,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, "n6k_fusion.remote")
    cut = through(url)
    server.add("d", N6kRemote(cut.url).provider("src", grants=EVERYTHING))
    add_postgres(server, "pg", public__users=ALL_ROWS)
    client = connect(host, "ann/1")
    client.execute(f"ATTACH 'n6k://{host}/ann/1' AS pg (TYPE n6k)")
    client.execute("BEGIN")
    assert run_within(client, "SELECT count(*) FROM d.items") == [(5,)]
    run_within(client, "INSERT INTO pg.public.users VALUES (9, 'ida', 1)")
    cut_until_noticed(cut, caplog)
    client.execute("COMMIT")
    assert admin.execute("SELECT count(*) FROM public.users").fetchone() == (4,)


def test_remote_changes_are_heard(
    server: Server, host: str, remote_hosts: Callable[[Server], str], caplog: pytest.LogCaptureFixture
) -> None:
    functions, remote = Kept().functions, Server()
    remote.add("src", functions)
    server.add("d", N6kRemote(remote_hosts(remote)).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    assert tables(client) == ["items", "orders"]
    functions.table("main.more", lambda: DATA["items"])
    assert_eventually_equals(lambda: tables(client), ["items", "more", "orders"])
    functions.set_grants({"main.items": {"select": "id = 1"}})
    assert_eventually_equals(lambda: tables(client), ["items"])
    assert run_within(client, "SELECT id FROM d.items") == [(1,)]
    assert_eventually_equals(lambda: "not serving main.more: it is gone" in caplog.text, True)
    remote.remove("src")
    assert_eventually_equals(lambda: "could not be brought up to date" in caplog.text, True)
    assert tables(client) == ["items"]
    with pytest.raises(duckdb.Error, match='"d" is unavailable: its remote n6k server says: .*no database named src'):
        run_within(client, "SELECT id FROM d.items")
    functions.set_grants(EVERYTHING)
    remote.add("src", functions)
    assert_eventually_equals(lambda: tables(client), ["items", "more", "orders"])
    assert run_within(client, "SELECT count(*) FROM d.items") == [(5,)]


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
        assert await asyncio.to_thread(cut.held.wait, 10)
        cut.cut()
        with pytest.raises(Unavailable, match="lost during COMMIT.*may or may not be saved"):
            await committing


def test_changes_while_the_remote_is_not_there(
    server: Server,
    host: str,
    remote_hosts: Callable[[Server], str],
    through: Callable[[str], Cut],
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, "n6k_fusion")
    functions, remote = Kept().functions, Server()
    remote.add("src", functions)
    cut = through(remote_hosts(remote))
    server.add("d", N6kRemote(cut.url).provider("src", grants=EVERYTHING))
    client = connect(host, "ann/1")
    assert tables(client) == ["items", "orders"]
    cut.open = False
    cut_until_noticed(cut, caplog)
    functions.table("main.more", lambda: DATA["items"])
    with pytest.raises(duckdb.Error, match='IO Error: "d" is unavailable: its remote n6k server cannot be reached'):
        run_within(client, "SELECT count(*) FROM d.items")
    cut.open = True
    assert_eventually_equals(lambda: tables(client), ["items", "more", "orders"], 15)
    cut.open = False
    cut.cut()
    remote.remove("src")
    cut.open = True

    def why_not() -> str:
        with pytest.raises(duckdb.Error) as refused:
            run_within(client, "SELECT count(*) FROM d.items")
        return str(refused.value)

    assert_eventually_equals(lambda: "no database named src" in why_not(), True, 15)
    assert tables(client) == ["items", "more", "orders"]


def test_failed_sync_refuses_clients_until_one_succeeds(
    server: Server, host: str, remote_hosts: Callable[[Server], str], monkeypatch: pytest.MonkeyPatch
) -> None:
    remote = Server()
    remote.add("src", Kept().functions)
    provider = N6kRemote(remote_hosts(remote)).provider("src", grants=EVERYTHING)
    server.add("d", provider)
    count = "SELECT count(*) FROM d.items"
    client = connect(host, "ann/1")
    assert run_within(client, count) == [(5,)]

    def broken(*_: object) -> None:
        raise RuntimeError("broken")

    with monkeypatch.context() as patched:
        patched.setattr(provider._backend, "replace", broken)
        with pytest.raises(RuntimeError, match="broken"):
            provider.sync()  # type: ignore[attr-defined]
    with pytest.raises(duckdb.Error, match="d: RuntimeError: broken"):
        run_within(client, count)
    provider.sync()  # type: ignore[attr-defined]
    assert run_within(client, count) == [(5,)]


def test_through_a_server(url: str, server: Server, host: str) -> None:
    inner = Server()
    inner.add("a", N6kRemote(url).provider("src", grants={"main.items": {"select": "cat = 'x'"}}))
    through = inner.provider("a")
    through.set_grants({"*": {"select": "id > 1"}})
    server.add("d", through)
    assert run_within(connect(host, "ann/1"), "SELECT id FROM d.items") == [(3,)]


def test_connections_end_with_it(server: Server, remote_hosts: Callable[[Server], str]) -> None:
    # Those of remotes of other tests end with them.
    before = set(threading.enumerate())
    remote = Server()
    remote.add("src", functions())
    n6k = N6kRemote(remote_hosts(remote))
    server.add("d", n6k.provider("src", grants=EVERYTHING))
    wait_until_open(server)
    listening = [t for t in set(threading.enumerate()) - before if getattr(t, "_target", None) is _listen]
    assert listening
    server.remove("d")
    del n6k
    gc.collect()
    for thread in listening:
        thread.join(timeout=5)
        assert not thread.is_alive()
