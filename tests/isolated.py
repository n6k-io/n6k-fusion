"""A server in a process of its own, for clients that may bring it down."""

import os
import signal
import subprocess
import sys
import threading
import time
from types import TracebackType

LIMIT_MB = 2048


class Isolated:
    """Killed if its memory passes LIMIT_MB."""

    def __init__(self, *arguments: str) -> None:
        self.process = subprocess.Popen(
            [sys.executable, __file__, *arguments], stdout=subprocess.PIPE, text=True, cwd=os.path.dirname(__file__)
        )
        assert self.process.stdout
        self.url = self.process.stdout.readline().strip()
        assert self.url, "the server did not start"
        self.peak_mb = 0.0
        self.too_big = False
        threading.Thread(target=self._watch, daemon=True).start()

    def memory_mb(self) -> float:
        said = subprocess.run(["ps", "-o", "rss=", "-p", str(self.process.pid)], capture_output=True, text=True).stdout
        return int(said or 0) / 1024

    def _watch(self) -> None:
        while self.process.poll() is None:
            self.peak_mb = max(self.peak_mb, self.memory_mb())
            if self.peak_mb > LIMIT_MB:
                self.too_big = True
                self.process.kill()
            time.sleep(0.02)

    def fate(self) -> str:
        """Why it is gone, or ``""`` if it is not."""
        if self.too_big:
            return f"the server passed {LIMIT_MB} MB"
        if (code := self.process.poll()) is not None:
            return f"the server died: {signal.Signals(-code).name if code < 0 else code}"
        return ""

    def __enter__(self) -> "Isolated":
        return self

    def __exit__(self, kind: type[BaseException] | None, error: BaseException | None, at: TracebackType | None) -> None:
        self.process.kill()
        self.process.wait()


def main(what: str = "python") -> None:
    import uvicorn
    from starlette.applications import Starlette
    from starlette.routing import WebSocketRoute

    from conftest import _free_port
    from n6k_fusion import Database, Server
    from test_postgres import postgres
    from test_wire import SCAN_ITEMS

    server = Server()
    if what == "postgres":
        server.add("db", postgres(main__items={"select": True, "insert": True}))
    else:
        database = Database()
        database.table("main.items", lambda: SCAN_ITEMS, primary_keys=["id"], on_insert=lambda rows: None)
        server.add("db", database)
    port = _free_port()

    async def started() -> None:
        print(f"127.0.0.1:{port}", flush=True)

    class Announcing(uvicorn.Server):
        async def startup(self, sockets: object = None) -> None:
            await super().startup()
            await started()

    app = Starlette(routes=[WebSocketRoute("/ws", server.serve)])
    Announcing(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="critical")).run()


if __name__ == "__main__":
    main(*sys.argv[1:])
