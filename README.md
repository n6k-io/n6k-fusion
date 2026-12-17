# n6k-fusion

Serve Postgres, Parquet files, Python functions and other n6k servers to DuckDB clients over the n6k protocol, with
grants on tables, rows and verbs. Built on [DataFusion](https://datafusion.apache.org/).

## Install

```bash
pip install n6k-fusion
```

Needs Python 3.14 or later. There are wheels for Linux (x86_64, aarch64; glibc 2.28 or later), macOS (arm64) and
Windows (x86_64). Anywhere else pip builds it from source, which needs Rust and `protoc`.

## Example

`app.py` serves a Python function as a table, and each client reads only the rows of its tenant:

```python
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from n6k_fusion import PythonDatabase, Server
from starlette.applications import Starlette
from starlette.routing import WebSocketRoute
from starlette.websockets import WebSocket

db = PythonDatabase()


@db.table("events", returns={"id": int, "tenant": int}, grants={"select": "tenant = $tenant"})
def events():
    return {"id": [1, 2, 3], "tenant": [1, 2, 1]}


server = Server()
server.add("db", db)


def authenticate(token: str) -> dict[str, object]:
    if token != "secret":
        raise PermissionError("unknown token")
    return {"tenant": 1}


async def ws(websocket: WebSocket) -> None:
    await server.handle(websocket, authenticate=authenticate)


@asynccontextmanager
async def lifespan(app: Starlette) -> AsyncIterator[None]:
    await server.wait_until_open()
    yield


app = Starlette(routes=[WebSocketRoute("/ws", ws)], lifespan=lifespan)
```

```bash
pip install "uvicorn[standard]"
uvicorn app:app
```

From DuckDB, with the n6k extension loaded:

```sql
ATTACH 'n6k://localhost:8000' AS db (TYPE n6k, TOKEN 'secret');
SELECT * FROM db.main.events;
```

`add` starts opening a database and returns. `wait_until_open` waits until all are open, and raises if one could not be, so the
app does not start without it. A client that attaches to one that is still opening waits for it.

The function is called once, and its rows kept until a write hook runs or `events.clear()` is called. With `cache=False`
it is called for each read. It may return numpy arrays, or a pyarrow or Polars table, but needs none of them.

## Security

See [SECURITY.md](https://github.com/n6k-io/n6k-fusion/blob/main/SECURITY.md) for the threat model.

## License

MIT
