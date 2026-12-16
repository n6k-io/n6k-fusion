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

`app.py` serves a Parquet file, and each client reads only the rows of its tenant:

```python
import pyarrow as pa
import pyarrow.parquet as pq
from n6k_fusion import Files, Server
from starlette.applications import Starlette
from starlette.routing import WebSocketRoute
from starlette.websockets import WebSocket

pq.write_table(pa.table({"id": [1, 2, 3], "tenant": [1, 2, 1]}), "events.parquet")

server = Server()
server.add("db", Files({"main.events": "events.parquet"}, grants={"main.events": {"select": "tenant = $tenant"}}))


def authenticate(token: str) -> dict[str, object]:
    if token != "secret":
        raise PermissionError("unknown token")
    return {"tenant": 1}


async def ws(websocket: WebSocket) -> None:
    await server.serve(websocket, authenticate=authenticate)


app = Starlette(routes=[WebSocketRoute("/ws", ws)])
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

## Security

See [SECURITY.md](https://github.com/n6k-io/n6k-fusion/blob/main/SECURITY.md) for the threat model.

## License

MIT
