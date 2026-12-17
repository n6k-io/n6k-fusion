# n6k-fusion

Serve Postgres, Parquet files, Python functions and other n6k servers to DuckDB clients, with grants for each client.

## Install

```bash
pip install n6k-fusion
```

Needs Python 3.14 or later.

## Example

```python
# app.py
from n6k_fusion import PythonDatabase, Server
from starlette.applications import Starlette
from starlette.routing import WebSocketRoute

db = PythonDatabase()


@db.table("events", grants={"select": "tenant = $tenant"})
def events():
    return {"id": [1, 2, 3], "tenant": [1, 2, 1]}


server = Server()
server.add("db", db)


def authenticate(token):
    if token != "secret":
        raise PermissionError("unknown token")
    return {"tenant": 1}


async def ws(websocket):
    await server.handle(websocket, authenticate=authenticate)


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

## Links

- [Security](https://github.com/n6k-io/n6k-fusion/blob/main/SECURITY.md)
- [License](https://github.com/n6k-io/n6k-fusion/blob/main/LICENSE) (MIT)
