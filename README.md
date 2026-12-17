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

## Standalone server

`n6k-fusion` is one executable, without Python, that serves Postgres, Parquet files and other n6k servers. There are
releases for Linux (x86_64, aarch64; glibc 2.36 or later) and macOS (arm64):

```bash
curl -fsSL https://n6k-io.github.io/n6k-fusion/get.sh | sh
n6k-fusion --connections connections.yml --perms perms.yml --api-key secret
```

`connections.yml` says what to serve, each under the name a client attaches. `${NAME}` is an environment variable:

```yaml
shop:
  postgres: "postgres://n6k:${SHOP_PASSWORD}@db:5432/shop"
  schema_refresh: listen
crm:
  postgres: { host: db, database: crm, user: n6k, password: "${CRM_PASSWORD}" }
  schema_refresh: 30s
lake:
  files: { events: ./events.parquet }
partner:
  n6k: { url: "n6ks://partner.example.com", token: "${PARTNER_TOKEN}", catalog: app }
```

`perms.yml` says what clients may do with it, and names the same catalogs:

```yaml
catalogs:
  shop:
    tables:
      public.orders:
        select: "tenant = $tenant"
        update: { using: "status = 'open'", check: "amount > 0" }
        description: "One row per order"
  # crm, lake and partner too
```

`$tenant` is a claim of the client's JWT, so it needs `--oidc-issuer-url` and `--oidc-audience` in place of `--api-key`.
Agents read the descriptions by MCP, on the same socket.

It listens at once, and a client that attaches a database that is still opening waits for it. One that cannot be opened
is logged and tried again, while the others are served. `--check` opens them all, says what is wrong, and exits.

`schema_refresh` is how a change to a Postgres schema is noticed: `listen`, the default, needs an event trigger, and the
log has the SQL to make it; an interval looks that often; `off` waits for a `SIGHUP`, which reads both files and every
schema again.

It does not serve TLS: put a proxy in front of it.

## Links

- [Security](https://github.com/n6k-io/n6k-fusion/blob/main/SECURITY.md)
- [License](https://github.com/n6k-io/n6k-fusion/blob/main/LICENSE) (MIT)
