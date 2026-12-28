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

`connections.yml` says what to serve: each of `catalogs` under the name a client attaches. `${NAME}` is an environment
variable:

```yaml
auth:
  s3: { region: us-east-1, access_key_id: "${S3_KEY}", secret_access_key: "${S3_SECRET}" }
  dropbox: { app_key: "${DBX_KEY}", app_secret: "${DBX_SECRET}", refresh_token: "${DBX_REFRESH}" }

sources:
  pg:
    postgres: "postgres://n6k:${PG_PASSWORD}@db:5432"
    schema_refresh: listen
  partner:
    n6k: { url: "n6ks://partner.example.com", token: "${PARTNER_TOKEN}" }
  warehouse:
    duckdb:
      path: ./warehouse.duckdb
      sql: ./boot.sql
      secrets:
        s3: { type: s3, key_id: "${S3_KEY}", secret: "${S3_SECRET}", region: us-east-1 }

catalogs:
  shop: pg.shop
  crm: pg.crm
  app: partner.app
  sales: warehouse
  archive: warehouse.archive
  lake:
    files: { events: ./events.parquet, deals: "s3://bucket/deals.parquet" }
  billing:
    postgres: { host: billing, database: billing, user: n6k, password: "${BILLING_PASSWORD}" }
    schema_refresh: 30s
  legacy:
    mysql: "mysql://n6k:${MYSQL_PASSWORD}@legacy:3306"
```

A catalog is written in place, or names a source and its catalog there: a Postgres database, a catalog of an n6k
server, or a catalog of a DuckDB database. A source that names one itself, such as `postgres://…/shop`, may be named
alone. Files read `s3://` and `dropbox://` with the credentials in `auth`.

`duckdb` is a database this server holds, in `path` or, without one, in memory; `read_only: true` serves it for reading
only. Its `secrets` are made, then `sql` is run as it is: it may `ATTACH` other databases, which are its other
catalogs. Named alone, as `sales` is, it is the catalog of `path`. DuckDB runs what is read and written of it, in a
transaction of its own for each client's.

`mysql` is a MySQL server, served for reading only: each database the user may see is a schema of the catalog, so
`legacy.shop.orders` is the table `orders` of its database `shop`. Its schema is read once, when the server starts.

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

It opens every database before it listens. If any cannot be served as the files say, it says all that is wrong and exits.
`--check` does that and no more.

A database that goes down later keeps its tables: queries on it fail with an error that says so, until it is back. With
`max_downtime: 10m` beside `postgres` or `n6k`, the server exits once it has been down for that long, and will not start
again until it is back. A table that is dropped is no longer served, unless it is granted by name: then, like one that
its grant no longer fits, it stays listed, and queries on it fail with an error. While its schema cannot be read again,
or changes to it would go unheard, queries on all of it fail with an error that says so.

`schema_refresh` is how a change to a Postgres schema is noticed: `listen`, the default, needs an event trigger, and the
log has the SQL to make it; an interval looks that often; `off` reads it once, at start. A change to either file takes
a restart.

It does not serve TLS: put a proxy in front of it.

## Links

- [Security](https://github.com/n6k-io/n6k-fusion/blob/main/SECURITY.md)
- [License](https://github.com/n6k-io/n6k-fusion/blob/main/LICENSE) (MIT)
