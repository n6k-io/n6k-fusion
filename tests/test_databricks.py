"""``Databricks``, against a server here that answers as a workspace does."""

import itertools
from collections.abc import Iterator
from typing import Any

import duckdb
import pyarrow as pa
import pytest
from helpers import EVERYTHING, listening, run_within, start_web_server
from n6k_fusion import Databricks, Server
from n6k_fusion.provider import CheckFailed
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

TOKEN = "access"


def texts(*rows: tuple[str | None, ...]) -> pa.Table:
    return pa.table({f"c{i}": pa.array(column, pa.string()) for i, column in enumerate(zip(*rows, strict=True))})


class Workspace:
    def __init__(self, port: int) -> None:
        self.host = f"127.0.0.1:{port}"
        self.ids = itertools.count()
        self.results: dict[str, pa.Table] = {}
        self.refreshes: list[str] = []
        self.catalogs: set[str] = set()

    async def token(self, request: Request) -> Response:
        self.refreshes.append((await request.body()).decode())
        return JSONResponse({"access_token": TOKEN, "refresh_token": "next", "expires_in": 3600})

    async def warehouse(self, request: Request) -> Response:
        if request.headers["authorization"] != f"Bearer {TOKEN}":
            return JSONResponse({}, 403)
        return JSONResponse({"id": request.path_params["id"], "state": "STOPPED"})

    async def statement(self, request: Request) -> Response:
        assert request.headers["authorization"] == f"Bearer {TOKEN}"
        asked: dict[str, Any] = await request.json()
        self.catalogs.add(asked["catalog"])
        if "information_schema.columns" in asked["statement"]:
            result = texts(("main", "t", "id", "bigint", "YES", None))
        elif "information_schema.tables" in asked["statement"]:
            result = texts(("main", "t", None))
        else:
            result = pa.table({"c0": pa.array([1, 2], pa.int64())})
        id = str(next(self.ids))
        self.results[id] = result
        link = {"external_link": f"http://{self.host}/download/{id}", "byte_count": 8}
        return JSONResponse(
            {
                "statement_id": id,
                "status": {"state": "SUCCEEDED"},
                "manifest": {"total_chunk_count": 1, "truncated": False},
                "result": {"external_links": [link]},
            }
        )

    async def download(self, request: Request) -> Response:
        table = self.results[request.path_params["id"]]
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        return Response(sink.getvalue().to_pybytes())


@pytest.fixture
def workspace(monkeypatch: pytest.MonkeyPatch) -> Iterator[Workspace]:
    listener = listening()
    workspace = Workspace(listener.getsockname()[1])
    monkeypatch.setattr("n6k_fusion.databricks._url", lambda host: f"http://{host}")
    stop = start_web_server(
        [
            Route("/oidc/v1/token", workspace.token, methods=["POST"]),
            Route("/api/2.0/sql/warehouses/{id}", workspace.warehouse),
            Route("/api/2.0/sql/statements", workspace.statement, methods=["POST"]),
            Route("/download/{id}", workspace.download),
        ],
        listener,
    )
    yield workspace
    stop()


def test_catalogs_share_a_login(
    workspace: Workspace, server: Server, server_url: str, client: duckdb.DuckDBPyConnection
) -> None:
    dbx = Databricks(host=workspace.host, warehouse="w", client_id="app", refresh_token="first")
    for name in ("a", "b"):
        server.add(name, dbx.provider(name, grants=EVERYTHING))
    for name in ("a", "b"):
        client.execute(f"ATTACH 'n6k://{server_url}' AS {name} (TYPE n6k)")
        assert run_within(client, f"SELECT id FROM {name}.main.t") == [(1,), (2,)]
    assert workspace.catalogs == {"a", "b"}
    assert len(workspace.refreshes) == 1


def test_check(workspace: Workspace) -> None:
    def check(token: str) -> CheckFailed | None:
        return Databricks(host=workspace.host, warehouse="w", token=token).provider("a", grants=EVERYTHING).check()

    assert check(TOKEN) is None
    failed = check("wrong")
    assert isinstance(failed, CheckFailed)
    assert failed.kind == "auth"
    assert not workspace.results


@pytest.mark.parametrize("host", ["https://h.example", "h.example/x", "h.example:443", "u@h.example", ""])
def test_host_is_a_hostname_alone(host: str) -> None:
    with pytest.raises(ValueError, match="hostname"):
        Databricks(host=host, warehouse="w", token=TOKEN)


@pytest.mark.parametrize(
    "login", [{}, {"client_id": "app"}, {"refresh_token": "r"}, {"token": TOKEN, "client_id": "app"}]
)
def test_login_is_one_or_the_other(login: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="either token, or client_id and refresh_token"):
        Databricks(host="h.example", warehouse="w", **login)
