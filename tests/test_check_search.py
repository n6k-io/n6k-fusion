from collections.abc import Iterator
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from helpers import EVERYTHING, MYSQL_DATABASE, MYSQL_URL, PG, free_port
from n6k_fusion import DuckDB, Files, MySQL, Postgres, PythonDatabase
from n6k_fusion.provider import CheckFailed, Found

ROLE = "n6k_fusion_probe"


def postgres(**given: object) -> Postgres:
    params = {**PG, "sslmode": "disable", **given}
    return Postgres(**params, grants=EVERYTHING)  # type: ignore[arg-type]


@pytest.fixture
def probe_role(admin: psycopg.Connection) -> Iterator[str]:
    admin.execute(
        "CREATE VIEW public.order_totals AS SELECT user_id, sum(total) AS total FROM public.orders GROUP BY 1"
    )
    if admin.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", [ROLE]).fetchone() is None:
        admin.execute(f"CREATE ROLE {ROLE} LOGIN")
    yield ROLE
    admin.execute("DROP VIEW public.order_totals")


def test_postgres_checks(admin: psycopg.Connection) -> None:
    assert postgres().check() is None


@pytest.mark.parametrize(
    ("given", "kind"),
    [
        ({"user": "n6k_fusion_no_such_role"}, "auth"),
        ({"database": "n6k_fusion_no_such_database"}, "not_found"),
        ({"port": 1}, "unreachable"),
        ({"block_networks": ["127.0.0.0/8", "::1/128"]}, "blocked"),
    ],
)
def test_postgres_check_fails(admin: psycopg.Connection, given: dict[str, object], kind: str) -> None:
    failed = postgres(**given).check()
    assert isinstance(failed, CheckFailed)
    assert failed.kind == kind, failed.reason
    assert failed.reason


def test_postgres_search(probe_role: str) -> None:
    provider = postgres(user=probe_role)
    assert provider.search("secret", root="public") == [Found("table", "public.secret")]
    assert provider.search("order%", root="public") == [
        Found("view", "public.order_totals"),
        Found("table", "public.orders"),
    ]
    assert provider.search("order%", limit=1, root="public") == [Found("view", "public.order_totals")]
    assert provider.search("order\\_%", root="public") == [Found("view", "public.order_totals")]
    assert provider.search("%", root="nope") == []


def test_mysql_checks() -> None:
    assert MySQL(MYSQL_URL, grants=EVERYTHING).check() is None


@pytest.mark.parametrize(
    ("url", "block_networks", "kind"),
    [
        (f"mysql://n6k_nobody:wrong@{MYSQL_URL.rpartition('@')[2]}", [], "auth"),
        (f"{MYSQL_URL.rstrip('/')}/n6k_fusion_no_such_database", [], "not_found"),
        ("mysql://root@127.0.0.1:1", [], "unreachable"),
        (MYSQL_URL, ["127.0.0.0/8", "::1/128"], "blocked"),
    ],
)
def test_mysql_check_fails(url: str, block_networks: list[str], kind: str) -> None:
    failed = MySQL(url, grants=EVERYTHING, block_networks=block_networks).check()
    assert isinstance(failed, CheckFailed)
    assert failed.kind == kind, failed.reason
    assert failed.reason


def test_mysql_search(reset_mysql: None) -> None:
    provider = MySQL(MYSQL_URL, grants=EVERYTHING)
    names, orders = Found("view", f"{MYSQL_DATABASE}.order_names"), Found("table", f"{MYSQL_DATABASE}.orders")
    assert provider.search("order%", root=MYSQL_DATABASE) == [names, orders]
    assert provider.search("order%", limit=1, root=MYSQL_DATABASE) == [names]
    assert provider.search("order\\_%", root=MYSQL_DATABASE) == [names]
    assert provider.search("ORDERS", root=MYSQL_DATABASE) == []
    assert orders in provider.search("orders")
    assert provider.search("%", root="nope") == []


def test_duckdb(tmp_path: Path) -> None:
    boot = tmp_path / "boot.sql"
    boot.write_text(
        "CREATE TABLE main.items (id BIGINT);"
        "CREATE VIEW main.item_ids AS SELECT id FROM main.items;"
        "CREATE SCHEMA other;"
        "CREATE TABLE other.items (id BIGINT);"
    )
    db = DuckDB(sql=boot)
    provider = db.provider(grants=EVERYTHING)
    assert provider.check() is None
    assert provider.search("item%") == [
        Found("view", "main.item_ids"),
        Found("table", "main.items"),
        Found("table", "other.items"),
    ]
    assert provider.search("%", root="other") == [Found("table", "other.items")]
    assert provider.search("%", limit=1) == [Found("view", "main.item_ids")]
    failed = db.provider("nope", grants=EVERYTHING).check()
    assert isinstance(failed, CheckFailed)
    assert failed.kind == "not_found"


def write(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"id": [1]}), path)


def test_files_search(tmp_path: Path) -> None:
    write(tmp_path / "a.parquet")
    write(tmp_path / "sub" / "b.parquet")
    provider = Files({}, grants=EVERYTHING)
    root = f"{tmp_path}/"
    assert provider.search("%", root=root) == [
        Found("file", "a.parquet"),
        Found("folder", "sub"),
        Found("file", "sub/b.parquet"),
    ]
    assert provider.search("%b%", root=root) == [Found("folder", "sub"), Found("file", "sub/b.parquet")]
    assert provider.search("%", limit=1, root=root) == [Found("file", "a.parquet")]
    with pytest.raises(ValueError, match="root"):
        provider.search("%")


def test_files_check(tmp_path: Path) -> None:
    write(tmp_path / "a.parquet")
    assert Files({"main.a": tmp_path / "a.parquet"}, grants=EVERYTHING).check() is None
    failed = Files({"main.a": tmp_path / "gone.parquet"}, grants=EVERYTHING).check()
    assert isinstance(failed, CheckFailed)
    assert failed.kind == "not_found"
    failed = Files({"main.a": tmp_path / "a.parquet"}, grants=EVERYTHING, block_local_files=True).check()
    assert isinstance(failed, CheckFailed)
    assert failed.kind == "blocked"
    with pytest.raises(ValueError, match="local"):
        Files({}, grants=EVERYTHING, block_local_files=True).search("%", root=f"{tmp_path}/")


def test_files_check_unreachable() -> None:
    provider = Files({"main.a": f"http://127.0.0.1:{free_port()}/a.csv"}, grants=EVERYTHING)
    failed = provider.check()
    assert isinstance(failed, CheckFailed)
    assert failed.kind == "unreachable"


def test_python_database() -> None:
    database = PythonDatabase()

    @database.table("main.people", returns={"id": int})
    def people() -> dict[str, list[int]]:
        return {"id": [1]}

    @database.table("other.places", returns={"id": int})
    def places() -> dict[str, list[int]]:
        return {"id": [1]}

    assert database.check() is None
    assert database.search("p%") == [Found("table", "main.people"), Found("table", "other.places")]
    assert database.search("p%", root="other") == [Found("table", "other.places")]
    assert database.search("p_o%") == [Found("table", "main.people")]
