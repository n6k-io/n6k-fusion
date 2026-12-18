"""SQL views: what they show, and to whom."""

from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal

import duckdb
import pyarrow as pa
import pytest
from helpers import assert_eventually_equals, connect, run_within, wait_until_open
from n6k_fusion import PythonDatabase, Server
from providers import SECRET, InPostgres, Provider, Row, table_of

ROWS: list[Row] = [(1, "ann", 1.0, "x"), (2, "bob", 2.0, "y"), (3, "ann", 3.0, "y"), (4, "cy", None, None)]
READ = {"main.items": {"select": True}}
MOST = 2**63 - 1


def ids(client: duckdb.DuckDBPyConnection, table: str) -> list[object]:
    return [row[0] for row in run_within(client, f"SELECT id FROM {table} ORDER BY id")]


def tables(client: duckdb.DuckDBPyConnection) -> list[object]:
    sql = "SELECT table_name FROM duckdb_tables() WHERE database_name = 'd' ORDER BY 1"
    return [row[0] for row in run_within(client, sql)]


def test_reads(provider: Provider, server: Server, host: str) -> None:
    made = provider.make(ROWS)

    @made.view("main.by_name")
    def by_name() -> str:
        return "SELECT name, count(*) AS n, sum(id) AS ids, max(price) AS most FROM main.items GROUP BY name"

    made.view("main.named")(lambda: "SELECT i.id, upper(name) AS who, price * 2 AS twice FROM items i WHERE cat = 'y'")
    made.view("main.over")(lambda: "SELECT who, id FROM main.named WHERE id > 2")
    server.add("d", made)
    client = connect(host, "ann/1")
    for sql, expected in [
        ("SELECT * FROM d.by_name ORDER BY name", [("ann", 2, 4, 3.0), ("bob", 1, 2, 2.0), ("cy", 1, 4, None)]),
        ("SELECT ids FROM d.by_name WHERE name = 'ann' AND n > 1", [(4,)]),
        ("SELECT count(*) FROM d.by_name", [(3,)]),
        ("SELECT * FROM d.named ORDER BY id", [(2, "BOB", 4.0), (3, "ANN", 6.0)]),
        ("SELECT twice FROM d.named WHERE who = 'ANN'", [(6.0,)]),
        ("SELECT * FROM d.over", [("ANN", 3)]),
        ("SELECT i.name, n FROM d.items i JOIN d.by_name b ON i.name = b.name WHERE i.id = 3", [("ann", 2)]),
        ("SELECT a.n + b.n FROM d.by_name a JOIN d.by_name b USING (name) WHERE name = 'bob'", [(2,)]),
        ("SELECT name FROM d.items WHERE id IN (SELECT id FROM d.over)", [("ann",)]),
        ("SELECT name FROM d.by_name ORDER BY ids DESC, name LIMIT 1", [("ann",)]),
        ("SELECT (SELECT max(n) FROM d.by_name), id FROM d.over", [(2, 3)]),
    ]:
        assert run_within(client, sql) == expected, sql
    shown = run_within(client, "SELECT name, verbs FROM n6k_table_permissions('d') WHERE name = 'by_name'")
    assert shown == [("by_name", ["select"])]


def test_in_a_transaction_and_as_a_source(provider: Provider, server: Server, host: str) -> None:
    made = provider.make(ROWS)
    made.view("main.next")(lambda: "SELECT max(id) + 1 AS id, 'new' AS name, 9.0 AS price, 'z' AS cat FROM main.items")
    server.add("d", made)
    client = connect(host, "ann/1")
    client.execute("BEGIN")
    assert ids(client, "d.main.next") == [5]
    assert run_within(client, "INSERT INTO d.main.items SELECT * FROM d.main.next") == [(1,)]
    client.execute("COMMIT")
    assert (5, "new", 9.0, "z") in provider.stored()
    assert ids(client, "d.main.next") == [6]
    for sql in ("INSERT INTO d.main.next VALUES (1, 'a', 1, 'b')", "DELETE FROM d.main.next"):
        with pytest.raises(duckdb.Error):
            run_within(client, sql)


def test_who_sees_it(provider: Provider, server: Server, host: str) -> None:
    made = provider.make(ROWS)
    made.set_grants({"main.items": {"select": "name = $sub"}})
    sql = "SELECT id, name FROM main.items"
    made.view("main.open")(lambda: sql)
    made.view("main.own", grants={"select": "name = $sub AND id > $tenant"})(lambda: sql)
    made.view("main.shut", grants={})(lambda: sql)
    made.add_view("main.closed", sql)
    made.add_view("main.given", sql, grants={"select": "id = 2"})
    made.view("main.secrets")(lambda: "SELECT id, name FROM main.hidden")
    server.add("d", made)
    client = connect(host, "ann/1")
    assert tables(client) == ["given", "items", "open", "own", "secrets"]
    assert ids(client, "d.main.items") == [1, 3]
    assert ids(client, "d.main.open") == [1, 2, 3, 4]
    assert ids(client, "d.main.own") == [3]
    assert ids(client, "d.main.given") == [2]
    assert run_within(client, "SELECT name FROM d.main.secrets") == [(SECRET,)]
    for table in ("closed", "shut", "hidden"):
        with pytest.raises(duckdb.Error):
            ids(client, f"d.main.{table}")
    made.set_grants({"*": {"select": True}, "main.open": {"select": "id = 1"}})
    assert_eventually_equals(
        lambda: tables(client), ["closed", "given", "hidden", "items", "open", "own", "secrets", "shut"]
    )
    assert (ids(client, "d.main.open"), ids(client, "d.main.own")) == ([1], [1, 2, 3, 4])


def test_everything_is_for_a_view_too(provider: Provider, server: Server, host: str) -> None:
    made = provider.make(ROWS)
    made.set_grants({"*": {"select": "id > 1", "insert": True}})
    made.add_view("main.v", "SELECT id FROM main.items")
    server.add("d", made, grants={"*": {"select": "id < 4"}})
    assert ids(connect(host, "ann/1"), "d.main.v") == [2, 3]


def test_over_what_another_server_grants(provider: Provider, server: Server, host: str) -> None:
    inner = Server()
    inner.add("a", provider.make(ROWS), grants={"main.items": {"select": "name = $sub"}})
    made = inner.provider("a")
    made.view("main.v")(lambda: "SELECT id, name FROM main.items")
    made.add_view("main.closed", "SELECT id FROM main.items")
    server.add("d", made)
    client = connect(host, "ann/1")
    assert (tables(client), ids(client, "d.main.v")) == (["items", "v"], [1, 3])
    with pytest.raises(ValueError, match="main.secrets.*hidden"):
        made.view("main.secrets")(lambda: "SELECT * FROM main.hidden")
    with pytest.raises(ValueError, match="main.secrets.*hidden"):
        made.add_view("main.secrets", "SELECT * FROM main.hidden", grants={"select": True})
    inner.set_grants("a", {"main.items": {"select": "name = 'bob'"}})
    assert ids(client, "d.main.v") == [2]
    inner.set_grants("a", {"main.hidden": {"select": True}})
    assert_eventually_equals(lambda: tables(client), ["hidden", "v"])
    with pytest.raises(duckdb.Error, match='"d.main.v" cannot be served'):
        ids(client, "d.main.v")
    inner.set_grants("a", READ)
    assert_eventually_equals(lambda: tables(client), ["items", "v"])


def test_view_of_a_view_of_another_server(provider: Provider, server: Server, host: str) -> None:
    inner, made = Server(), provider.make(ROWS)
    made.view("main.v", grants={"select": "name = $sub"})(lambda: "SELECT id + 10 AS id, name FROM main.items")
    inner.add("a", made)
    outer = inner.provider("a")
    outer.view("main.w")(lambda: "SELECT id + 100 AS id FROM main.v")
    server.add("d", outer)
    assert ids(connect(host, "ann/1"), "d.main.w") == [111, 113]


def test_client_is_held_to_its_own_functions(provider: Provider, server: Server, host: str) -> None:
    made = provider.make(ROWS)
    made.view("main.v")(lambda: "SELECT id, reverse(name) AS back FROM main.items")
    server.add("d", made, grants={"main.v": {"select": True}})
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT back FROM d.main.v WHERE id = 2") == [("bob",)]
    with pytest.raises(duckdb.Error):
        ids(client, "d.main.items")


@pytest.mark.parametrize(
    "sql, why",
    [
        ("SELECT * FROM main.nope", "nope"),
        ("SELECT nope FROM main.items", "nope"),
        ("SELECT * FROM main.items WHERE name = $sub", "parameter"),
        ("DELETE FROM main.items", "DML|not supported"),
        ("CREATE TABLE x AS SELECT 1", "DDL"),
        ("SET x = 1", "Statement"),
        ("EXPLAIN SELECT 1", "SELECT"),
        ("SELECT 1 AS a; SELECT 2 AS a", "one|single"),
        ("SELECT * FROM generate_series(1, 2)", "not a table"),
        ("SELECT id, id FROM main.items", "unique|two"),
        ('SELECT id AS a, name AS "A" FROM main.items', "two"),
        ("SELECT", "SELECT|xpected"),
    ],
)
def test_what_is_not_a_view(database: PythonDatabase, server: Server, sql: str, why: str) -> None:
    database.table("main.items", lambda: table_of(ROWS))
    with pytest.raises(ValueError, match=f"(?s)main.v: .*({why})"):
        database.add_view("main.v", sql)
    database.add_view("main.v", "SELECT id FROM main.items")


def test_names_and_grants_that_do_not_fit(database: PythonDatabase, server: Server) -> None:
    database.table("main.items", lambda: table_of(ROWS))
    database.add_view("main.v", "SELECT id FROM main.items")
    for name in ("main.items", "main.v"):
        with pytest.raises(ValueError, match="already"):
            database.add_view(name, "SELECT 1 AS a")
    with pytest.raises(ValueError, match="main.v"):
        database.table("main.v", lambda: table_of(ROWS))
    for grants, why in [({"select": "name = 'a'"}, "name"), ({"insert": True}, "insert"), ({"call": True}, "call")]:
        with pytest.raises(ValueError, match=f"main.w.*{why}"):
            database.add_view("main.w", "SELECT id FROM main.items", grants=grants)  # type: ignore[arg-type]
    with pytest.raises(RuntimeError):

        @database.view("main.w")
        def fails() -> str:
            raise RuntimeError

    database.view("main.w")(lambda: "SELECT id FROM main.v")


def test_added_while_served(
    database: PythonDatabase, server: Server, host: str, caplog: pytest.LogCaptureFixture
) -> None:
    server.add("d", database)
    client = connect(host, "ann/1")
    assert tables(client) == []
    database.table("main.items", lambda: table_of(ROWS))
    database.view("main.v")(lambda: "SELECT id FROM main.items")
    assert_eventually_equals(lambda: tables(client), ["items", "v"])
    assert ids(client, "d.main.v") == [1, 2, 3, 4]


def test_sync(reset_postgres: None, server: Server, host: str, caplog: pytest.LogCaptureFixture) -> None:
    held = InPostgres()
    made = held.make(ROWS)
    made.view("main.v")(lambda: "SELECT id, name FROM main.items")
    made.view("main.w")(lambda: "SELECT id FROM main.v")
    made.view("main.x")(lambda: "SELECT price FROM main.items")
    server.add("d", made)
    client = connect(host, "ann/1")
    with held.connect() as conn:
        conn.execute("ALTER TABLE main.items RENAME COLUMN name TO who")
        made.sync()  # type: ignore[attr-defined]
        assert "main.v" in caplog.text and "main.w" in caplog.text and "main.x" not in caplog.text
        for view in ("v", "w"):
            with pytest.raises(duckdb.Error, match=f'"d.main.{view}" cannot be served'):
                run_within(client, f"SELECT * FROM d.main.{view}")
        assert len(run_within(client, "SELECT * FROM d.main.x")) == 4
        conn.execute("ALTER TABLE main.items RENAME COLUMN who TO name")
        conn.execute("ALTER TABLE main.items ALTER COLUMN id TYPE integer")
    made.sync()  # type: ignore[attr-defined]
    assert_eventually_equals(lambda: tables(client), ["hidden", "items", "v", "w", "x"])
    described = run_within(client, "DESCRIBE d.main.w")
    assert described[0][:2] == ("id", "INTEGER")


def test_postgres_runs_it_whole(
    reset_postgres: None, server: Server, host: str, statements: Callable[[], list[str]]
) -> None:
    made = InPostgres().make(ROWS)
    made.view("main.v", grants={"select": "name <> $sub"})(
        lambda: "SELECT name, count(*) AS n, sum(id) AS ids FROM main.items GROUP BY name"
    )
    server.add("d", made)
    before = len(statements())
    assert run_within(connect(host, "ann/1"), "SELECT ids FROM d.main.v WHERE n = 1 ORDER BY ids") == [(2,), (4,)]
    sent = [s for s in statements()[before:] if '"main"."items"' in s]
    assert len(sent) == 1 and "GROUP BY" in sent[0] and "= 1)" in sent[0] and "'ann'" in sent[0], sent


OVERFLOWS = {
    "aggregate": "SELECT sum(id) AS s FROM main.items",
    "grouped": "SELECT cat, sum(id) AS s FROM main.items GROUP BY cat",
    "window": "SELECT sum(id) OVER (ORDER BY name) AS s FROM main.items",
    "plus": "SELECT id + 1 AS s FROM main.items",
}


@pytest.mark.parametrize("kind", OVERFLOWS)
def test_integers_do_not_wrap(provider: Provider, server: Server, host: str, kind: str) -> None:
    made = provider.make([(MOST, "a", 1.0, "x"), (MOST - 1, "b", 1.0, "x")])
    made.view("main.v")(lambda: OVERFLOWS[kind])
    server.add("d", made)
    with pytest.raises(duckdb.Error, match="(?i)overflow|out of range"):
        run_within(connect(host, "ann/1"), "SELECT s FROM d.main.v")


def test_sum_at_the_edge(provider: Provider, server: Server, host: str) -> None:
    made = provider.make([(MOST, "a", 1.0, "x"), (-5, "b", 1.0, "x"), (5, "c", 1.0, "x")])
    made.view("main.v")(lambda: "SELECT sum(id) AS s FROM main.items")
    made.view("main.w")(
        lambda: (
            "SELECT name, sum(id) OVER (ORDER BY name ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM main.items"
        )
    )
    server.add("d", made)
    client = connect(host, "ann/1")
    assert run_within(client, "SELECT s FROM d.main.v") == [(MOST,)]
    assert run_within(client, "SELECT s FROM d.main.w ORDER BY name") == [(MOST,), (MOST - 5,), (0,)]
    assert [row[1] for row in run_within(client, "DESCRIBE d.main.v")] == ["BIGINT"]


STEPS = ["registration", "email-verification", "trial-start", "first-payment"]
FUNNEL = pa.table(
    {
        "Event": [STEPS[i % 4] for i in range(40)] + ["registration"],
        "Funnel Step": [f"{i % 4}. step" for i in range(40)] + ["0. step"],
        "Registration Month": [f"2024-{1 + i % 5:02}-01 00:00:00" if i % 7 else None for i in range(41)],
    }
)
COUNTS = ["impressions", "engagements", "likes", "retweets", "url_clicks", "hashtag_clicks"]
SOCIAL = pa.table(
    {
        "id": list(range(30)),
        "tweet": [f"t{i}" for i in range(30)],
        "ym": [f"2024-{1 + i % 3:02}" for i in range(30)],
        "month_label": [["Jan 24", "Feb 24", "Mar 24"][i % 3] for i in range(30)],
        "dow": [i % 7 for i in range(30)],
        "dow_name": pa.array([f"day {i % 7}" for i in range(30)]).dictionary_encode(),
        **{name: [i * (n + 2) for i in range(30)] for n, name in enumerate(COUNTS)},
    }
)
TIPS = pa.table(
    {
        "day": pa.array([["Sat", "Sun", "Thur"][i % 3] for i in range(12)]).dictionary_encode(),
        "tip": [float(i + 1) for i in range(12)],
        "total_bill": [float(2 * i + 7) for i in range(12)],
    }
)
ORDERS = pa.table(
    {
        "order_date": pa.array([i * 86_400_000_000_000 for i in range(90)], pa.timestamp("ns")),
        "category": [["Hardware", "Software"][i % 2] for i in range(90)],
        "amount": [i / 4 for i in range(90)],
    }
)
SOURCES = {"funnel_events": FUNNEL, "social_media": SOCIAL, "tips": TIPS, "orders": ORDERS}


def rate(of: str, by: str) -> str:
    return f"""SELECT count(*) FILTER (WHERE "Event" = '{of}')::DOUBLE
        / count(*) FILTER (WHERE "Event" = '{by}') AS rate FROM funnel_events"""


def long(column: str, metrics: dict[str, str], value: str) -> str:
    return " UNION ALL ".join(
        f"SELECT ym, '{label}' AS {column}, sum({name}) AS {value} FROM social_media GROUP BY ym"
        for label, name in metrics.items()
    )


# demo2's, where they are over Python's tables.
DEMO2 = {
    "registered_users": "SELECT count(*) AS registered_users FROM funnel_events WHERE \"Event\" = 'registration'",
    "paid_users": "SELECT count(*) AS paid_users FROM funnel_events WHERE \"Event\" = 'first-payment'",
    "trial_conversion": rate("trial-start", "registration"),
    "trial_to_paid_rate": rate("first-payment", "trial-start"),
    "monthly_trend": """
        WITH m AS (
            SELECT
                date_trunc('month', CAST(substr("Registration Month", 1, 10) AS DATE)) AS month_start,
                count(*) FILTER (WHERE "Event" = 'registration') AS registered,
                count(*) FILTER (WHERE "Event" = 'trial-start')  AS trials
            FROM funnel_events
            WHERE "Registration Month" IS NOT NULL
            GROUP BY month_start
            HAVING count(*) FILTER (WHERE "Event" = 'registration') > 0
        )
        SELECT
            to_char(month_start, '%B') AS month,
            CAST(month_start AS DATE) AS month_start,
            registered,
            sum(trials) OVER w::DOUBLE
                / nullif(sum(registered) OVER w, 0) AS trial_cr
        FROM m
        WINDOW w AS (ORDER BY month_start ROWS UNBOUNDED PRECEDING)
        ORDER BY month_start
    """,
    "funnel_steps": """
        SELECT
            "Funnel Step" AS stage,
            count(*) AS users,
            CASE "Event"
                WHEN 'registration'       THEN 1
                WHEN 'email-verification' THEN 2
                WHEN 'trial-start'        THEN 5
                WHEN 'first-payment'      THEN 6
            END AS ord
        FROM funnel_events
        GROUP BY stage, ord
        ORDER BY ord
    """,
    "monthly": """
        SELECT ym, month_label, sum(impressions) AS impressions, sum(engagements) AS engagements,
            sum(likes) AS likes, sum(retweets) AS retweets
        FROM social_media GROUP BY ym, month_label
    """,
    "tweets_by_day": "SELECT ym, dow, dow_name, count(*) AS tweets FROM social_media GROUP BY ym, dow, dow_name",
    "likes_retweets": long("metric", {"Likes": "likes", "Retweets": "retweets"}, "value"),
    "click_distribution": long("category", {"Url Clicks": "url_clicks", "Hashtag Clicks": "hashtag_clicks"}, "clicks"),
    "top_tweets": "SELECT ym, id, tweet, impressions, likes, retweets, engagements FROM social_media",
    "tip_pct_by_day": "SELECT day, avg(tip / total_bill) AS tip_pct FROM tips GROUP BY day",
    "revenue_by_month": """
        SELECT to_char(order_date, '%Y-%m') AS month, category, sum(amount) AS revenue, count(*) AS orders
        FROM orders GROUP BY 1, 2
    """,
}


@pytest.mark.parametrize("name", DEMO2)
def test_demo2(database: PythonDatabase, server: Server, host: str, name: str) -> None:
    for table, rows in SOURCES.items():
        database.table(table, rows.combine_chunks)
    database.add_view(name, DEMO2[name], grants={"select": True})
    server.add("d", database)
    local = duckdb.connect()
    for table, rows in SOURCES.items():
        local.register(table, rows)
    expected = local.execute(DEMO2[name].replace("to_char(", "strftime(")).fetchall()
    found = run_within(connect(host, "ann/1"), f"SELECT * FROM d.main.{name}")
    assert sorted(map(repr, found)) == sorted(map(repr, expected)) and found


EXPRESSIONS: list[tuple[str, str | None, object]] = [
    ("row_number() OVER (ORDER BY id)", "UBIGINT", 1),
    ("rank() OVER (ORDER BY id)", "UBIGINT", 1),
    ("NULL", "INTEGER", None),
    ("now() > TIMESTAMP '2020-01-01'", "BOOLEAN", True),
    ("CAST('2024-02-03' AS DATE)", "DATE", date(2024, 2, 3)),
    ("date_trunc('month', DATE '2024-02-03')", None, datetime(2024, 2, 1)),
    ("length(name)", None, 3),
    ("name || '!'", "VARCHAR", "ann!"),
    ("CAST(1.25 AS DECIMAL(10, 2))", "DECIMAL(10,2)", Decimal("1.25")),
    ("[id, 2]", "BIGINT[]", [1, 2]),
    ("CASE WHEN id = 1 THEN 'one' END", "VARCHAR", "one"),
]


def test_types(provider: Provider, server: Server, host: str, subtests: pytest.Subtests) -> None:
    made = provider.make(ROWS[:1])
    for i, (expression, _, _) in enumerate(EXPRESSIONS):
        made.add_view(f"main.v{i}", f"SELECT {expression} AS x, id FROM main.items", grants={"select": True})
    server.add("d", made)
    client = connect(host, "ann/1")
    for i, (expression, described, value) in enumerate(EXPRESSIONS):
        with subtests.test(expression):
            assert run_within(client, f"SELECT x FROM d.main.v{i} WHERE id = 1") == [(value,)]
            if described is not None:
                assert run_within(client, f"DESCRIBE d.main.v{i}")[0][1] == described
            if value is not None:
                assert run_within(client, f"SELECT id FROM d.main.v{i} WHERE x IS NOT NULL") == [(1,)]


def test_of_no_table(database: PythonDatabase, server: Server, host: str) -> None:
    database.view("main.one")(lambda: "SELECT 1 AS a UNION ALL SELECT 2")
    server.add("d", database)
    assert run_within(connect(host, "ann/1"), "SELECT sum(a) FROM d.main.one") == [(3,)]


def test_grants_can_be_taken_back_while_a_view_does_not_fit(reset_postgres: None, server: Server, host: str) -> None:
    held = InPostgres()
    made = held.make(ROWS)
    made.view("main.v")(lambda: "SELECT name FROM main.items")
    server.add("d", made)
    client = connect(host, "ann/1")
    with held.connect() as conn:
        conn.execute("ALTER TABLE main.items RENAME COLUMN name TO who")
    made.sync()  # type: ignore[attr-defined]
    server.set_grants("d", {"main.items": {"select": True}})
    assert_eventually_equals(lambda: tables(client), ["items"])
    made.set_grants({"main.hidden": {"select": True}})
    assert tables(client) == ["items"]
    with pytest.raises(duckdb.Error, match='"d.main.items" cannot be served'):
        ids(client, "d.main.items")
    with pytest.raises(ValueError, match="main.v"):
        made.set_grants({"main.v": {"select": True}})


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id FROM main.items WHERE id = price",
        "SELECT a.id FROM main.items a JOIN main.items b ON a.id = b.price",
        "SELECT id FROM main.items UNION ALL SELECT price FROM main.items",
        "SELECT id FROM main.items WHERE id IN (SELECT price FROM main.items)",
        "SELECT CASE WHEN id = 1 THEN id ELSE price END AS x FROM main.items",
    ],
)
def test_types_with_nothing_in_common_do_not_fit(database: PythonDatabase, server: Server, sql: str) -> None:
    database.table("main.items", lambda: pa.table({"id": [1], "price": [1.5]}))
    with pytest.raises(ValueError, match=r"main\.v.*a BIGINT and a DOUBLE cannot be compared without a cast"):
        database.add_view("main.v", sql)
        server.add("d", database)
        wait_until_open(server)


def test_types_with_one_in_common(database: PythonDatabase, server: Server, host: str) -> None:
    rows = pa.table({"id": [1, 2], "small": pa.array([1, 3], pa.int32()), "price": [1.5, 2.5]})
    database.table("main.items", lambda: rows)
    sql = """SELECT small AS x FROM main.items WHERE price > 1 AND id < 1.5
        UNION ALL SELECT id FROM main.items WHERE id IN (SELECT small FROM main.items) UNION ALL SELECT NULL"""
    database.add_view("main.v", sql, grants={"select": True})
    server.add("d", database)
    client = connect(host, "ann/1")
    assert run_within(client, "DESCRIBE d.main.v")[0][1] == "BIGINT"
    assert run_within(client, "SELECT x FROM d.main.v ORDER BY x") == [(1,), (1,), (None,)]
