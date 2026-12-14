import duckdb


def test_show_tables(server_url: str, client: duckdb.DuckDBPyConnection) -> None:
    client.execute(f"ATTACH '{server_url}' AS db (TYPE n6k)")
    tables = client.execute("SELECT table_name FROM duckdb_tables() WHERE database_name = 'db'").fetchall()
    assert tables == [("items",)]
