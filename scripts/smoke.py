from n6k_fusion import PythonDatabase, Server

db = PythonDatabase()
db.table("events", lambda: {"id": [1, 2], "name": ["a", None]})
Server().add("db", db)
columns = db.describe().tables["main.events"].columns
assert {name: column.type for name, column in columns.items()} == {"id": "BIGINT", "name": "VARCHAR"}
