from n6k_fusion import PythonDatabase, Server

db = PythonDatabase()
db.table("events", lambda: {"id": [1, 2], "name": ["a", None]})
db.add_view("ids", "SELECT id FROM events")
Server().add("db", db)
assert db.describe().tables == {"main.events": {"id": "BIGINT", "name": "VARCHAR"}}
