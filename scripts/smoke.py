import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from n6k_fusion import Files, Server

with tempfile.TemporaryDirectory() as directory:
    path = Path(directory) / "events.parquet"
    pq.write_table(pa.table({"id": [1, 2]}), path)
    Server().add("db", Files({"main.events": path}, grants={"*": {"select": True}}))
