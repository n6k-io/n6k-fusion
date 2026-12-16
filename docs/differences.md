# Where n6k-fusion answers differently from DuckDB

A call the client pushes to n6k-fusion is computed by DataFusion. These calls are pushed even though
DataFusion's answer can differ from what the same SQL gives in DuckDB. Each is pinned by
`tests/test_pushdown.py::test_known_differences`, so a change in either engine fails that test.

| Call | DuckDB | n6k-fusion | Why |
|---|---|---|---|
| `upper` | `upper('straße')` = `STRAẞE` | `STRASSE` | DataFusion uses Unicode full case mapping, which can change string length. |
| `lower` | `lower('İstanbul')` = `istanbul` | `i̇stanbul` (`i` + U+0307) | Same: full case mapping keeps the dot as a combining character. |
| `LIKE` | `\` is an ordinary character | `\` escapes the next character | DataFusion's LIKE has `\` as its default escape; DuckDB has no default escape. |

## Postgres

- An INSERT, UPDATE or DELETE is one Postgres statement, run when the client's does. No primary key is needed. Columns
  an INSERT leaves out take Postgres's defaults.
- An UPDATE or DELETE needs the `select` grant too, and reaches only the rows that grant's filter keeps. Its condition
  compares columns as they are served, so it changes the rows a SELECT with that condition returns.
- A `MERGE`, and an `INSERT … ON CONFLICT`, is an UPDATE, a DELETE and an INSERT in one statement, on any version of
  Postgres. A row another transaction inserts meanwhile is a unique violation, where Postgres's `ON CONFLICT` would meet it.
- Two transactions changing one row: the second fails, as does an UPDATE or DELETE on its own.
- A client's expression that can fail on a row's value runs after the grant's filter, so its error cannot tell of a
  hidden row; it then uses no index.
- A grant's insert or update filter is checked on the rows as Postgres stores them: after defaults and `BEFORE` triggers, but not
  `AFTER` triggers. A row that breaks it fails the statement and rolls back the transaction.
- Parts of a plan run in Postgres (federation), so a pushed call there gives Postgres's answer.
- A client's strings and names cannot run as SQL in Postgres: `crates/provider/postgres/src/sql.rs` says how. A
  literal of a kind it does not know how to quote is refused.

Types DuckDB or Arrow has no equal for are served as another:

| Postgres | Served as |
|---|---|
| `numeric` without a precision, or over 38 digits | `DOUBLE`, so digits past about 15 are lost |
| `uuid`, `json`, `jsonb`, enums, `citext`, `interval`, ranges, `char(n)`, extension types | `VARCHAR` |
| arrays of those | `VARCHAR`, as Postgres writes the array |

- They compare as that type: enums sort by label, `citext` is case-sensitive.
- An array of more than one dimension, or `NaN` in a `numeric(p, s)`, fails the query, naming the column.

- Tables are read when the database is added. After an `ALTER TABLE`, its `sync()` takes it up and tells
  attached clients (`CATALOG_INVALIDATED`). Without `tables=`, it then finds new tables too, and a grant of `"*"` shows
  them. A granted table that is gone, or whose filter names a column that is, is
  logged and no longer served.

## Files

Tables that are Parquet files on the server's disk (`Files`). Clients only read them.

- A path is a file, a directory ending in `/`, or a glob of file names. Files in plain subdirectories are not read.
- `name=value` directories are columns, always `VARCHAR`: `year=2024` is compared as `'2024'`. If the files hold a column
  of the same name, the directory's value is served.
- A grant or a condition on such a column keeps the files it rules out from being opened.
- Columns are read when the database is added, and at each `sync()`. Files are listed for each read, so two reads in one transaction may see
  different files. A column that a later file lacks is null; one only it has is not served until a `sync()`.
- The database is not added if its files are not all in the same `name=value` directories. A file added later that is not is
  left out, without an error.

## Writes

Any statement may read any databases and write a table of one (`tests/test_statements.py`). Its source is read where the
table is, if one database holds all of both, and otherwise by the server, which hands over the rows.

- An `update` grant can have a filter for the rows it reaches (`using`) and another for what they become (`check`).
- A `MERGE` clause that takes a row its grant does not let it reach leaves the row as it is; no later clause gets it.
- A `MERGE` that would change a row twice is an error.
- `RETURNING` needs the `select` grant, and fails the statement if that grant hides a row it wrote.
- An UPDATE, DELETE or MERGE of a Python table needs a primary key, and cannot set it. A statement that mixes inserts,
  updates and deletes needs its `merge` hook.
- `RETURNING` from a Python table answers with the rows its hook will be given at `COMMIT`. An INSERT that leaves a column
  out cannot have one.

## Memory

A connection may use 256 MB and the server 1 GB, unless the host says otherwise
(`Server(client_memory_limit=..., memory_limit=...)`). A statement that needs more fails, and its transaction rolls back.

- A read streams, so its size does not matter. What must hold rows counts them: a sort, a join, an aggregate, a window, and
  a Python table's scan.
- An INSERT is one statement at any size, so its rows are held. Into Postgres they take about three times their size while
  they are sent, and into a Python table they are held until `COMMIT`.
- `INSERT … SELECT` within one Postgres database runs there, and holds nothing here.

## Transactions

A transaction that waits for its client longer than `Server(idle_timeout=...)` is rolled back. By default it waits for ever,
and keeps its Postgres connection and locks.

A client transaction that reads or writes Postgres is one Postgres transaction, on a connection of its own. Pinned in
`tests/test_postgres_transactions.py`:

- It is `REPEATABLE READ`, and its snapshot is taken by the first statement to use Postgres, not by `BEGIN`.
- Only Postgres's `max_connections` limits how many are open at once.
- A client transaction may use several links. A client that sends `txn` on `LINK_OPEN` gets
  one Postgres transaction for them all (`crates/provider/postgres/tests/all/shared.rs`); for one that does not, each link has its
  own, so a join through another database can see other rows.

Python tables have no transactions. A write to one is held until `COMMIT`, handed over in one call, and dropped on
`ROLLBACK` or a disconnect. What one transaction may write, pinned in `crates/provider/postgres/tests/all/several.rs`:

| Databases written | Allowed |
|---|---|
| any of Python tables | one statement's writes, on their own |
| one of Postgres | any number of writes |
| several | no: that needs two-phase commit |

- After a write to a Python database, reading or writing it again before `COMMIT` is refused: the read would miss the
  write. Other databases can still be read.
- A refusal, like any error, rolls back the transaction, so nothing is saved.

## Not pushed

A call that `crates/core/src/functions.rs` does not list stays on the client, so it always gives DuckDB's answer. The
reasons are there.
