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
- `UPDATE … FROM`, `DELETE … USING` and a subquery in a condition are refused. A client may send an UPDATE as the first
  when it computes the new values itself, as for a list.
- Two transactions changing one row: the second fails, as does an UPDATE or DELETE on its own.
- A client's expression that can fail on a row's value runs after the grant's filter, so its error cannot tell of a
  hidden row; it then uses no index.
- A grant's insert or update filter is checked on the rows as Postgres stores them: after defaults and `BEFORE` triggers, but not
  `AFTER` triggers. A row that breaks it fails the statement and rolls back the transaction.
- Parts of a plan run in Postgres (federation), so a pushed call there gives Postgres's answer.
- Strings are requoted before SQL reaches Postgres (`crates/provider/postgres/src/sql.rs`): sqlparser alone leaves a
  quote undoubled after a backslash or another quote, which let a client's string run as SQL. A literal of a kind it
  does not know how to quote is refused. Names from a client are never sent: relations and columns are numbered.

Types DuckDB or Arrow has no equal for are served as another:

| Postgres | Served as |
|---|---|
| `numeric` without a precision, or over 38 digits | `DOUBLE`, so digits past about 15 are lost |
| `uuid`, `json`, `jsonb`, enums, `citext`, `interval`, ranges, `char(n)`, extension types | `VARCHAR` |
| arrays of those | `VARCHAR`, as Postgres writes the array |

- They compare as that type: enums sort by label, `citext` is case-sensitive.
- An array of more than one dimension, or `NaN` in a `numeric(p, s)`, fails the query, naming the column.

- Tables are read when the database is added. After an `ALTER TABLE`, `server.refresh(name)` takes it up and tells
  attached clients (`CATALOG_INVALIDATED`). A granted table that is gone, or whose filter names a column that is, is
  logged and no longer served.

## Transactions

A client transaction that reads or writes Postgres is one Postgres transaction, on a connection of its own. Pinned in
`tests/test_postgres_transactions.py`:

- It is `REPEATABLE READ`, and its snapshot is taken by the first statement to use Postgres, not by `BEGIN`.
- Only Postgres's `max_connections` limits how many are open at once.
- A client transaction may use several links. A client that sends `txn` on `LINK_OPEN` gets
  one Postgres transaction for them all (`tests/test_shared_transactions.py`); for one that does not, each link has its
  own, so a join through another database can see other rows.

Python tables have no transactions. A write to one is held until `COMMIT`, handed over in one call, and dropped on
`ROLLBACK` or a disconnect. What one transaction may write, pinned in `tests/test_write_support.py`:

| Databases written | Allowed |
|---|---|
| any of Python tables | one write, on its own |
| one of Postgres | any number of writes |
| several | no: that needs two-phase commit |

- After a write to a Python database, reading or writing it again before `COMMIT` is refused: the read would miss the
  write. Other databases can still be read.
- A refusal, like any error, rolls back the transaction, so nothing is saved.

## Not pushed

These stay on the client, so they always give DuckDB's answer:

- `NOT LIKE`: DataFusion's Substrait consumer has no `not_like`.
- Integer `+ - * /`: DuckDB's `/` is float division and integer overflow raises.
- `sum`/`avg` over integers: DuckDB sums into HUGEINT and does not overflow.
- Every function not listed in `crates/core/src/functions.rs`.
