# Where n6k-fusion answers differently from DuckDB

A call the client pushes to n6k-fusion is computed by DataFusion. These calls are pushed even though
DataFusion's answer can differ from what the same SQL gives in DuckDB. Each is pinned by
`tests/test_pushdown.py::test_known_differences`, so a change in either engine fails that test.

| Call | DuckDB | n6k-fusion | Why |
|---|---|---|---|
| `upper` | `upper('straße')` = `STRAẞE` | `STRASSE` | DataFusion uses Unicode full case mapping, which can change string length. |
| `lower` | `lower('İstanbul')` = `istanbul` | `i̇stanbul` (`i` + U+0307) | Same: full case mapping keeps the dot as a combining character. |
| `LIKE` | `\` is an ordinary character | `\` escapes the next character | DataFusion's LIKE has `\` as its default escape; DuckDB has no default escape. |

## Transactions

Inserts are held until `COMMIT` and dropped on `ROLLBACK` or a disconnect. Pinned in `tests/test_transactions.py`:

- A commit is not atomic: each insert is handed to its table's `on_insert` in turn, so one that raises leaves the
  ones before it applied.
- A transaction does not read its own inserts: reads call the table's Python function, which has not seen them.

## Not pushed

These stay on the client, so they always give DuckDB's answer:

- `NOT LIKE`: DataFusion's Substrait consumer has no `not_like`.
- Integer `+ - * /`: DuckDB's `/` is float division and integer overflow raises.
- `sum`/`avg` over integers: DuckDB sums into HUGEINT and does not overflow.
- Every function not listed in `crates/core/src/functions.rs`.
