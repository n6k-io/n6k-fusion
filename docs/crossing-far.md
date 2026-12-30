# Serving crossing's far side

What n6k-fusion must do on a link, as observed against pykit's DuckDB server and read from
`duckdb-n6k-protocol/third_party/crossing`. The wire framing itself (LINK_*, STREAM_*, credits) is in
`duckdb-n6k-protocol/docs/n6k-network-protocol.md`, "Links".

## Stream frames

`[u32 little-endian header length][header][Arrow IPC]`. Control frames (stream 0) have no Arrow part.
A frame travels as one or more `STREAM_DATA` of at most 512 KiB of body, `fin` on the last.

## Stream numbering

`stream = 1 + ((((slice << 1) | into_far) << 16) | k)`, `k` in `0..streams`. Stream 0 is control.
Slice 0's result streams (far → near) are 1..=streams; rows near sends far (seams) start at 65537.

## A read

Near → far, on stream 0:

```
PLAN\n<ends_transaction 0|1>\n<streams>\n<slice,slice,...>\n<substrait json>
```

(`CrossingPlanFrame` in `include/internal/control_frames.hpp`.) Every relation tree is wrapped in a
`crossing.Slice` `extensionSingle`; other crossing extensions are `Seam`, `Write`, `MaterializedCte`, `CteRef`,
`DistinctOn` (`ON CONFLICT` from a table) and some n6k-fusion does not serve. It puts a CTE's definition wherever the CTE
is read, and makes `DISTINCT ON` the first row of each window.

Far → near, as pykit's server does it with `ends_transaction = 1`:

1. `STREAM_END` on result streams 2..=streams (unused, empty).
2. Rows on stream 1. Each frame's header is `"<sequence> <batch> <min_batch> <bytes>"`
   (`CrossingRowHeader`, `src/seam_inbox.cpp`). Columns are positional, named `c0, c1, …`. One Arrow IPC
   stream per stream direction: the schema message rides the first frame with rows; no end-of-stream marker.
3. `STREAM_END` on stream 1, then on stream 0 (control).
4. `LINK_END` with no error.

Near then sends `STREAM_CREDIT` and `LINK_CLOSE`.

With `ends_transaction = 0`, far replies `DONE` (or `ERROR\n<type>\n<message>`) on control and waits for
`COMMIT`/`ROLLBACK`, answered with `DONE` before control closes. n6k-fusion reports a failed statement in
`LINK_END` instead, which ends the link; it sends `ERROR` only for a failed `COMMIT`.

## An insert

`INSERT` (autocommit too) sends `PLAN` with `ends_transaction = 0`. The root `Slice` wraps a `crossing.Write`
`extensionSingle` (`verb` 1, `schema`, `table`, `setColumns`) over a `crossing.Seam` `extensionLeaf`.

1. Near sends the rows on the slice's near → far streams (65537.. for slice 0): row frames carry Arrow with
   columns `c0..` in `setColumns` order; frames with no Arrow (`"<seq> 9999999999999 …"`) carry none. Then
   `STREAM_END` on every one of those streams.
2. Far sends `STREAM_CREDIT {n: 1}` for each frame it takes.
3. Far sends the affected count as one row, one `BIGINT` column, on stream 1; `STREAM_END` on stream 1 and
   on the near → far streams; then `DONE` on control.
4. Near may send a report frame and `STREAM_END`s on far → near streams; far ignores them.
5. `COMMIT` (or `ROLLBACK`) on control; far replies `DONE` (or `ERROR\n<type>\n<message>`), closes control,
   `LINK_END`.

pykit's server calls its insert hook during step 1–3, so a rolled-back insert still reaches Python. n6k-fusion
holds a Python table's rows until `COMMIT`; into a Postgres table they go at step 3, in its transaction.

## Several slices in one plan

`INSERT INTO t SELECT … FROM t` is two: slice 0 sends near the rows it reads, and slice 1 takes them back. Far answers
slice 0 while it waits for slice 1's rows, and writes only once every read has ended.

A `MERGE` whose values near works out is a read, then a `Write` for each clause, each with rows of its own. Near sends a
slice's rows only once it has the count of the one before. They are one statement: a Python table gets one `merge`.

## Any other write

`PLAN` with `ends_transaction = 0`. The root `Slice` wraps a `crossing.Write`: an `extensionLeaf` if it has no source, else
an `extensionSingle` over it, a relation of `sourceWidth` columns that may read any database open on the socket.

- `verb`: 1 INSERT, 2 UPDATE, 3 DELETE. `merge`: a `MERGE`, whatever the verb; `ON CONFLICT` arrives as one.
- Expressions are over `targetColumns`, then the source's columns: `condition` (absent for every row; a MERGE's `ON`), and
  `values` for `setColumns`.
- `actions`, a MERGE's clauses in order: `when`, `type`, `condition`, `columns`, `values`.
- `returning`: the table's columns, and for a MERGE `merge_action`. Far then sends rows where it would send the count.

The rest is as for an insert.

**Row ids.** Where `TABLES_LIST` says `row_ids: true`, near may read a `rowid` (`BIGINT`): the place after the table's last
column in a read's `projection`, which `baseSchema` does not name. It writes by it with `rowid` as the last of
`targetColumns`. It does so where it must work out a value or condition itself. One holds for its transaction: in
Postgres, where the row lies (`ctid`); for a Python table, a number given to each primary key.

## Several databases in one plan (`catalog_plans`)

With `catalog_plans` open, a plan's `namedTable` may be `[catalog, schema, table]` of any database open on the
socket; n6k-fusion builds one DataFusion session holding them all.

## RPC (`REQ_RPC_SCALAR`, op 8)

Not a link: a plain request. The client lists RPCs from `TABLES_LIST`'s `functions` and, with
`table_functions: true`, `table_functions` (one overload; each param `{name, kind: "standard", type, default}`,
`default` as SQL text or null). With `rpc_signatures` open, the client turns named arguments into positions,
so `args` is positional and omitted trailing arguments take the server's defaults.

The client casts an argument to its parameter's `type` only where there is no `default`; it lists one that has a default as
`ANY`, and sends what it is given. n6k-fusion checks each, and answers `ERR` for one of another type. Dates, times,
UUIDs and lists come as text, as DuckDB prints them: `[a, 'b c', NULL]`, with `'` and `\` escaped by `\` within quotes.

Reply: `RESP_SCHEMA` (schema message) before the function has given any rows, one `RESP_CHUNK {arrow: true}` or more per
batch (n6k-fusion keeps to the row limit below), each taking one `CREDIT`, a final
`RESP_CHUNK {arrow: true}` holding the end-of-stream marker (no credit), then `RESP_END {rowcount: null}`.
Chunks are sent as the function gives them. Without credit it is not asked for more. One that fails midway ends in `ERR`,
after the rows it gave. `WHERE` on an RPC's result runs on the client.

`CANCEL {id}` gets `RESP_END {cancelled: true}` unless the request already ended; `CANCEL {ns, id: 0}` closes the
session without a reply. Either stops the function, as does the end of the socket.

## Hello

The client's token is in its `HELLO`. While the host's `authenticate` runs, the client is sent `HELLO_PENDING` every 2
seconds; it gives up after 6 without one. A refusal is `HELLO_ERR`, then a close: 1008 when the host refused the token, 1011
when `authenticate` failed, 1002 for a bad `HELLO` or none within 5 seconds.

`CATALOGS_CHANGED` is sent to a client when a database it may see is added or removed, with all it may see.

## SQL without a session

`QUERY` and `EXEC` run with no `ns` too, and need no `FT_OPEN`: no catalog is then the default, and a table is named in full,
`catalog.schema.table`. Their replies, `CREDIT` and `CANCEL` carry no `ns`. Any other request needs a session.

## The dialect of SQL

The header of `QUERY` and `EXEC` may have a `dialect`: `duckdb`, which it is without one, or `datafusion`. Any other is an
error. A server from before it was added ignores it, and reads the SQL as DuckDB's.

## Limits not in the protocol doc

- A plan is at most 16 MB of text, and names at most 1,024 streams and as many slices.
- A frame of rows is at most half of what its client may use (`client_memory_limit`).
- 64 links may be open on a socket, and 64 requests running. One more is refused, with `LINK_END` or `ERR`.
- `CREDIT` and `STREAM_CREDIT` top a stream up to the 8 it starts with, never more.
- n6k-fusion sends wide rows in frames of about 1 MB.
- At most 2048 rows (DuckDB's `STANDARD_VECTOR_SIZE`) per row frame; the client fails the link otherwise
  (`src/common/n6k_link.cpp`, "rows in one frame").
- `exception_type` on `LINK_END`/`STREAM_END` is DuckDB's `ExceptionTypeToString` spelling (`Invalid Input`,
  `Not implemented`, `INTERRUPT`), not the `…Exception` class names `ERR` frames use.
