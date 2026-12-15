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
`crossing.Slice` `extensionSingle`; other crossing extensions are `Seam`, `Write`, `MaterializedCte`, `CteRef`.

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

## An update or delete

`PLAN` with `ends_transaction = 0`; the root `Slice` wraps a `crossing.Write` `extensionLeaf` (`verb` 2 or 3)
with no input: `targetColumns`, `condition` (absent for every row) and, for UPDATE, `setColumns` and `values`,
Substrait expressions over `targetColumns`. Far replies as for an insert, without the near → far streams: the
affected count on stream 1, `STREAM_END` on it, `DONE`; then `COMMIT`/`ROLLBACK`.

A change to a Postgres table runs there with the statement, in its transaction. For a Python table,
n6k-fusion reads the rows as `SELECT targetColumns, values FROM table WHERE condition` (the client plan's function
extensions kept), applies the grant's filter, and holds primary keys (and new values) until `COMMIT`.

## Several databases in one plan (`catalog_plans`)

With `catalog_plans` open, a plan's `namedTable` may be `[catalog, schema, table]` of any database open on the
socket; n6k-fusion builds one DataFusion session holding them all.

## RPC (`REQ_RPC_SCALAR`, op 8)

Not a link: a plain request. The client lists RPCs from `TABLES_LIST`'s `functions` and, with
`table_functions: true`, `table_functions` (one overload; each param `{name, kind: "standard", type, default}`,
`default` as SQL text or null). With `rpc_signatures` open, the client turns named arguments into positions,
so `args` is positional and omitted trailing arguments take the server's defaults.

Reply: `RESP_SCHEMA` (schema message), one `RESP_CHUNK {arrow: true}` or more per batch (n6k-fusion
keeps to the row limit below), each taking one `CREDIT`, a final
`RESP_CHUNK {arrow: true}` holding the end-of-stream marker (no credit), then `RESP_END {rowcount: null}`.
`WHERE` on an RPC's result runs on the client.

`CANCEL {id}` gets `RESP_END {cancelled: true}` unless the request already ended; `CANCEL {ns, id: 0}` closes the
session without a reply.

## Limits not in the protocol doc

- At most 2048 rows (DuckDB's `STANDARD_VECTOR_SIZE`) per row frame; the client fails the link otherwise
  (`src/common/n6k_link.cpp`, "rows in one frame").
- `exception_type` on `LINK_END`/`STREAM_END` is DuckDB's `ExceptionTypeToString` spelling (`Invalid Input`,
  `Not implemented`, `INTERRUPT`), not the `…Exception` class names `ERR` frames use.
