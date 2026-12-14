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
`COMMIT`/`ROLLBACK`, answered with `DONE` before control closes.

## RPC (`REQ_RPC_SCALAR`, op 8)

Not a link: a plain request. The client lists RPCs from `TABLES_LIST`'s `functions` and, with
`table_functions: true`, `table_functions` (one overload; each param `{name, kind: "standard", type, default}`,
`default` as SQL text or null). With `rpc_signatures` open, the client turns named arguments into positions,
so `args` is positional and omitted trailing arguments take the server's defaults.

Reply: `RESP_SCHEMA` (schema message), `RESP_CHUNK {arrow: true}` per batch, each taking one `CREDIT`, a final
`RESP_CHUNK {arrow: true}` holding the end-of-stream marker (no credit), then `RESP_END {rowcount: null}`.
`WHERE` on an RPC's result runs on the client.

`CANCEL {id}` gets `RESP_END {cancelled: true}` unless the request already ended; `CANCEL {ns, id: 0}` closes the
session without a reply.

## Limits not in the protocol doc

- At most 2048 rows (DuckDB's `STANDARD_VECTOR_SIZE`) per row frame; the client fails the link otherwise
  (`src/common/n6k_link.cpp`, "rows in one frame").
- `exception_type` on `LINK_END`/`STREAM_END` is DuckDB's `ExceptionTypeToString` spelling (`Invalid Input`,
  `Not implemented`, `INTERRUPT`), not the `…Exception` class names `ERR` frames use.
