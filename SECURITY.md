# Threat model

Who is trusted, who is the attacker, and what n6k-fusion must guarantee. Code and reviews are judged
against it, and changes to the model are made here.

## Trusted

- **Host.** Authenticates each client, before it serves one or in `authenticate`, chooses what it is served, and writes the grants and the context. Limits how
  many connections a client opens: memory is limited for each.
- **Provider code.** Python tables, write hooks and RPCs are the host's code.
- **Upstream databases.** Such as the Postgres server behind a provider, or a remote n6k server (`ConnectN6k`). To a
  remote, all clients are the one its token names: what each may do is for the grants here. New rows are checked before
  they are sent, so a trigger there can still change one afterwards.

## Attacker

- **Client.** Sends any frame and any plan. Nothing it sends is safe because the n6k client would not send it.

## Boundary

- **Grants.** The client reaches only the granted tables, verbs, rows and RPCs. A database is not served without any:
  `"*"` grants every table and RPC that has no entry of its own, those added later too.
- **RPC.** Host code. What it does for a client who may call it is up to it.

- **`include`.** A client a database is not there for is told nothing of it: opening it says what opening a name that is
  not served does.
- **A server's provider.** What one server serves of another (`Server.provider`) keeps the grants and `include` it has
  there. Those it is given here can only narrow them.
- **Text frames.** For the host's handler, which n6k-fusion passes them to unread.

## n6k-fusion must

- Serve nothing before the client is authenticated, and never repeat its token: not in an error, a log or an event.
- Serve only what the host served to that client.
- Check every plan on the server, and refuse any table, operation or function it does not allow.
- Never let client input change the structure of the SQL it runs.
- Apply grants on the server or the provider, never the client.
- Never reveal a hidden row through results, row counts, or an expression that fails on it.
- Keep clients apart: one client's context and transactions never affect another's.
- Never give a client the host's filesystem, network or credentials.
- Survive hostile frames and plans: no crash, no hang, no unbounded memory. What is held for clients is counted, for each
  connection and for all (`client_memory_limit` and `memory_limit`); a statement that needs more fails. What Python code
  builds before it returns it is not counted, nor are the rows kept of a cached Python table, nor is what the Parquet
  reader decodes: each scan reads one file at a time.

## User error

A mistake by the trusted host. It is not a vulnerability. n6k-fusion should fail with a clear error where it
can, but it does not have to stay safe. Examples:

- Granting more than intended, such as with `"*"`.
- Granting a view that exposes more than intended.
- An RPC that does not check who is calling it.

## Accepted leaks

- **Error text** from upstream databases and provider code reaches the client, and the host's `on_event`. It can quote a
  value.
- **Constraints reveal that a hidden row exists.** A write that breaks a unique or foreign key fails, even when the
  row it conflicts with is hidden.
