# Objective

Use the n6k protocol to provide an intuitive, rational and thought-out server. It doesn't need to behave like DuckDB.

## What it does

A client sends part of a query. The server checks it, runs it on the databases it serves, and sends back the result.

## Where work runs

Work runs as close to the data as it can. Each layer declares what it can run, and the layer above does the rest.

```sql
SELECT foo(name) FROM db.users WHERE id > 10;
```

| Who can run `foo` | Provider | Server | Client |
|---|---|---|---|
| provider | filters, runs `foo` | passes rows on | receives the result |
| server, not provider | filters | runs `foo` | receives the result |
| client only | filters | passes rows on | runs `foo` |

This assumes the provider can run `id > 10`. If it can't, the filter moves up a layer in the same way.

- A provider that can't run `foo` is not an error: the server runs it.
- The server tells the client what it can run. A plan that calls anything else is refused.
- Grants are always applied by the server or provider, never the client. Moving work up a layer must never expose a hidden row.

## Rules

- **No SQL injection.** Client input never changes the structure of the SQL we run.
- **Grants are enforced by the server**, never left to the client.
- **Never silently wrong.** If it can't be done correctly, refuse it with a clear error.
- **Transactions are all or nothing:**

| Databases written in the transaction | Allowed? | Today |
|---|---|---|
| any without transaction support | no, only a single write on its own | works |
| one, with transactions or 2PC | yes | works |
| several, at most one without 2PC | yes | not built: refused |
| several, two or more without 2PC | no | refused |
