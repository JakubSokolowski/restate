# Release Notes for Issue #6063: Admin API waits for the schema on start-up

## Bug Fix / Behavioral Change

### What Changed
A restarting node no longer answers schema reads before it has loaded the current schema (the
registered deployments and services). Until then:

- Admin API routes other than `/health` and `/version` answer `503 Service Unavailable` with
  `Retry-After: 1`.
- SQL queries through `restatectl sql` wait for the schema, and answer `Unavailable` if the node
  shuts down first.

### Why This Matters
Before this change, a node answered for a short time after start-up (tens to hundreds of
milliseconds, longer with a large schema) as if no deployments were registered. For example,
`SELECT * FROM sys_deployment` returned no rows and `GET /deployments` returned an empty list.
Tools that act on these answers, such as a Kubernetes operator that removes deployments it no
longer sees, could remove deployments that were still in use.

### Impact on Users
- Clients that call the admin API right after a node starts can get a `503`. Retry it.
- If the metadata store is unreachable when a node starts, the `503` lasts until it is reachable
  again. `/health` keeps answering, so readiness probes do not change.
- Nothing changes for nodes without the admin role.

### Related Issues
- Issue #6063: Admin API answers `/query` with an empty `sys_deployment` while a restarting node is
  still loading its schema
