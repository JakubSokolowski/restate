# Release Notes for Issue #5789: Metrics for partition-to-partition message delivery

## New Feature

### What Changed
When an invocation calls or sends a message to a service on another partition, the source partition
hands the message to the target partition. Nodes now report histograms that show how this delivery
is running. These metrics carry the label `client="shuffler"`.

The same metrics also cover requests that reach partitions through a node's ingress, such as the
ingestion API, Kafka subscriptions and the admin API. Those carry the label `client="ingress"`.

- `restate_ingestion_client_permit_wait_duration_seconds`: how long messages waited for in-flight
  memory budget before they were accepted for delivery.
- `restate_ingestion_client_response_latency_seconds`: how long the target partition took to
  respond to a batch of messages. It's labeled with the target `partition_id` and the `outcome`:
  - `ack`: the target partition accepted the batch.
  - `not_leader`: the batch reached a node that doesn't lead the target partition, so it's retried
    against the new leader.
  - `internal`: the target partition hit an error.
  - `rpc_error`: the connection failed.
  - `unknown`: the target partition sent back a response this node didn't recognize.
- `restate_ingestion_client_batch_size_bytes` and `restate_ingestion_client_batch_records_count`:
  the size and number of messages of each batch sent to a partition.
- `restate_ingestion_client_memory_budget_bytes` and
  `restate_ingestion_client_memory_budget_in_use_bytes`: gauges of the in-flight memory budget and
  how much of it is held by messages that haven't been accepted by their target partition yet.

### Why This Matters
A slow or stalled partition leader can use up a node's delivery budget. Messages between partitions
on that node then stop moving, and until now this only showed up indirectly. Budget in use
approaching the budget is an early warning that delivery is about to be held back. If permit wait times
stay well above zero for more than a few seconds, delivery is being held back. You can alert on
that, then use the per-partition response latency to find the partition causing it.

### Impact on Users
- New metrics only. Existing behavior is unchanged.
- For response latency, each node reports an `ack` series for every partition it sends messages to,
  plus a series for each other outcome only once that outcome has happened for the partition.

### Migration Guidance
No action is needed.

### Related Issues
- Issue #5789: Expose IngestionClient budget usage and permit wait time metrics
