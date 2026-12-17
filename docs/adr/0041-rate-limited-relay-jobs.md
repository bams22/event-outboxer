# ADR-0041: Rate-limited relay jobs

## Status

Accepted for 0.11.0.

## Date

2026-12-16

## Context

An operator may need to republish a million archived messages for one
Spring Cloud Stream binding. The operator needs a count before approving
the work, a way to control the load on subscribers and a record of what
was sent. Several application replicas may process the same outbox.

## Alternatives considered

- Counting and rerunning the filter can select different rows after the
  operator confirms. A long database snapshot holds resources while
  waiting for a decision.
- Creating every copy up front with staggered due times fills the hot
  table. After an outage all overdue copies could run at once.
- A per-process limiter multiplies the rate by the replica count. A
  limiter only on copy creation leaves retries and accumulated copies
  free to burst.

## Decision

Add an opt-in [bulk operation](../STREAM_RELAY_ADMIN.md#bulk-jobs).
`RelayJobs` exposes the controls. `RelayJobStore` and its transaction
port persist jobs, selections and delivery outcomes in the same
PostgreSQL database as the outbox. The relay owns envelope decoding,
binding checks and scheduling. The admin modules depend on the SPI.

1. Reserve one open job per binding. Repeating a preparation request with
   the same UUID and filter returns the retained job. Scan the archive
   in short transactions, advancing a durable cursor. Cap the exclusive
   end at job creation. Save eligible IDs and archive timestamps, excluding
   coalesced rows and copies reporting an origin.
2. Present the exact saved count and estimated duration. A nonempty
   selection waits for explicit confirmation. Operator commands check
   the control version, which progress updates leave unchanged.
3. Recheck originals in small batches. Skip stale entries. Commit new
   outbox rows and their item mappings together. Keep at most two batches
   outstanding at a steady rate. Include confirmed copies until their
   active outbox rows are finalized. When the limit drops, wait for the
   excess to drain.
4. Reserve `outboxer-stream-relay-bulk` for these copies. It has its own
   poller and executor and shares the normal relay's sender and key lock.
   After locking, the engine consults `DispatchGate`. The store uses the
   job row and PostgreSQL clock to admit attempts across replicas in
   100 ms intervals. Retries also need a permit. Deferral releases the
   claim without spending an attempt. Unused capacity expires. The
   worker's configured ceiling also applies to previously started jobs.
5. Record a successful sender acknowledgement before outbox finalization.
   If a worker reclaims a confirmed copy, it can finalize without sending
   again. A late confirmation supersedes a failed or unknown result.
   A crash before recording the acknowledgement can still cause
   duplicate delivery with the same copy ID.

Pause stops new copies and permits. Cancellation stops creating copies
and drains queued work at the configured rate. Generic re-enable and
replay exclude the reserved event type.

## Consequences

The saved list reflects a sequence of reads. Retention and replay may
remove originals between selection and enqueue. The [schema](../STORAGE.md#relay-administration-rollout)
stores the filter value and one item per match, with no payload snapshot.
Terminal jobs become eligible for incremental cleanup after seven days.

The rate limits attempts for one binding on this outbox. Subscriber
processing and other traffic to the same destination require separate
monitoring. A missing copy without recorded confirmation has an unknown
outcome. [Automatic disabled cleanup](0019-admin-and-retention-surface.md)
preserves copies whose items are still `QUEUED` so the worker can
record a known failure before the copy disappears.

## Related decisions

- [ADR-0032: Spring Cloud Stream relay](0032-spring-cloud-stream-relay-module.md)
- [ADR-0040: Search and republish Stream relay messages](0040-stream-relay-admin.md)
- [ADR-0015: At-least-once semantics](0015-at-least-once-semantics.md)
