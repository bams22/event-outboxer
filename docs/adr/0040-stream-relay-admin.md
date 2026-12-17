# ADR-0040: Search and republish Stream relay messages

## Status

Accepted for 0.12.0.

## Date

2026-12-16

## Context

Every Spring Cloud Stream output shares the event type
`outboxer-stream-relay`. Operators need to find one binding's messages
for an order and give subscribers a chance to process them again.
Archive Replay moves the original row and preserves its ID. A subscriber
that has already recorded that ID may ignore the delivery.

## Alternatives considered

- Extending Replay with a second identity policy makes it easy to
  confuse restoring an event with sending a new message.
- Sending directly from the admin endpoint would bypass the outbox's
  retry and acknowledgement policies. Selecting a broker destination
  would require a routing contract the saved envelope lacks.
- Indexing business fields would require choosing paths, maintaining
  indexes on writes and parsing historical bodies in multiple formats.

## Decision

Opt in with `event-outboxer.relay.stream.admin.enabled=true`. The
authenticated Basic API and secured REST controller share `RelayAdmin`.
Both require the same access as other admin writes. Search uses POST
to keep field values out of URLs. REST requires enforced authority
checks and active method security even when the console is absent.

Search one binding in `[from, until)` by archive time or live creation
time. PostgreSQL uses partial indexes for relay rows and a fixed-size
binding digest followed by exact name comparison. A second index range
includes other envelope representations. The relay uses the registered
serializers to read envelopes. It inspects inner JSON only for an
optional scalar filter. Each page inspects at most 500 candidates and
returns up to 100 matches. The cursor follows the last inspected row.

Republish accepts a request UUID, the original filter and up to 100
distinct archive IDs with exact archive timestamps. Lock the sources in
UUID order and recheck the filter, binding, timestamps and eligibility.
Reject the whole batch on a mismatch. Exclude rows swept at claim time.
The built-in sender requires an acknowledged binding. A custom sender
owns its routing policy and the preview reports an unverified route.

Queue one fresh event per source through `StreamOutboxPublisher.publishAll`.
Keep the archive intact. Preserve the binding, wire body, key, content
type, application headers and priority. Set `outboxer_originalEventId`
to the immediate source. Omit the coalescing key. Start with a fresh
attempt budget and schedule immediately.

## Rationale

The relay owns envelope semantics. The PostgreSQL `RelayStore` owns
candidate queries, row locks and receipts. The starter provides
`RelayTransaction` on the same outbox data source as the publisher.
The built-in path uses the engine's resolved envelope readers and checks
the publisher and storage wiring at startup. The copy operation requires
`READ COMMITTED` so a concurrent retry can see a newly committed receipt.
These optional SPI ports keep Spring out of storage and core and
let both HTTP modules work without a binder dependency.

A unique request ID protects concurrent confirmations and retries after
a lost response. Commit the request, its SHA-256 fingerprint of the
filter and ordered selection, and the source-to-copy mapping with all
new events. An identical retry returns the saved mapping. Reusing the
ID for a different batch is a conflict. Receipts omit raw filters and
message bodies. Cleanup is bounded and removes receipts older than
seven days.

## Consequences

- A confirmation reports queued IDs. Workers send asynchronously to
  the current destination of the stored binding. Each copy keeps its
  fresh `outboxer_eventId` on retries. All current subscribers can
  repeat side effects. Delivery remains at least once.
- Sparse filters can return empty pages with a continuation. Binary and
  malformed bodies remain available for unfiltered copies when their
  envelope is readable.
- V011 and V012 add write and storage costs for relay rows. Plan
  [index builds](../STORAGE.md#relay-administration-rollout) before upgrading.

## Related decisions

- [ADR-0032](0032-spring-cloud-stream-relay-module.md) defines the saved envelope and delivery contract.
- [ADR-0033](0033-archive-dedup-key-and-replay-from-archive.md) defines Replay with the original ID.
- [ADR-0039](0039-embedded-admin-ui.md) defines the authentication boundaries.
- The [operator guide](../STREAM_RELAY_ADMIN.md) covers setup, HTTP requests and recovery.

## Amendment for 0.12.0

The confirmed selection and receipt above still apply to a single
request. [ADR-0041](0041-rate-limited-relay-jobs.md) adds an independent
operation for a whole archive filter. Search includes both relay types.
Bulk preparation excludes coalesced rows and copies with a reported origin.
