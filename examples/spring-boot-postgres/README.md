# event-outboxer example — Spring Boot + PostgreSQL

Creating an order publishes a `SEND_ORDER_CONFIRMATION` event in the same
transaction. The handler records one confirmation request per event id,
even if the engine delivers the event twice.

## Prerequisites

- JDK 25 or newer (library baseline)
- Maven 3.9+ (or use the wrapper from the parent project)
- Docker for the `docker-compose.yml` services (PostgreSQL 15, KeyDB 6)

## Reusing a database from the 0.10.0 example

Skip this section for a fresh database. The example's own V001 now
supports repeated execution. With the example stopped, update its
original checksum once in `public.flyway_schema_history` using the
[example upgrade script](upgrade/0.11.0-flyway.sql).

```bash
docker exec -i outboxer-example-pg psql -U outbox -d outbox -v ON_ERROR_STOP=1 \
  < upgrade/0.11.0-flyway.sql
```

The example imports the released BOM by default. When also upgrading
the library to 0.11, follow the separate
[outbox history procedure](../../docs/STORAGE.md#upgrading-flyway-history-from-0100)
for `event_outboxer.flyway_schema_history`.

## Run

```bash
cd examples/spring-boot-postgres

# 1. Start Postgres (and KeyDB for later experiments):
docker compose up -d

# 2. Launch the app:
../../mvnw spring-boot:run
```

The application listens on `http://localhost:8080`. Create an order:

```bash
curl -X POST http://localhost:8080/orders \
  -H 'content-type: application/json' \
  -d '{"customerId":"cust-1","email":"me@example.com","totalCents":1999}'
```

The response contains the new order id. The handler logs the request
when it processes the event.

```
queued confirmation for order <id> (attempt 1)
```

## Open the admin UI

The optional `admin-ui` Maven profile uses the local 0.11.0 snapshot. It
adds the UI dependency and activates the matching Spring profile for
`spring-boot:run`. The usual example still uses the released BOM. Start
with a fresh demo database or follow both upgrade procedures above.

From the repository root, install the snapshot and start the example
with PostgreSQL running. Supply `OUTBOX_ADMIN_USERNAME` and
`OUTBOX_ADMIN_PASSWORD` through the environment before launching it.

```bash
./mvnw -B -ntp -DskipTests install
cd examples/spring-boot-postgres
docker compose up -d
../../mvnw -Padmin-ui spring-boot:run
```

Open [Event Outboxer](http://127.0.0.1:8080/outbox-ui/) and sign in.
Create an order with the request above, using `127.0.0.1` as the host.
Open **Archive** and select the new `SEND_ORDER_CONFIRMATION` event.
**Replay** returns it to the queue. The confirmation handler recognizes
the delivery and skips creating a second request.

The profile binds the service to loopback, enables archiving and uses
the isolated Basic API. It leaves `/outbox-admin` disabled. For HTTPS
deployment and application tokens, see the
[UI guide](../../docs/modules/event-outboxer-admin-ui.md).

Run `../../mvnw -Padmin-ui verify` for the packaged UI integration test.
It supplies its own test credentials and a disposable PostgreSQL instance.

## How duplicate delivery works

The demo stores a request in `confirmation_requests`. It sends no email.
[SendOrderConfirmationHandler](src/main/java/com/example/outbox/SendOrderConfirmationHandler.java)
performs two writes in one Spring transaction using the same `DataSource`.

1. Insert `ctx.eventId()` into `handled_confirmations`. PostgreSQL's
   primary key arbitrates concurrent deliveries. A second insert waits
   for the first transaction. If the first commits, `ON CONFLICT DO NOTHING`
   affects zero rows and the handler returns `EventOutcome.skip(...)`.
2. Insert the confirmation request. If that fails, the exception rolls
   back both writes. A waiting delivery or a later retry can then insert
   the marker and create the request.

If a worker exits after committing but before finalizing the outbox row,
the next delivery finds the marker. Archive replay keeps the event id,
so the handler returns `Skip`. To request another confirmation on purpose,
publish a new event. Keep the marker for as long as a retry or replay
can arrive, even after a sender removes the request.

A separate sender can use `confirmation_requests.event_id` as the
idempotency key at a provider that supports it. A PostgreSQL rollback
cannot undo a request the provider has already accepted.

## Run the delivery tests

From `examples/spring-boot-postgres`, run the tests with Docker available.
Spring Boot starts an isolated PostgreSQL 15 container through Testcontainers.
The tests exercise two concurrent deliveries, a failed request followed by
a successful retry, and `OutboxAdmin.replayFromArchive` with the running engine.

```bash
../../mvnw -B -ntp verify
```

To try a locally installed build, pass its version with
`-Doutboxer.version=0.11.0-SNAPSHOT`.

## Try the publication rollback guarantee

Add `orderRepository.save(null)` after the `publisher.publish(...)` call in
`OrderService.createOrder(...)` — the transaction rolls back and **no event is
persisted**. The handler is not triggered. Verify with:

```sql
SELECT count(*) FROM event_outboxer.events;
SELECT count(*) FROM orders;
```

## Useful endpoints

- `http://localhost:8080/actuator/health/outbox` — engine state + backlog.
- `http://localhost:8080/actuator/prometheus` — Micrometer metrics
  prefixed `event_outboxer.*`, one `event_type` tag per per-event signal.

Field-level reference, the full metric catalogue and a troubleshooting
playbook live in [docs/OBSERVABILITY.md](../../docs/OBSERVABILITY.md).

## Explore the schema

```bash
docker exec -it outboxer-example-pg psql -U outbox
```

```sql
\dt event_outboxer.*   -- events, workers, event_archive, entity_locks + the outbox's
                       -- own flyway_schema_history (ADR-0028); public.flyway_schema_history
                       -- holds V001__orders and V002__order_confirmations
SELECT event_id, order_id, total_cents FROM confirmation_requests;
SELECT event_id, handled_at FROM handled_confirmations;
SELECT event_type, status, attempts, run_at
  FROM event_outboxer.events
  ORDER BY created_at DESC LIMIT 5;
SELECT * FROM event_outboxer.workers;
```
