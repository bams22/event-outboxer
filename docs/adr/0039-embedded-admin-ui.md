# ADR-0039: Embedded admin UI and authentication boundaries

## Status

Accepted for 0.12.0.

## Date

2026-12-16

## Context

Operators need to inspect failures and queue delays, check workers and
replay archived events without scripting requests or accessing the
database. Some applications authenticate operators through a token
filter. Others have no Spring Security dependency. The existing REST
controller relies on method security for its authority check, which
has no effect when Spring Security is absent.

## Alternatives considered

- A separate web application would need deployment, routing and a way
  to exchange credentials across origins.
- Sending every request to the existing REST controller would make Basic
  depend on the host's security setup. An automatically installed
  `SecurityFilterChain` can replace
  [Spring Boot's default protection](https://docs.spring.io/spring-boot/3.5/reference/web/spring-security.html)
  for unrelated routes.
- An optional JAR can serve a same-origin console, keep both choices
  explicit and reuse the operation implementations.

## Decision

Publish `event-outboxer-admin-ui` as an opt-in Spring MVC module. Its
resources are served by an enabled router only. The sign-in page reads
public settings from `/outbox-ui/config`. Credentials stay in tab memory.
Each deployment selects one authentication mode with no fallback.

- **BASIC** checks the configured account on every request to a private
  API under the UI prefix. A filter on the complete group of API routes
  checks credentials before the handler runs. A matching origin and a
  custom request header are required for writes. The REST controller
  stays off unless separately enabled.
- **APPLICATION_TOKEN** sends the token in the configured header to the
  existing REST controller. The application authenticates each request.
  The controller checks its configured authority for every operation.
  This mode registers no private UI API.

When the UI and REST are both enabled, startup requires the REST controller
to have active method security, enforced authority checks and a distinct
base path. The module does not register a global authentication provider,
user or security chain. Actuator exposure remains a host decision.

## Rationale

The two HTTP handlers authorize requests at their own boundaries and
delegate to `AdminOperations` in `event-outboxer-admin-rest`. Both use the
same DTOs, validation, cursors and mutation semantics. Neither needs the
engine or a particular storage adapter. Spring MVC belongs in these
integration modules. Core, SPI and storage remain Spring-free.

The overview uses the store's metrics snapshot. The registry supplies
heartbeat and graceful-stop data without changing `WorkerInfo`. Archive
listing uses a descending `(archived_at, id)` cursor. A separate detail
route resolves the archived row even when its ID also exists in the
active table.

## Consequences

- A normal Maven build bundles the console. It needs no external
  JavaScript service or database migration.
- Custom stores can opt into archive listing. Existing registries
  inherit a default that reports unknown heartbeat and stop status.
- One administrator can read payloads and execute all writes. Basic
  uses a shared account. Use application tokens where individual
  operator identity matters.
- The host must reserve the UI prefix, enforce HTTPS in production and
  preserve the external origin at a trusted reverse proxy. Browser
  confirmations guard against operator mistakes. Authorization remains
  mandatory on direct API calls.

## Related decisions

- [ADR-0016](0016-maven-module-structure.md) covers the module boundary.
- [ADR-0019](0019-admin-and-retention-surface.md) defines the admin SPI and REST guard.
- [ADR-0033](0033-archive-dedup-key-and-replay-from-archive.md) defines replay.
- [Module guide](../modules/event-outboxer-admin-ui.md) gives deployment examples.
