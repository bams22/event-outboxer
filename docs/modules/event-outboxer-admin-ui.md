# event-outboxer-admin-ui

An embedded Spring MVC console for the outbox in **one application**.
Operators can look up an event, inspect its last failure, check worker
heartbeats and re-enable or replay a batch. All operations use one
administrator permission. Anyone with access can read payloads and
trace context and can permanently delete rows.

## Install

In a servlet application with the outbox starter and PostgreSQL adapter,
import the [BOM](event-outboxer-bom.md) and add one dependency.

```xml
<dependency>
    <groupId>io.github.bams22</groupId>
    <artifactId>event-outboxer-admin-ui</artifactId>
</dependency>
```

The module is new in 0.11. Use `0.11.0-SNAPSHOT` for a local build of this
checkout. The JAR includes the HTML, CSS and JavaScript. Building and serving
it requires no Node.js, CDN or separate web server. The default screens
use existing tables. For optional [Stream Relay](../STREAM_RELAY_ADMIN.md),
apply the [relay migrations](../STORAGE.md#relay-administration-rollout).
When upgrading from 0.10, follow the
[database upgrade procedure](../STORAGE.md#upgrading-flyway-history-from-0100)
before enabling replay.

Choose **one** mode below. Both `event-outboxer.admin.ui.enabled` and
`event-outboxer.admin.rest.enabled` default to `false`. Setting
`event-outboxer.enabled=false` also switches off the UI.

## Basic

Use this mode for a dedicated administrator account, including in an
application without Spring Security. Supply both values through your
deployment's secret manager.

```yaml
event-outboxer:
  admin:
    ui:
      enabled: true
      auth:
        mode: BASIC
        basic:
          username: ${OUTBOX_ADMIN_USERNAME}
          password: ${OUTBOX_ADMIN_PASSWORD}
```

Open `/outbox-ui/` on the application port and enter the username and
password. The browser sends HTTP Basic credentials on each request to
`/outbox-ui/api/**`. The module checks the credentials before reading or
changing data. All POSTs, including relay searches, also require a matching
`Origin` and `X-Outbox-UI: 1`.
The UI supplies both. Keep REST disabled unless you need a separate,
secured REST endpoint.

If the host already uses Spring Security, reserve the UI path for this
module. Allow the page and its assets through the host filters. Route
the UI API to the module without consuming its Basic header or requiring
a session CSRF token there. For example, an application **with its own
catch-all security chain** can place this narrower chain first.

```java
@Bean
@Order(1)
SecurityFilterChain outboxUi(HttpSecurity http) throws Exception {
    return http
            .securityMatcher("/outbox-ui", "/outbox-ui/**")
            .authorizeHttpRequests(auth -> auth
                    .requestMatchers(HttpMethod.GET, "/outbox-ui", "/outbox-ui/**").permitAll()
                    .requestMatchers(HttpMethod.POST, "/outbox-ui/api/**").permitAll()
                    .anyRequest().denyAll())
            .csrf(csrf -> csrf.ignoringRequestMatchers("/outbox-ui/api/**"))
            .build();
}
```

Only use this example for a dedicated UI prefix. The module protects the
API inside its own routes. Keep all other endpoints and their CSRF rules
in your host chain. A custom chain replaces
[Spring Boot's default web security](https://docs.spring.io/spring-boot/3.5/reference/web/spring-security.html).
Check any servlet filters registered outside the security chain too.

## Application token

Use this mode when the application already authenticates API requests with
a header. It keeps the application's user identities and its existing
[admin REST](event-outboxer-admin-rest.md) permission.

```yaml
event-outboxer:
  admin:
    rest:
      enabled: true
      required-authority: OUTBOX_ADMIN
    ui:
      enabled: true
      auth:
        mode: APPLICATION_TOKEN
        token:
          header-name: Authorization
          prefix: Bearer
```

1. Enable `@EnableMethodSecurity` in the application's security configuration.
   Keep `event-outboxer.admin.rest.enforce-authority=true`.
2. Allow unauthenticated GETs for `/outbox-ui` and `/outbox-ui/**` so the
   operator can load the sign-in form. Protect `/outbox-admin/**` with the
   application's stateless token authentication, including POST requests.
   The host must accept these calls without cookies or a session CSRF token.
   Keep CSRF protection for routes using browser-managed credentials.
3. Grant the operator the exact configured authority. A role named
   `ROLE_OUTBOX_ADMIN` and an authority named `OUTBOX_ADMIN` are distinct.
4. Paste the token alone into **Access token**. The browser sends
   `Authorization: Bearer <token>` to the REST controller. The application
   verifies it and supplies the authenticated principal. The controller
   checks the authority on every operation.

For a service reading a raw token from `X-Auth-Token` change only these
properties. The server-side authentication filter must read that header.

```properties
event-outboxer.admin.ui.auth.token.header-name=X-Auth-Token
event-outboxer.admin.ui.auth.token.prefix=
```

The UI has no token issuer or refresh endpoint. A `401` returns the
operator to sign-in. A `403` indicates denied access. Check the authority,
host filters and CSRF settings. There is no fallback to Basic.

## Deployment checks

- Use HTTPS in production, including for [HTTP Basic](https://www.rfc-editor.org/rfc/rfc7617.html).
  Limit access to operators and redact authorization headers, including
  custom token headers, in application and proxy logs.
- The sign-in page, static assets and `GET /outbox-ui/config` contain
  public settings such as the application name, mode, API path and token
  header format. The UI keeps credentials in the current tab's memory and
  clears them on sign-out or reload. API calls stay on the same origin
  and refuse redirects.
- Change the mount with `event-outboxer.admin.ui.base-path`. Use a local
  path without a trailing slash. When REST is enabled, its base path
  must be separate. Include the application's context and servlet paths
  in the browser URL. A reverse proxy must preserve the external scheme,
  host and port or supply trusted forwarded headers to the application.
- Even in Basic mode, enabling REST alongside the UI requires a working
  `@PreAuthorize` guard and `enforce-authority=true`. Startup fails if
  this leaves another path to the same operations unprotected. Actuator
  exposure and permissions remain independent.

## Operator workflow

| Screen | What to check |
|---|---|
| Dashboard | Queue totals, snapshot time and [pending types](../OBSERVABILITY.md#pending-event-types). A missing local poller may be normal on a publish-only node. |
| Events | Filter the active queue by status and type. Look up a UUID to check the active row first, then the archive. |
| Disabled | Check when the event entered `DISABLED` and why. Fix the cause before re-enabling one event or a batch. Re-enable resets the attempt budget and clears the disabled timestamp. |
| Archive | Filter by type and archive time. Open the archived row even if a newer active event shares its UUID. Replay queues it again, subject to coalescing. |
| [Stream Relay](../STREAM_RELAY_ADMIN.md) | Search by output binding, time and a JSON field. Republish selected archive entries with fresh IDs. The original rows stay archived. |
| [Bulk jobs](../STREAM_RELAY_ADMIN.md#bulk-jobs) | Prepare all eligible archive matches, check the exact count and estimated duration, then start, pause, adjust the rate or cancel. Inspect each copy's outcome. |
| Workers | See registered workers, their latest heartbeat and graceful-stop flag. Missing fields mean the registry has no such information. |
| Event details | Inspect timestamps, priority, attempts, failure, deduplication key, trace context and payload. Binary payloads are shown as Base64. |

Dashboard and Workers refresh every ten seconds while auto-refresh is on.
The overview can reflect a cached metrics snapshot. A storage adapter can
report archive listing as unavailable. PostgreSQL retains readable archive
rows when archiving new events is switched off.

Confirm each write. Review the target, time window and batch size before
submitting. Purge requires typing `DELETE`. For disabled events, specify
an exact type or explicitly select **All event types**. Manual purge
and bulk re-enable filter by **creation time**. They ignore
[automatic retention](../CONFIGURATION.md#event-outboxerretention),
including type exemptions. Archive purge applies to all types before
the cutoff, regardless of list filters.
A small affected count can
mean another transaction held locks. Inspect the remaining rows before
repeating a batch. If a response is lost, check the event state before
trying again. The UI does not automatically retry writes.

**Stream Relay** appears only after sign-in when `GET /overview` reports
`relayEnabled=true`. Check the current destination before republishing.
All current subscribers may act on a copy. For an unknown outcome, choose
**Retry same request** to reuse the confirmation ID and retrieve the
receipt. A new confirmation can create another set of copies.

When `relayBulkEnabled=true`, **Republish all matching** prepares a
list across all archive pages. Confirm the rate in **Bulk jobs** to
start delivery. The job continues after sign-out. **Pause** holds new
sends. **Cancel job** lets already queued copies drain at the chosen
rate, even when the job was paused.

See the [PostgreSQL example](../../examples/spring-boot-postgres/README.md)
for the `admin-ui` profile, the [configuration reference](../CONFIGURATION.md#event-outboxeradminui)
for defaults and [ADR-0039](../adr/0039-embedded-admin-ui.md) for the security boundary.
