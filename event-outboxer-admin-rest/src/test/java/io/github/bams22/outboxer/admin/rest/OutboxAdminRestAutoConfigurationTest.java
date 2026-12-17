/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.admin.rest;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.domain.WorkerInfo;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.OutboxAdmin;
import io.github.bams22.outboxer.spi.OutboxDiagnostics;
import io.github.bams22.outboxer.spi.WorkerRegistry;
import io.github.bams22.outboxer.storage.inmemory.InMemoryEventStore;
import io.github.bams22.outboxer.storage.inmemory.InMemoryOutboxAdmin;
import io.github.bams22.outboxer.storage.inmemory.InMemoryWorkerRegistry;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;

/**
 * Registration and the security fail-fast of the admin REST auto-configuration. Spring Security IS
 * on the test classpath, so with method security absent the context must refuse to start.
 */
class OutboxAdminRestAutoConfigurationTest {

    @Test
    void relayCannotBeEnabledOnOpenRestEvenIfTheHostAllowsOtherOpenOperations() {
        runner.withBean(
                        io.github.bams22.outboxer.spi.RelayAdmin.class,
                        () ->
                                org.mockito.Mockito.mock(
                                        io.github.bams22.outboxer.spi.RelayAdmin.class))
                .withPropertyValues(
                        "event-outboxer.admin.rest.enabled=true",
                        "event-outboxer.admin.rest.enforce-authority=false")
                .run(
                        ctx -> {
                            assertThat(ctx).hasFailed();
                            assertThat(ctx.getStartupFailure()).hasMessageContaining("relay");
                        });
    }

    private final WebApplicationContextRunner runner =
            new WebApplicationContextRunner()
                    .withConfiguration(
                            AutoConfigurations.of(OutboxAdminRestAutoConfiguration.class))
                    .withUserConfiguration(AdminBeans.class);

    @Test
    void bulkRelayJobsAloneRequireSecuredRest() {
        runner.withBean(
                        io.github.bams22.outboxer.spi.RelayJobs.class,
                        () ->
                                org.mockito.Mockito.mock(
                                        io.github.bams22.outboxer.spi.RelayJobs.class))
                .withPropertyValues(
                        "event-outboxer.admin.rest.enabled=true",
                        "event-outboxer.admin.rest.enforce-authority=false")
                .run(
                        ctx -> {
                            assertThat(ctx).hasFailed();
                            assertThat(ctx.getStartupFailure()).hasMessageContaining("relay");
                        });
    }

    @Test
    void includesLocalPollerInformationWhenDiagnosticsAreAvailable() {
        var types = List.of(new OutboxDiagnostics.PendingType("T", 3, null, null, true));
        runner.withBean(OutboxDiagnostics.class, () -> () -> types)
                .withPropertyValues(
                        "event-outboxer.admin.rest.enabled=true",
                        "event-outboxer.admin.rest.enforce-authority=false")
                .run(
                        ctx ->
                                assertThat(ctx.getBean(OutboxAdminController.class).pendingTypes())
                                        .containsEntry("types", types));
    }

    @Test
    void includesHeartbeatAndGracefulStopWhenARegistryIsAvailable() {
        var registry = new InMemoryWorkerRegistry();
        var worker = new WorkerId("worker-a");
        var started = Instant.parse("2026-03-01T10:00:00Z");
        registry.register(
                WorkerInfo.builder()
                        .id(worker)
                        .host("host-a")
                        .startedAt(started)
                        .pid(123)
                        .metadata(Map.of())
                        .build());
        registry.heartbeat(worker, started.plusSeconds(5));

        runner.withBean(WorkerRegistry.class, () -> registry)
                .withPropertyValues(
                        "event-outboxer.admin.rest.enabled=true",
                        "event-outboxer.admin.rest.enforce-authority=false")
                .run(
                        ctx -> {
                            var controller = ctx.getBean(OutboxAdminController.class);
                            assertThat(controller.workers())
                                    .isEqualTo(
                                            new AdminDtos.WorkersResponse(
                                                    List.of(
                                                            new AdminDtos.WorkerResponse(
                                                                    "worker-a",
                                                                    "host-a",
                                                                    123,
                                                                    "2026-03-01T10:00:00Z",
                                                                    "2026-03-01T10:00:05Z",
                                                                    false)),
                                                    true));

                            registry.heartbeat(worker, started.plusSeconds(10));
                            registry.markGracefulStop(worker);
                            assertThat(controller.workers().workers())
                                    .containsExactly(
                                            new AdminDtos.WorkerResponse(
                                                    "worker-a",
                                                    "host-a",
                                                    123,
                                                    "2026-03-01T10:00:00Z",
                                                    "2026-03-01T10:00:10Z",
                                                    true));
                        });
    }

    @Test
    @DisplayName("disabled by default: no controller bean")
    void disabledByDefault() {
        runner.run(ctx -> assertThat(ctx).doesNotHaveBean(OutboxAdminController.class));
    }

    @Test
    void masterSwitchDisablesRestEvenWhenExplicitlyEnabled() {
        runner.withPropertyValues(
                        "event-outboxer.enabled=false", "event-outboxer.admin.rest.enabled=true")
                .run(ctx -> assertThat(ctx).doesNotHaveBean(OutboxAdminController.class));
    }

    @Test
    @DisplayName("enabled + security on classpath + no method security → context fails fast")
    void failsFastWithoutMethodSecurity() {
        runner.withPropertyValues("event-outboxer.admin.rest.enabled=true")
                .run(
                        ctx -> {
                            assertThat(ctx).hasFailed();
                            assertThat(ctx.getStartupFailure())
                                    .hasStackTraceContaining("@EnableMethodSecurity");
                        });
    }

    @Test
    @DisplayName("enabled + method security active → controller registered")
    void startsWithMethodSecurity() {
        runner.withUserConfiguration(MethodSecurityConfig.class)
                .withPropertyValues(
                        "event-outboxer.admin.rest.enabled=true",
                        "event-outboxer.admin.rest.required-authority=MY_PERMIT")
                .run(
                        ctx -> {
                            assertThat(ctx).hasSingleBean(OutboxAdminController.class);
                            assertThat(
                                            ctx.getBean(
                                                            "outboxAdminRestProperties",
                                                            OutboxAdminRestProperties.class)
                                                    .getRequiredAuthority())
                                    .isEqualTo("MY_PERMIT");
                        });
    }

    @Test
    @DisplayName(
            "enabled + enforce-authority=false → starts without method security (explicit opt-out)")
    void startsWithExplicitOptOut() {
        runner.withPropertyValues(
                        "event-outboxer.admin.rest.enabled=true",
                        "event-outboxer.admin.rest.enforce-authority=false")
                .run(ctx -> assertThat(ctx).hasSingleBean(OutboxAdminController.class));
    }

    @Configuration
    static class AdminBeans {

        @Bean
        EventStore eventStore() {
            return new InMemoryEventStore();
        }

        @Bean
        OutboxAdmin outboxAdmin(EventStore store) {
            return new InMemoryOutboxAdmin((InMemoryEventStore) store);
        }
    }

    @Configuration
    @EnableMethodSecurity
    static class MethodSecurityConfig {}
}
