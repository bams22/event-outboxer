/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import io.github.bams22.outboxer.spring.health.OutboxProbeGroupsEnvironmentPostProcessor;
import io.github.bams22.outboxer.spring.metrics.OutboxMetricsDefaultsEnvironmentPostProcessor;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.context.annotation.ImportCandidates;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.util.ClassUtils;

class OutboxDisabledAutoConfigurationTest {

    @Test
    void disabledStarterDoesNotAddAHealthProbeContributor() {
        var environment = new StandardEnvironment();
        TestPropertyValues.of(
                        "event-outboxer.enabled=false",
                        "event-outboxer.health.probe-groups=readiness")
                .applyTo(environment);

        new OutboxProbeGroupsEnvironmentPostProcessor()
                .postProcessEnvironment(environment, new SpringApplication());

        assertThat(environment.getProperty("management.endpoint.health.group.readiness.include"))
                .isNull();
    }

    @Test
    void disabledStarterDoesNotApplyMetricDefaults() {
        var environment = new StandardEnvironment();
        TestPropertyValues.of("event-outboxer.enabled=false").applyTo(environment);

        new OutboxMetricsDefaultsEnvironmentPostProcessor()
                .postProcessEnvironment(environment, new SpringApplication());

        assertThat(environment.getPropertySources().contains("event-outboxer-metrics-defaults"))
                .isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {"postgres-lease", "redis", "noop"})
    void disabledStarterSkipsAdaptersAndDoesNotTouchDataSource(String lockType) {
        ClassLoader loader = getClass().getClassLoader();
        var configurations =
                ImportCandidates.load(AutoConfiguration.class, loader).getCandidates().stream()
                        .filter(name -> name.startsWith("io.github.bams22.outboxer.spring."))
                        .map(name -> ClassUtils.resolveClassName(name, loader))
                        .toList();
        DataSource dataSource = mock(DataSource.class);
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(configurations.toArray(Class<?>[]::new)))
                .withBean(DataSource.class, () -> dataSource)
                .withPropertyValues(
                        "event-outboxer.enabled=false",
                        "event-outboxer.storage.type=postgres",
                        "event-outboxer.flyway.enabled=true",
                        "event-outboxer.lock.type=" + lockType,
                        "event-outboxer.cache.type=redis",
                        "event-outboxer.tracing.enabled=true")
                .run(
                        ctx -> {
                            assertThat(ctx).hasNotFailed();
                            for (Class<?> configuration : configurations) {
                                assertThat(ctx).doesNotHaveBean(configuration);
                            }
                            verifyNoInteractions(dataSource);
                        });
    }
}
