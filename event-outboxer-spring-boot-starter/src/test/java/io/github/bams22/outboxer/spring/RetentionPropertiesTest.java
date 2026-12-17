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

import io.github.bams22.outboxer.spring.lock.NoOpLockAutoConfiguration;
import io.github.bams22.outboxer.spring.serializer.JacksonSerializerAutoConfiguration;
import io.github.bams22.outboxer.spring.storage.OutboxInMemoryTestConfiguration;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.env.SpringApplicationJsonEnvironmentPostProcessor;
import org.springframework.boot.env.SystemEnvironmentPropertySourceEnvironmentPostProcessor;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.ByteArrayResource;

class RetentionPropertiesTest {

    private final ApplicationContextRunner runner =
            new ApplicationContextRunner()
                    .withConfiguration(
                            AutoConfigurations.of(
                                    JacksonSerializerAutoConfiguration.class,
                                    NoOpLockAutoConfiguration.class,
                                    OutboxEngineAutoConfiguration.class))
                    .withUserConfiguration(OutboxInMemoryTestConfiguration.class)
                    .withPropertyValues("event-outboxer.publish-only=true");

    @Test
    void yamlRetainsExactNamesAndBindsDurationsAndExemptionsWithoutHandlers() throws IOException {
        var yaml =
                """
                event-outboxer:
                  retention:
                    disabled-older-than: 30d
                    disabled-older-than-per-type:
                      SEND_EMAIL: 7d
                      UPDATE_CACHE: 12h
                      CREATE_PAYMENT: 180d
                      ORDER_CREATED: "off"
                      "[billing.invoice-paid]": PT2H
                """;
        var source =
                new YamlPropertySourceLoader()
                        .load(
                                "retention",
                                new ByteArrayResource(yaml.getBytes(StandardCharsets.UTF_8)))
                        .getFirst();
        runner.withInitializer(ctx -> ctx.getEnvironment().getPropertySources().addFirst(source))
                .run(
                        ctx -> {
                            assertThat(ctx).hasNotFailed();
                            var config =
                                    OutboxEngineAutoConfiguration.mapRetention(
                                            ctx.getBean(OutboxProperties.class).getRetention());
                            assertThat(config.disabledOlderThan()).isEqualTo(Duration.ofDays(30));
                            assertThat(config.disabledOlderThanPerType())
                                    .isEqualTo(
                                            Map.of(
                                                    "SEND_EMAIL",
                                                    Duration.ofDays(7),
                                                    "UPDATE_CACHE",
                                                    Duration.ofHours(12),
                                                    "CREATE_PAYMENT",
                                                    Duration.ofDays(180),
                                                    "ORDER_CREATED",
                                                    Duration.ZERO,
                                                    "billing.invoice-paid",
                                                    Duration.ofHours(2)));
                        });
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "EVENTOUTBOXER_RETENTION_DISABLEDOLDERTHANPERTYPE_ORDER_CREATED",
                "EVENT-OUTBOXER_RETENTION_DISABLEDOLDERTHANPERTYPE_ORDER_CREATED",
                "EVENT_OUTBOXER_RETENTION_DISABLEDOLDERTHANPERTYPE_ORDER_CREATED",
                "EVENTOUTBOXER_RETENTION_DISABLED_OLDER_THAN_PER_TYPE_ORDER_CREATED",
                "EVENT_OUTBOXER_RETENTION_DISABLED_OLDER_THAN_PER_TYPE_ORDER_CREATED"
            })
    void directEnvironmentKeysCannotSilentlyLoseAnExemption(String key) {
        withEnvironment(Map.of(key, "off"))
                .withPropertyValues("event-outboxer.retention.disabled-older-than=30d")
                .run(
                        ctx -> {
                            assertThat(ctx).hasFailed();
                            assertThat(ctx.getStartupFailure())
                                    .hasStackTraceContaining(key)
                                    .hasStackTraceContaining("disabled-older-than-per-type");
                        });
    }

    @Test
    void directEnvironmentKeysAlsoFailWhenBootUsesAnApplicationPrefix() {
        String key = "INVENTORY_EVENTOUTBOXER_RETENTION_DISABLEDOLDERTHANPERTYPE_ORDER_CREATED";
        withEnvironment(
                        Map.of(
                                key,
                                "off",
                                "INVENTORY_EVENTOUTBOXER_RETENTION_DISABLEDOLDERTHAN",
                                "30d"))
                .withInitializer(
                        ctx -> {
                            var app = new SpringApplication();
                            app.setEnvironmentPrefix("inventory");
                            new SystemEnvironmentPropertySourceEnvironmentPostProcessor()
                                    .postProcessEnvironment(ctx.getEnvironment(), app);
                        })
                .run(
                        ctx -> {
                            assertThat(ctx).hasFailed();
                            assertThat(ctx.getStartupFailure()).hasStackTraceContaining(key);
                        });
    }

    @Test
    void applicationJsonKeepsExemptionsAndTheDefaultTogether() {
        String json =
                """
                {"event-outboxer":{"retention":{
                    "disabled-older-than":"30d",
                    "disabled-older-than-per-type":{"ORDER_CREATED":"off"}
                }}}
                """;
        withEnvironment(Map.of("SPRING_APPLICATION_JSON", json))
                .withInitializer(
                        ctx ->
                                new SpringApplicationJsonEnvironmentPostProcessor()
                                        .postProcessEnvironment(
                                                ctx.getEnvironment(), new SpringApplication()))
                .run(
                        ctx -> {
                            assertThat(ctx).hasNotFailed();
                            var config =
                                    OutboxEngineAutoConfiguration.mapRetention(
                                            ctx.getBean(OutboxProperties.class).getRetention());
                            assertThat(config.disabledOlderThan()).isEqualTo(Duration.ofDays(30));
                            assertThat(config.disabledOlderThanPerType())
                                    .isEqualTo(Map.of("ORDER_CREATED", Duration.ZERO));
                        });
    }

    @Test
    void environmentPlaceholdersKeepTheExactEventNameAndGlobalSettingsStillBind() {
        withEnvironment(
                        Map.of(
                                "ORDER_TTL",
                                "off",
                                "EVENTOUTBOXER_RETENTION_DISABLEDOLDERTHAN",
                                "30d"))
                .withPropertyValues(
                        "event-outboxer.retention.disabled-older-than-per-type.ORDER_CREATED=${ORDER_TTL}")
                .run(
                        ctx -> {
                            assertThat(ctx).hasNotFailed();
                            var config =
                                    OutboxEngineAutoConfiguration.mapRetention(
                                            ctx.getBean(OutboxProperties.class).getRetention());
                            assertThat(config.disabledOlderThan()).isEqualTo(Duration.ofDays(30));
                            assertThat(config.disabledOlderThanPerType())
                                    .isEqualTo(Map.of("ORDER_CREATED", Duration.ZERO));
                        });
    }

    private ApplicationContextRunner withEnvironment(Map<String, Object> variables) {
        return runner.withInitializer(
                ctx ->
                        ctx.getEnvironment()
                                .getPropertySources()
                                .addFirst(
                                        new SystemEnvironmentPropertySource(
                                                "systemEnvironment", variables)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "0s", "-2h", "7", "false", "yesterday", ""})
    void invalidOverridesFailStartupWithTheOffendingKey(String age) {
        String key = "event-outboxer.retention.disabled-older-than-per-type.SEND_EMAIL";
        runner.withPropertyValues(key + "=" + age)
                .run(
                        ctx -> {
                            assertThat(ctx).hasFailed();
                            assertThat(ctx.getStartupFailure()).hasStackTraceContaining(key);
                        });
    }
}
