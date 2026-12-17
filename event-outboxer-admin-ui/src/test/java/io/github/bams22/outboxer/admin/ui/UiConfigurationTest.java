/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.admin.ui;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.github.bams22.outboxer.spi.OutboxDiagnostics;
import io.github.bams22.outboxer.storage.inmemory.InMemoryWorkerRegistry;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class UiConfigurationTest {
    private static final String ENABLED = "event-outboxer.admin.ui.enabled=true";
    private static final String BASIC = "event-outboxer.admin.ui.auth.mode=BASIC";
    private static final String TOKEN = "event-outboxer.admin.ui.auth.mode=APPLICATION_TOKEN";
    private static final String USER = "event-outboxer.admin.ui.auth.basic.username=operator";
    private static final String PASSWORD = "event-outboxer.admin.ui.auth.basic.password=example";
    private static final String REST = "event-outboxer.admin.rest.enabled=true";

    private final WebApplicationContextRunner runner =
            new WebApplicationContextRunner().withUserConfiguration(UiTestApplication.class);

    @Test
    void offByDefaultOrWhenGloballyDisabled() {
        for (var context :
                List.of(
                        runner,
                        runner.withPropertyValues(ENABLED, "event-outboxer.enabled=false"))) {
            context.run(
                    ctx -> {
                        var mvc = MockMvcBuilders.webAppContextSetup(ctx).build();
                        for (String path : List.of("", "/", "/app.js", "/config", "/api/events")) {
                            mvc.perform(get("/outbox-ui" + path)).andExpect(status().isNotFound());
                        }
                    });
        }
    }

    @Test
    void basicDoesNotRequireSpringSecurity() {
        runner.withClassLoader(new FilteredClassLoader("org.springframework.security"))
                .withPropertyValues(ENABLED, BASIC, USER, PASSWORD)
                .run(
                        ctx -> {
                            var mvc = MockMvcBuilders.webAppContextSetup(ctx).build();
                            mvc.perform(get("/outbox-ui/config")).andExpect(status().isOk());
                            mvc.perform(get("/outbox-ui/api/events"))
                                    .andExpect(status().isUnauthorized());
                        });
    }

    @Test
    void ambiguousOptionalSourcesFallBackToStoreDiagnostics() {
        runner.withPropertyValues(ENABLED, BASIC, USER, PASSWORD)
                .withBean("first", InMemoryWorkerRegistry.class, InMemoryWorkerRegistry::new)
                .withBean("second", InMemoryWorkerRegistry.class, InMemoryWorkerRegistry::new)
                .withBean("firstDiagnostics", OutboxDiagnostics.class, () -> List::of)
                .withBean("secondDiagnostics", OutboxDiagnostics.class, () -> List::of)
                .run(
                        ctx -> {
                            var mvc = MockMvcBuilders.webAppContextSetup(ctx).build();
                            String auth =
                                    "Basic "
                                            + java.util.Base64.getEncoder()
                                                    .encodeToString(
                                                            "operator:example"
                                                                    .getBytes(
                                                                            java.nio.charset
                                                                                    .StandardCharsets
                                                                                    .UTF_8));
                            mvc.perform(get("/outbox-ui/api/workers").header("Authorization", auth))
                                    .andExpect(status().isOk())
                                    .andExpect(jsonPath("$.available").value(false));
                            mvc.perform(
                                            get("/outbox-ui/api/pending-types")
                                                    .header("Authorization", auth))
                                    .andExpect(status().isOk())
                                    .andExpect(jsonPath("$.types").isArray());
                        });
    }

    @Test
    void missingOrUnusableCredentialsFailAtStartup() {
        rejects(runner.withPropertyValues(ENABLED), "auth.mode");
        rejects(runner.withPropertyValues(ENABLED, BASIC, PASSWORD), "username");
        rejects(runner.withPropertyValues(ENABLED, BASIC, USER), "password");
        rejects(
                runner.withPropertyValues(
                        ENABLED,
                        BASIC,
                        USER,
                        "event-outboxer.admin.ui.auth.basic.password=${UNDEFINED_UI_SECRET}"),
                "password");
        rejects(
                runner.withPropertyValues(
                        ENABLED,
                        BASIC,
                        PASSWORD,
                        "event-outboxer.admin.ui.auth.basic.username=a:b"),
                "username");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "/",
                "//invalid",
                "https://example.test",
                "/ui/../host",
                "/ui/**",
                "/ui?test=1"
            })
    void unsafeUiPathsFailAtStartup(String path) {
        rejects(
                runner.withPropertyValues(
                        ENABLED,
                        BASIC,
                        USER,
                        PASSWORD,
                        "event-outboxer.admin.ui.base-path=" + path),
                "base-path");
    }

    @Test
    void rejectsBothModesWhenThereIsAParallelOpenRestApi() {
        for (String mode : List.of(BASIC, TOKEN)) {
            rejects(
                    runner.withPropertyValues(
                            ENABLED,
                            mode,
                            USER,
                            PASSWORD,
                            REST,
                            "event-outboxer.admin.rest.enforce-authority=false"),
                    "enforce-authority");
            rejects(
                    runner.withPropertyValues(ENABLED, mode, USER, PASSWORD, REST),
                    "@EnableMethodSecurity");
        }
    }

    @Test
    void tokenRequiresAdminRest() {
        rejects(runner.withPropertyValues(ENABLED, TOKEN), "admin.rest.enabled");
    }

    @Test
    void tokenIntegrationWithActiveMethodSecurity() {
        runner.withUserConfiguration(MethodSecurity.class)
                .withPropertyValues(ENABLED, TOKEN, REST)
                .run(
                        ctx -> {
                            var mvc = MockMvcBuilders.webAppContextSetup(ctx).build();
                            mvc.perform(get("/outbox-ui/config"))
                                    .andExpect(status().isOk())
                                    .andExpect(jsonPath("$.mode").value("APPLICATION_TOKEN"))
                                    .andExpect(jsonPath("$.apiBase").value("/outbox-admin"))
                                    .andExpect(jsonPath("$.headerName").value("Authorization"))
                                    .andExpect(jsonPath("$.prefix").value("Bearer"));
                            mvc.perform(get("/outbox-ui/api/events"))
                                    .andExpect(status().isNotFound());
                        });
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "event-outboxer.admin.ui.auth.token.header-name=Bad Header",
                "event-outboxer.admin.ui.auth.token.header-name=Cookie",
                "event-outboxer.admin.ui.auth.token.header-name=Origin",
                "event-outboxer.admin.ui.auth.token.header-name=Content-Type",
                "event-outboxer.admin.ui.auth.token.header-name=Sec-Token",
                "event-outboxer.admin.ui.auth.token.header-name=X-Forwarded-Host",
                "event-outboxer.admin.ui.auth.token.header-name=Forwarded",
                "event-outboxer.admin.ui.auth.token.prefix=Bad Prefix",
                "event-outboxer.admin.rest.base-path=//external.example",
                "event-outboxer.admin.rest.base-path=/outbox-ui",
                "event-outboxer.admin.rest.required-authority="
            })
    void invalidTokenConfigurationIsRejected(String property) {
        rejects(
                runner.withUserConfiguration(MethodSecurity.class)
                        .withPropertyValues(ENABLED, TOKEN, REST, property),
                property.substring(0, property.indexOf('=')));
    }

    private static void rejects(WebApplicationContextRunner runner, String hint) {
        runner.run(
                ctx -> {
                    assertThat(ctx).hasFailed();
                    assertThat(ctx.getStartupFailure()).hasStackTraceContaining(hint);
                });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableMethodSecurity
    static class MethodSecurity {}
}
