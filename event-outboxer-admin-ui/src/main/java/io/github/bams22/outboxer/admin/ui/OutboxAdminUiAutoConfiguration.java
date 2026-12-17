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

import io.github.bams22.outboxer.admin.rest.AdminOperations;
import io.github.bams22.outboxer.admin.rest.OutboxAdminController;
import io.github.bams22.outboxer.admin.rest.OutboxAdminRestAutoConfiguration;
import io.github.bams22.outboxer.admin.rest.OutboxAdminRestProperties;
import io.github.bams22.outboxer.admin.ui.OutboxAdminUiProperties.Mode;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.OutboxAdmin;
import io.github.bams22.outboxer.spi.OutboxDiagnostics;
import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.RelayJobs;
import io.github.bams22.outboxer.spi.WorkerRegistry;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.env.Environment;
import org.springframework.util.Assert;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerResponse;

/**
 * Servlet-only UI. Basic routes authenticate inside this router, leaving the host's servlet
 * filters and Boot security defaults untouched. Token mode publishes only the shell.
 */
@AutoConfiguration(
        after = OutboxAdminRestAutoConfiguration.class,
        afterName = "io.github.bams22.outboxer.spring.OutboxEngineAutoConfiguration")
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnProperty(
        prefix = "event-outboxer",
        name = "enabled",
        havingValue = "true",
        matchIfMissing = true)
@ConditionalOnProperty(prefix = "event-outboxer.admin.ui", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(OutboxAdminUiProperties.class)
public class OutboxAdminUiAutoConfiguration {

    @Bean
    @Lazy(false)
    RouterFunction<ServerResponse> outboxAdminUiRoutes(
            OutboxAdminUiProperties ui,
            Environment environment,
            BeanFactory beans,
            ObjectProvider<OutboxAdminRestProperties> restSettings,
            ObjectProvider<OutboxAdminController> controllers,
            ObjectProvider<OutboxAdmin> admin,
            ObjectProvider<EventStore> store,
            ObjectProvider<OutboxDiagnostics> diagnostics,
            ObjectProvider<WorkerRegistry> workers,
            ObjectProvider<RelayAdmin> relay,
            ObjectProvider<RelayJobs> relayJobs) {
        ui.validate();
        boolean token = ui.getAuth().getMode() == Mode.APPLICATION_TOKEN;
        String base = ui.getBasePath();
        String apiBase = base + "/api";
        var rest = restSettings.getIfAvailable();
        var controller = controllers.getIfAvailable();
        if (token || controller != null || (rest != null && rest.isEnabled())) {
            Assert.state(
                    rest != null && rest.isEnabled(),
                    "The admin UI requires event-outboxer.admin.rest.enabled=true when using the"
                            + " REST API");
            Assert.state(
                    rest.isEnforceAuthority(),
                    "The admin UI requires event-outboxer.admin.rest.enforce-authority=true for the"
                            + " REST API");
            Assert.hasText(
                    rest.getRequiredAuthority(),
                    "event-outboxer.admin.rest.required-authority cannot be empty");
            Assert.state(
                    controller != null,
                    "The admin UI requires an active OutboxAdminController for the REST API");
            Assert.state(
                    OutboxAdminRestAutoConfiguration.isSecured(beans, controller),
                    "The admin UI requires active @EnableMethodSecurity on the admin REST"
                            + " controller");
            String path = rest.getBasePath();
            OutboxAdminUiProperties.validatePath(path, "event-outboxer.admin.rest.base-path");
            Assert.isTrue(
                    !path.equals(base)
                            && !base.startsWith(path + "/")
                            && !path.startsWith(base + "/"),
                    "event-outboxer.admin.rest.base-path must not overlap"
                            + " event-outboxer.admin.ui.base-path");
            if (token) {
                apiBase = path;
            }
        }
        var shell =
                UiRoutes.shell(
                        ui,
                        apiBase,
                        environment.getProperty("spring.application.name", "Event Outboxer"));
        if (token) {
            return shell;
        }
        var operations =
                new AdminOperations(
                        admin.getObject(),
                        store.getObject(),
                        diagnostics.getIfUnique(),
                        workers.getIfUnique(),
                        relay.getIfAvailable(),
                        relayJobs.getIfAvailable());
        return shell.and(BasicApi.routes(apiBase, ui.getAuth().getBasic(), operations));
    }
}
