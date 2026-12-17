/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.relay.stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.bams22.outboxer.api.publish.OutboxEventPublisher;
import io.github.bams22.outboxer.serializer.jackson.JacksonObjectMapperFactory;
import io.github.bams22.outboxer.spi.EventSerializer;
import io.github.bams22.outboxer.spi.EventSerializerRegistry;
import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.RelayJobStore;
import io.github.bams22.outboxer.spi.RelayJobs;
import io.github.bams22.outboxer.spi.RelayStore;
import io.github.bams22.outboxer.spi.RelayTransaction;
import java.util.Map;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.messaging.Message;

/**
 * Self-wiring auto-configuration of the Spring Cloud Stream relay (ADR-0032) — the module ships its
 * own {@code AutoConfiguration.imports}, the starter knows nothing about it (the admin-modules
 * pattern). Active when {@code StreamBridge} is on the classpath; opt out with {@code
 * event-outboxer.relay.stream.enabled=false}.
 *
 * <p>The relay handler is picked up by the engine like any user {@code EventHandler} bean. Note
 * that defining an independent {@code EventHandler<StreamEnvelope>} bean for the same event type
 * (rather than overriding the {@code StreamRelayEventHandler} bean) fails startup with a duplicate
 * handler error. The facade bean backs off silently when no {@code OutboxEventPublisher} exists —
 * i.e. when the engine is disabled.
 */
@AutoConfiguration(
        afterName = {
            "io.github.bams22.outboxer.spring.OutboxEngineAutoConfiguration",
            "org.springframework.cloud.stream.function.FunctionConfiguration"
        })
@ConditionalOnClass(StreamBridge.class)
@ConditionalOnProperty(
        prefix = "event-outboxer.relay.stream",
        name = "enabled",
        havingValue = "true",
        matchIfMissing = true)
@EnableConfigurationProperties(StreamRelayProperties.class)
@ConditionalOnProperty(
        prefix = "event-outboxer",
        name = "enabled",
        havingValue = "true",
        matchIfMissing = true)
public class StreamRelayAutoConfiguration {

    /**
     * Apply the relay default after application property sources are registered and before the
     * publisher binds its policies. An explicit application-wide mode must win even though a
     * per-type value would normally take precedence over it.
     */
    @Bean
    static BeanFactoryPostProcessor outboxStreamRelayTracingDefault(
            ConfigurableEnvironment environment) {
        return beanFactory -> {
            String mode =
                    "event-outboxer.event-types.overrides."
                            + StreamEnvelope.EVENT_TYPE_NAME
                            + ".tracing.propagation";
            Binder binder = Binder.get(environment);
            if (binder.bind(mode, String.class).isBound()
                    || binder.bind(
                                    "event-outboxer.event-types.defaults.tracing.propagation",
                                    String.class)
                            .isBound()) {
                return;
            }
            environment
                    .getPropertySources()
                    .addLast(
                            new MapPropertySource(
                                    "event-outboxer-stream-relay-tracing", Map.of(mode, "link")));
        };
    }

    /**
     * Default payload encoder. The {@link ObjectMapper} is resolved through the same chain as the
     * Jackson event serializer: the {@code outboxObjectMapper} bean, then Boot's primary mapper,
     * then {@code JacksonObjectMapperFactory.defaults()}.
     */
    @Bean
    @ConditionalOnMissingBean(StreamPayloadEncoder.class)
    public StreamPayloadEncoder outboxStreamPayloadEncoder(
            @Autowired(required = false) @Qualifier("outboxObjectMapper")
                    @Nullable ObjectMapper qualified,
            ObjectProvider<ObjectMapper> primary) {
        ObjectMapper mapper =
                qualified != null
                        ? qualified
                        : primary.getIfAvailable(JacksonObjectMapperFactory::defaults);
        return new JacksonStreamPayloadEncoder(mapper);
    }

    @Bean
    @ConditionalOnMissingBean({AcknowledgedStreamSender.class, StreamRelayEventHandler.class})
    @ConditionalOnBean(StreamBridge.class)
    public AcknowledgedStreamSender outboxAcknowledgedStreamSender(
            StreamBridge bridge,
            StreamRelayProperties properties,
            org.springframework.core.env.Environment environment) {
        var bindings = Set.copyOf(properties.getAcknowledgedBindings());
        if (bindings.isEmpty()) {
            throw new IllegalStateException(
                    "Configure event-outboxer.relay.stream.acknowledged-bindings with synchronous"
                        + " Kafka outputs, or provide an AcknowledgedStreamSender bean that waits"
                        + " for broker confirms");
        }
        for (String binding : bindings) {
            String binder =
                    environment.getProperty(
                            "spring.cloud.stream.bindings." + binding + ".binder",
                            environment.getProperty("spring.cloud.stream.default-binder", ""));
            String type =
                    environment.getProperty(
                            "spring.cloud.stream.binders." + binder + ".type", binder);
            String prefix = "spring.cloud.stream.kafka.bindings." + binding + ".producer.";
            if (!"kafka".equals(type)
                    || !environment.getProperty(prefix + "sync", Boolean.class, false)) {
                throw new IllegalStateException(
                        "Relay binding '"
                                + binding
                                + "' must explicitly select a Kafka binder and configure "
                                + prefix
                                + "sync=true");
            }
            // Require an explicit binding-level acknowledgement policy so global defaults cannot
            // silently weaken the delivery contract. Named binder environments / Kafka transactions
            // need a dedicated adapter because they use different effective producer properties.
            String acks = environment.getProperty(prefix + "configuration.acks", "");
            if (!Set.of("all", "-1", "1").contains(acks)) {
                throw new IllegalStateException(
                        "Relay binding '"
                                + binding
                                + "' must explicitly configure "
                                + prefix
                                + "configuration.acks=all (or 1)");
            }
            var binderProperties =
                    org.springframework.boot.context.properties.bind.Binder.get(environment);
            if (!"kafka".equals(binder)
                    || binderProperties
                            .bind(
                                    "spring.cloud.stream.binders.kafka",
                                    org.springframework.boot.context.properties.bind.Bindable.mapOf(
                                            String.class, Object.class))
                            .isBound()
                    || binderProperties
                            .bind(
                                    "spring.cloud.stream.kafka.binder.transaction.transaction-id-prefix",
                                    String.class)
                            .isBound()) {
                throw new IllegalStateException(
                        "Named binder environments and transactional Kafka producers require an"
                                + " AcknowledgedStreamSender bean that awaits delivery/commit");
            }
        }
        return new KafkaSender(bridge, bindings);
    }

    @Bean
    @ConditionalOnMissingBean(StreamRelayEventHandler.class)
    @ConditionalOnBean(StreamBridge.class)
    public StreamRelayEventHandler outboxStreamRelayEventHandler(
            AcknowledgedStreamSender sender, StreamRelayProperties properties) {
        return StreamRelayEventHandler.builder()
                .acknowledgedSender(sender)
                .messageKeyHeader(properties.getMessageKeyHeader())
                .serializePerKey(properties.isSerializePerKey())
                .build();
    }

    @Bean
    @ConditionalOnMissingBean(StreamOutboxPublisher.class)
    @ConditionalOnBean(OutboxEventPublisher.class)
    public StreamOutboxPublisher outboxStreamOutboxPublisher(
            OutboxEventPublisher outboxEventPublisher,
            StreamPayloadEncoder encoder,
            StreamRelayProperties properties) {
        return DefaultStreamOutboxPublisher.builder()
                .outboxEventPublisher(outboxEventPublisher)
                .encoder(encoder)
                .defaultContentType(properties.getDefaultContentType())
                .build();
    }

    /**
     * Expose relay administration only after explicit opt-in and with the regular relay wired.
     */
    @Bean
    @ConditionalOnProperty(
            prefix = "event-outboxer.relay.stream.admin",
            name = "enabled",
            havingValue = "true")
    @ConditionalOnMissingBean(RelayAdmin.class)
    public RelayAdmin outboxRelayAdmin(
            RelayStore store,
            RelayTransaction transaction,
            StreamOutboxPublisher publisher,
            OutboxEventPublisher eventPublisher,
            StreamRelayEventHandler handler,
            @Qualifier("outboxRelaySerializerRegistry")
                    ObjectProvider<EventSerializerRegistry> resolved,
            ObjectProvider<EventSerializer> serializers) {
        validatePublisher(publisher, eventPublisher, handler);
        return DefaultRelayAdmin.builder()
                .store(store)
                .transaction(transaction)
                .publisher(publisher)
                .serializers(readers(resolved, serializers))
                .routes(binding -> route(handler, binding))
                .build();
    }

    private static DefaultStreamOutboxPublisher validatePublisher(
            StreamOutboxPublisher publisher,
            OutboxEventPublisher eventPublisher,
            StreamRelayEventHandler handler) {
        if (!(publisher instanceof DefaultStreamOutboxPublisher relay)
                || !relay.publishesThrough(eventPublisher)) {
            throw new IllegalStateException(
                    "A custom StreamOutboxPublisher requires a matching RelayAdmin");
        }
        if (handler.keyShadowsIdentity()) {
            throw new IllegalStateException(
                    "event-outboxer.relay.stream.message-key-header cannot use a reserved relay ID"
                            + " header");
        }
        return relay;
    }

    private static RelayAdmin.Route route(StreamRelayEventHandler handler, String binding) {
        return handler.acknowledgedSender() instanceof KafkaSender kafka
                ? kafka.route(binding)
                : RelayAdmin.Route.UNVERIFIED;
    }

    private static EventSerializerRegistry readers(
            ObjectProvider<EventSerializerRegistry> resolved,
            ObjectProvider<EventSerializer> serializers) {
        return resolved.getIfAvailable(
                () -> EventSerializerRegistry.of(serializers.orderedStream().toList()));
    }

    /**
     * Workers can process confirmed batches without enabling either HTTP surface.
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(
            prefix = "event-outboxer.relay.stream.bulk",
            name = "enabled",
            havingValue = "true")
    static class BulkConfiguration {

        @Bean
        RelayArchive outboxRelayArchive(
                RelayStore store,
                StreamRelayEventHandler handler,
                @Qualifier("outboxRelaySerializerRegistry")
                        ObjectProvider<EventSerializerRegistry> resolved,
                ObjectProvider<EventSerializer> serializers,
                StreamRelayProperties properties) {
            properties.getBulk().validate();
            return new RelayArchive(
                    store, readers(resolved, serializers), binding -> route(handler, binding));
        }

        @Bean
        BulkRelayHandler outboxBulkRelayHandler(
                StreamRelayEventHandler handler,
                RelayJobStore jobs,
                RelayJobStore.Transaction transactions,
                StreamRelayProperties properties) {
            return BulkRelayHandler.builder()
                    .relay(handler)
                    .jobs(jobs)
                    .transactions(transactions)
                    .maxRate(properties.getBulk().getMaxRate())
                    .build();
        }

        @Bean
        @ConditionalOnProperty(
                prefix = "event-outboxer",
                name = "publish-only",
                havingValue = "false",
                matchIfMissing = true)
        RelayJobScheduler outboxRelayJobScheduler(
                RelayJobStore jobs,
                RelayJobStore.Transaction transactions,
                RelayArchive archive,
                StreamOutboxPublisher publisher,
                OutboxEventPublisher eventPublisher,
                StreamRelayEventHandler handler,
                StreamRelayProperties properties) {
            return new RelayJobScheduler(
                    BulkRelayWorker.builder()
                            .jobs(jobs)
                            .transactions(transactions)
                            .archive(archive)
                            .publisher(validatePublisher(publisher, eventPublisher, handler))
                            .maxRate(properties.getBulk().getMaxRate())
                            .build());
        }

        @Bean
        @ConditionalOnMissingBean(RelayJobs.class)
        @ConditionalOnProperty(
                prefix = "event-outboxer.relay.stream.admin",
                name = "enabled",
                havingValue = "true")
        RelayJobs outboxRelayJobs(
                RelayJobStore jobs,
                RelayJobStore.Transaction transactions,
                RelayArchive archive,
                StreamRelayProperties properties) {
            return DefaultRelayJobs.builder()
                    .store(jobs)
                    .transactions(transactions)
                    .archive(archive)
                    .limits(properties.getBulk())
                    .build();
        }
    }

    /**
     * Built-in acknowledged sender backed by the verified Kafka configuration.
     *
     * @param bridge bridge used for synchronous sends
     * @param bindings outputs verified at startup
     */
    private record KafkaSender(StreamBridge bridge, Set<String> bindings)
            implements AcknowledgedStreamSender {
        @Override
        public boolean sendAndAwait(String binding, Message<?> message) {
            if (route(binding) == RelayAdmin.Route.DISALLOWED) {
                throw new IllegalArgumentException(
                        "Relay binding is not configured for acknowledged delivery: " + binding);
            }
            return bridge.send(binding, message);
        }

        private RelayAdmin.Route route(String binding) {
            return bindings.contains(binding)
                    ? RelayAdmin.Route.ALLOWED
                    : RelayAdmin.Route.DISALLOWED;
        }
    }
}
