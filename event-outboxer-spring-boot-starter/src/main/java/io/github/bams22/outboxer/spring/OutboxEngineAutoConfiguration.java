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

import com.zaxxer.hikari.HikariDataSource;
import io.github.bams22.outboxer.api.handle.EventHandler;
import io.github.bams22.outboxer.api.handle.FailureHandler;
import io.github.bams22.outboxer.api.observer.OutboxListener;
import io.github.bams22.outboxer.api.publish.OutboxEventPublisher;
import io.github.bams22.outboxer.api.track.OutboxEventTracker;
import io.github.bams22.outboxer.core.config.EventTypeConfig;
import io.github.bams22.outboxer.core.config.MaintenanceConfig;
import io.github.bams22.outboxer.core.config.RetentionConfig;
import io.github.bams22.outboxer.core.config.UnknownHandlerPolicy;
import io.github.bams22.outboxer.core.dispatch.DispatcherConfig;
import io.github.bams22.outboxer.core.engine.OutboxEngine;
import io.github.bams22.outboxer.core.engine.OutboxEngineBuilder;
import io.github.bams22.outboxer.core.listener.OutboxListenerRegistry;
import io.github.bams22.outboxer.core.polling.PollStrategy;
import io.github.bams22.outboxer.core.polling.PollerWakeHub;
import io.github.bams22.outboxer.core.publish.DefaultOutboxEventPublisher;
import io.github.bams22.outboxer.core.publish.NoTransactionPolicy;
import io.github.bams22.outboxer.core.publish.TransactionContext;
import io.github.bams22.outboxer.core.track.DefaultOutboxEventTracker;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.domain.exception.InvariantViolationException;
import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.EntityLocker;
import io.github.bams22.outboxer.spi.EventSerializer;
import io.github.bams22.outboxer.spi.EventSerializerRegistry;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.OutboxAdmin;
import io.github.bams22.outboxer.spi.OutboxTracer;
import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.WorkerRegistry;
import io.github.bams22.outboxer.spring.executor.HandlerExecutorFactory;
import io.github.bams22.outboxer.spring.lifecycle.OutboxSmartLifecycle;
import io.github.bams22.outboxer.spring.lock.NoOpLockAutoConfiguration;
import io.github.bams22.outboxer.spring.lock.PostgresAdvisoryLockAutoConfiguration;
import io.github.bams22.outboxer.spring.lock.PostgresLeaseLockAutoConfiguration;
import io.github.bams22.outboxer.spring.lock.RedisLockAutoConfiguration;
import io.github.bams22.outboxer.spring.publisher.SpringTransactionContext;
import io.github.bams22.outboxer.spring.serializer.JacksonSerializerAutoConfiguration;
import io.github.bams22.outboxer.spring.serializer.OutboxSerializers;
import io.github.bams22.outboxer.spring.storage.PostgresStorageAutoConfiguration;
import io.github.bams22.outboxer.spring.tracing.MicrometerTracingAutoConfiguration;
import io.github.bams22.outboxer.spring.tracing.OtelTracingAutoConfiguration;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.source.ConfigurationPropertyName;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.context.properties.source.IterableConfigurationPropertySource;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.task.TaskDecorator;
import org.springframework.core.task.support.ContextPropagatingTaskDecorator;
import org.springframework.util.ClassUtils;

/**
 * Central wiring of the outbox engine. Consumes the lower-level auto-configurations ({@code
 * PostgresStorageAutoConfiguration}, lock and serializer variants) and composes them into a single
 * {@link OutboxEngine} managed by {@link OutboxSmartLifecycle}. There is no in-memory storage
 * auto-configuration on purpose (ADR-0020): a durable store is the point of the library; tests
 * import {@code OutboxInMemoryTestConfiguration} explicitly.
 */
@Slf4j
@AutoConfiguration(
        after = {
            PostgresStorageAutoConfiguration.class,
            NoOpLockAutoConfiguration.class,
            PostgresLeaseLockAutoConfiguration.class,
            PostgresAdvisoryLockAutoConfiguration.class,
            RedisLockAutoConfiguration.class,
            JacksonSerializerAutoConfiguration.class,
            MicrometerTracingAutoConfiguration.class,
            OtelTracingAutoConfiguration.class
        })
@EnableConfigurationProperties(OutboxProperties.class)
@ConditionalOnProperty(
        prefix = "event-outboxer",
        name = "enabled",
        havingValue = "true",
        matchIfMissing = true)
public class OutboxEngineAutoConfiguration {

    private static final ConfigurationPropertyName TYPE_RETENTION =
            ConfigurationPropertyName.of("event-outboxer.retention.disabled-older-than-per-type");
    // Underscores become dots. Also reject keys with extra separators at word boundaries
    // that would otherwise be silently ignored and leave the global window in force.
    private static final Pattern SPLIT_TYPE_RETENTION =
            Pattern.compile(
                    "event\\.?outboxer\\.retention\\.disabled\\.?older\\.?than\\.?per\\.?type\\.");

    /**
     * Spring normalizes direct environment keys before binding a map. An exemption for
     * ORDER_CREATED could otherwise target order.created and let the default delete the original.
     */
    @Autowired
    void validateRetentionSources(ConfigurableEnvironment environment) {
        for (var source : ConfigurationPropertySources.get(environment)) {
            if (!(source.getUnderlyingSource() instanceof SystemEnvironmentPropertySource)
                    || !(source instanceof IterableConfigurationPropertySource variables)) {
                continue;
            }
            for (var name : variables) {
                if (TYPE_RETENTION.isAncestorOf(name)
                        || SPLIT_TYPE_RETENTION
                                .matcher(name.toString().replace("-", ""))
                                .lookingAt()) {
                    var property = variables.getConfigurationProperty(name);
                    throw new IllegalArgumentException(
                            (property == null ? name : property.getOrigin())
                                    + " cannot preserve the exact event type in "
                                    + TYPE_RETENTION
                                    + ". Use YAML with a value placeholder or"
                                    + " SPRING_APPLICATION_JSON.");
                }
            }
        }
    }

    @Bean
    @ConditionalOnMissingBean
    public Clock outboxClock() {
        return Clock.system();
    }

    @Bean
    @ConditionalOnMissingBean
    public TransactionContext outboxTransactionContext() {
        return new SpringTransactionContext();
    }

    /**
     * Shared wake hub: the publisher bean below and the engine's pollers are constructed
     * independently, so the after-commit poller wake-up needs one hub visible to both.
     */
    @Bean
    @ConditionalOnMissingBean
    public PollerWakeHub outboxPollerWakeHub() {
        return new PollerWakeHub();
    }

    @Bean
    @ConditionalOnMissingBean
    public WorkerId outboxWorkerId(OutboxProperties properties) {
        String explicit = properties.getWorker().getId();
        return explicit != null && !explicit.isBlank()
                ? new WorkerId(explicit)
                : WorkerId.generateDefault();
    }

    /**
     * All registered {@code EventSerializer} beans (keyed by bean name) resolved into the write
     * serializer + read-only rest (ADR-0025). See {@link OutboxSerializers#resolve}.
     */
    @Bean
    @ConditionalOnMissingBean
    public OutboxSerializers outboxSerializers(
            OutboxProperties properties, Map<String, EventSerializer> serializerBeans) {
        return OutboxSerializers.resolve(
                serializerBeans,
                properties.getSerializer().getWriteFormat(),
                properties.getSerializer().getWriteFormatPerType());
    }

    /**
     * Build the default clients independently of the engine and its handlers. The public Spring
     * ports may be overridden, including by beans that delegate to the engine's default clients.
     */
    @Bean
    @Lazy
    DefaultPublisher outboxDefaultPublisher(
            EventStore store,
            OutboxSerializers serializers,
            Clock clock,
            TransactionContext txContext,
            OutboxProperties properties,
            PollerWakeHub wakeHub,
            ObjectProvider<OutboxTracer> tracerProvider,
            List<OutboxListener> listeners) {
        TracePolicies tracing = TracePolicies.from(properties.getEventTypes());
        OutboxListenerRegistry listenerRegistry = new OutboxListenerRegistry(listeners);
        OutboxEventPublisher publisher =
                DefaultOutboxEventPublisher.builder()
                        .store(store)
                        .serializer(serializers.write())
                        .writeSerializerOverrides(serializers.writePerType())
                        .clock(clock)
                        .transactionContext(txContext)
                        .noTransactionPolicy(
                                mapNoTxPolicy(properties.getPublisher().getNoTransactionPolicy()))
                        .listener(listenerRegistry)
                        .waker(wakeHub)
                        .tracer(resolveTracer(tracerProvider))
                        .tracePolicy(tracing.defaults())
                        .tracePolicyOverrides(tracing.overrides())
                        .build();

        return new DefaultPublisher(publisher, tracing, listenerRegistry);
    }

    @Bean
    @Lazy
    DefaultTracker outboxDefaultTracker(
            EventStore store,
            ObjectProvider<OutboxAdmin> adminProvider,
            TransactionContext txContext,
            OutboxProperties properties) {
        Duration pollInterval = properties.getTracker().getPollInterval();
        if (pollInterval == null || pollInterval.isNegative() || pollInterval.isZero()) {
            throw new InvariantViolationException(
                    "event-outboxer.tracker.poll-interval must be positive, got " + pollInterval);
        }
        OutboxEventTracker tracker =
                DefaultOutboxEventTracker.builder()
                        .store(store)
                        .admin(
                                properties.getStorage().isArchiveEnabled()
                                        ? adminProvider.getIfAvailable()
                                        : null)
                        .transactionContext(txContext)
                        .pollInterval(pollInterval)
                        .build();
        return new DefaultTracker(tracker);
    }

    /**
     * Compatibility entry point for direct calls to the 0.10 factory.
     *
     * @deprecated Inject the publisher bean.
     */
    @Deprecated(since = "0.11.0")
    public OutboxEventPublisher outboxEventPublisher(
            EventStore store,
            OutboxSerializers serializers,
            Clock clock,
            TransactionContext txContext,
            OutboxProperties properties,
            PollerWakeHub wakeHub,
            ObjectProvider<OutboxTracer> tracerProvider,
            List<OutboxListener> listeners) {
        return outboxDefaultPublisher(
                        store,
                        serializers,
                        clock,
                        txContext,
                        properties,
                        wakeHub,
                        tracerProvider,
                        listeners)
                .client();
    }

    /**
     * Compatibility entry point for direct calls to the 0.10 factory.
     *
     * @deprecated Inject the tracker bean.
     */
    @Deprecated(since = "0.11.0")
    public OutboxEventTracker outboxEventTracker(
            EventStore store,
            ObjectProvider<OutboxAdmin> adminProvider,
            TransactionContext txContext,
            OutboxProperties properties) {
        return outboxDefaultTracker(store, adminProvider, txContext, properties).client();
    }

    /**
     * Compatibility entry point for direct calls to the 0.10 factory.
     *
     * @deprecated Inject the engine bean or use {@link OutboxEngineBuilder}.
     */
    @Deprecated(since = "0.11.0")
    public OutboxEngine outboxEngine(
            EventStore store,
            WorkerRegistry registry,
            EntityLocker locker,
            OutboxSerializers serializers,
            Clock clock,
            TransactionContext txContext,
            WorkerId workerId,
            OutboxProperties properties,
            PollerWakeHub wakeHub,
            ObjectProvider<OutboxAdmin> adminProvider,
            @OutboxDataSource ObjectProvider<DataSource> qualifiedDataSourceProvider,
            ObjectProvider<DataSource> dataSourceProvider,
            ObjectProvider<EventHandler<?>> handlerProvider,
            ListableBeanFactory beanFactory,
            ObjectProvider<PollStrategy> pollStrategyProvider,
            ObjectProvider<TaskDecorator> taskDecoratorProvider,
            ObjectProvider<OutboxTracer> tracerProvider,
            List<OutboxListener> listeners) {
        var publisher =
                outboxDefaultPublisher(
                        store,
                        serializers,
                        clock,
                        txContext,
                        properties,
                        wakeHub,
                        tracerProvider,
                        listeners);
        var tracker = outboxDefaultTracker(store, adminProvider, txContext, properties);
        return configuredEngine(
                store,
                registry,
                locker,
                serializers,
                clock,
                publisher,
                tracker,
                workerId,
                properties,
                wakeHub,
                adminProvider,
                qualifiedDataSourceProvider,
                dataSourceProvider,
                handlerProvider,
                beanFactory,
                pollStrategyProvider,
                taskDecoratorProvider,
                tracerProvider);
    }

    @Bean("outboxEventPublisher")
    @ConditionalOnMissingBean(OutboxEventPublisher.class)
    OutboxEventPublisher configuredPublisher(DefaultPublisher publisher) {
        return publisher.client();
    }

    /**
     * Expose the engine's resolved formats for reading relay envelopes. Automatic administration
     * requires the publisher wired to this engine's store and transaction.
     */
    @Bean
    @Conditional(RelayInfrastructureCondition.class)
    @ConditionalOnMissingBean(RelayAdmin.class)
    EventSerializerRegistry outboxRelaySerializerRegistry(
            OutboxSerializers serializers,
            DefaultPublisher defaults,
            OutboxEventPublisher publisher) {
        if (defaults.client() != publisher) {
            throw new IllegalStateException(
                    "A custom OutboxEventPublisher requires a matching RelayAdmin");
        }
        var all = new ArrayList<EventSerializer>();
        all.add(serializers.write());
        all.addAll(serializers.readOnly());
        all.addAll(serializers.writePerType().values());
        return EventSerializerRegistry.of(all);
    }

    @Bean("outboxEventTracker")
    @ConditionalOnMissingBean(OutboxEventTracker.class)
    OutboxEventTracker configuredTracker(DefaultTracker tracker) {
        return tracker.client();
    }

    @Bean("outboxEngine")
    @ConditionalOnMissingBean
    OutboxEngine configuredEngine(
            EventStore store,
            WorkerRegistry registry,
            EntityLocker locker,
            OutboxSerializers serializers,
            Clock clock,
            DefaultPublisher publisher,
            DefaultTracker tracker,
            WorkerId workerId,
            OutboxProperties properties,
            PollerWakeHub wakeHub,
            ObjectProvider<OutboxAdmin> adminProvider,
            @OutboxDataSource ObjectProvider<DataSource> qualifiedDataSourceProvider,
            ObjectProvider<DataSource> dataSourceProvider,
            ObjectProvider<EventHandler<?>> handlerProvider,
            ListableBeanFactory beanFactory,
            ObjectProvider<PollStrategy> pollStrategyProvider,
            ObjectProvider<TaskDecorator> taskDecoratorProvider,
            ObjectProvider<OutboxTracer> tracerProvider) {

        TracePolicies tracing = publisher.tracing();
        OutboxEngineBuilder builder =
                new OutboxEngineBuilder()
                        .eventStore(store)
                        .workerRegistry(registry)
                        .eventSerializer(serializers.write())
                        .additionalSerializers(
                                serializers.readOnly().toArray(EventSerializer[]::new))
                        .writeSerializerOverrides(serializers.writePerType())
                        .entityLocker(locker)
                        .clock(clock)
                        .publisher(publisher.client())
                        .tracker(tracker.client())
                        .listenerRegistry(publisher.listeners())
                        .workerIdSupplier(() -> workerId)
                        .wakeHub(wakeHub)
                        .tracer(resolveTracer(tracerProvider))
                        .tracePolicy(tracing.defaults())
                        .tracePolicyOverrides(tracing.overrides())
                        .maintenance(mapMaintenance(properties.getMaintenance()))
                        .retention(mapRetention(properties.getRetention()))
                        .dispatcher(mapDispatcher(properties.getDispatcher()));
        adminProvider.ifAvailable(builder::admin);

        // Thin merge (CONFIGURATION.md §Per-type override): user defaults overlay the library
        // defaults, and each per-type override overlays the resolved defaults field by field —
        // an override that sets only handler-pool-size keeps every other default intact. The
        // failure policy (failure.*) merges the same way, see wireFailureHandlers below.
        EventTypeConfig resolvedDefaults =
                mergeEventType(
                        properties.getEventTypes().getDefaults(), EventTypeConfig.defaults());
        builder.defaultEventTypeConfig(resolvedDefaults);
        for (Map.Entry<String, OutboxProperties.EventType> e :
                properties.getEventTypes().getOverrides().entrySet()) {
            builder.eventTypeConfig(e.getKey(), mergeEventType(e.getValue(), resolvedDefaults));
        }

        String host = properties.getWorker().getHost();
        if (host != null && !host.isBlank()) {
            builder.host(host);
        }
        for (Map.Entry<String, String> m : properties.getWorker().getMetadata().entrySet()) {
            builder.workerMetadata(m.getKey(), m.getValue());
        }

        java.util.List<EventHandler<?>> handlers = new java.util.ArrayList<>();
        handlerProvider.forEach(handlers::add);
        handlers.forEach(builder::handler);
        // An empty handler set without the flag is rejected by the builder; the starter turns the
        // NoEventHandlersException into a FailureAnalysis (OutboxHandlersFailureAnalyzer).
        builder.publishOnly(properties.isPublishOnly());
        warnIfPgLockCanExhaustPool(
                properties,
                resolvedDefaults,
                handlers,
                qualifiedDataSourceProvider,
                dataSourceProvider);
        warnIfRefillThresholdIdlesThreads(properties, resolvedDefaults, handlers);
        wireFailureHandlers(builder, properties, beanFactory);
        pollStrategyProvider.ifAvailable(builder::pollStrategy);

        // Wire handler executor factory per outbox.handler-executor.type. A user-provided
        // @Bean TaskDecorator wins; otherwise fall back to Spring's ContextPropagatingTaskDecorator
        // (which already propagates MDC / Observation / security context).
        TaskDecorator decorator =
                taskDecoratorProvider.getIfAvailable(ContextPropagatingTaskDecorator::new);
        builder.handlerExecutorFactory(
                switch (properties.getHandlerExecutor().getType()) {
                    case virtual -> HandlerExecutorFactory.virtual(decorator);
                    case platform -> HandlerExecutorFactory.platform(decorator);
                });

        return builder.build();
    }

    @Bean
    @ConditionalOnMissingBean
    public OutboxSmartLifecycle outboxSmartLifecycle(OutboxEngine engine) {
        return new OutboxSmartLifecycle(engine);
    }

    // ---------------------------------------------------------------------------------------------
    // helpers
    // ---------------------------------------------------------------------------------------------

    /**
     * Failure-chain wiring (ADR-0030). Most specific wins, Java beats YAML at equal specificity:
     * {@code EventHandler.failureHandler()} (resolved in core) → per-type bean → per-type YAML →
     * global bean → YAML defaults → library chain. A per-type YAML override always layers on the
     * YAML defaults, never on a global bean (which is opaque). Beans that claim no slot are
     * reported, not silently dropped.
     */
    private static void wireFailureHandlers(
            OutboxEngineBuilder builder,
            OutboxProperties properties,
            ListableBeanFactory beanFactory) {
        FailureHandlerBeans beans = FailureHandlerBeans.collect(beanFactory);
        OutboxProperties.EventTypes eventTypes = properties.getEventTypes();

        FailureHandler<?> globalBean = beans.global();
        FailureHandler<?> yamlDefault = FailurePolicyFactory.defaultChain(eventTypes);
        if (globalBean != null) {
            builder.defaultFailureHandler(globalBean);
            if (yamlDefault != null) {
                log.info(
                        "FailureHandler bean '{}' is the global outbox failure chain; {}.* is not"
                                + " applied globally but still seeds the per-type YAML overrides",
                        beans.globalSource(),
                        FailurePolicyFactory.DEFAULTS_PATH);
            }
        } else if (yamlDefault != null) {
            builder.defaultFailureHandler(yamlDefault);
        }

        Map<String, FailureHandler<?>> perType =
                new LinkedHashMap<>(FailurePolicyFactory.perTypeChains(eventTypes));
        perType.putAll(beans.perType()); // a per-type bean beats the per-type YAML override
        perType.forEach(builder::failureHandlerFor);

        beans.unregisteredWarning().ifPresent(log::warn);
    }

    /**
     * Resolves the tracing port (ADR-0023): a user-defined or auto-configured {@code OutboxTracer}
     * bean when present (see {@code spring.tracing} auto-configurations), {@link OutboxTracer#NOOP}
     * otherwise — publisher and engine share the same resolution.
     */
    private static OutboxTracer resolveTracer(ObjectProvider<OutboxTracer> tracerProvider) {
        return tracerProvider.getIfAvailable(() -> OutboxTracer.NOOP);
    }

    private static NoTransactionPolicy mapNoTxPolicy(OutboxProperties.NoTxPolicy p) {
        return switch (p) {
            case FAIL -> NoTransactionPolicy.FAIL;
            case IGNORE -> NoTransactionPolicy.IGNORE;
        };
    }

    private static MaintenanceConfig mapMaintenance(OutboxProperties.Maintenance m) {
        return MaintenanceConfig.builder()
                .heartbeatInterval(m.getHeartbeatInterval())
                .deadThreshold(m.getDeadThreshold())
                .orphanRecoveryInterval(m.getOrphanRecoveryInterval())
                .watchdogInterval(m.getWatchdogInterval())
                .abandonedHandlerGrace(m.getAbandonedHandlerGrace())
                .reclaimBatchSize(m.getReclaimBatchSize())
                .shutdownTimeout(m.getShutdownTimeout())
                .staleClaimThreshold(m.getStaleClaimThreshold())
                .staleClaimSweepInterval(m.getStaleClaimSweepInterval())
                .build();
    }

    static RetentionConfig mapRetention(OutboxProperties.Retention r) {
        var builder =
                RetentionConfig.builder()
                        .archiveOlderThan(r.getArchiveOlderThan())
                        .disabledOlderThan(r.getDisabledOlderThan())
                        .batchSize(r.getBatchSize())
                        .interval(r.getInterval());
        r.getDisabledOlderThanPerType()
                .forEach(
                        (type, value) ->
                                builder.disabledOlderThanForType(
                                        type, disabledWindow(type, value)));
        return builder.build();
    }

    private static Duration disabledWindow(String type, String value) {
        String text = value.strip();
        if ("off".equalsIgnoreCase(text)) {
            return Duration.ZERO;
        }
        String message =
                "event-outboxer.retention.disabled-older-than-per-type."
                        + type
                        + " must be a positive duration with a unit (e.g. 7d) or the quoted string"
                        + " \"off\"";
        // Spring treats a bare number as milliseconds, which could expire events unintentionally.
        if (text.isEmpty() || Character.isDigit(text.charAt(text.length() - 1))) {
            throw new IllegalArgumentException(message);
        }
        Duration age;
        try {
            age = DurationStyle.detectAndParse(text);
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException(message, ex);
        }
        if (!age.isPositive()) {
            throw new IllegalArgumentException(message);
        }
        return age;
    }

    private static DispatcherConfig mapDispatcher(OutboxProperties.Dispatcher d) {
        return DispatcherConfig.builder()
                .unknownHandlerPolicy(
                        switch (d.getUnknownHandlerPolicy()) {
                            case SKIP -> UnknownHandlerPolicy.SKIP;
                            case DISABLE -> UnknownHandlerPolicy.DISABLE;
                            case FAIL -> UnknownHandlerPolicy.FAIL;
                        })
                .unknownHandlerRetryDelay(d.getUnknownHandlerRetryDelay())
                .lockBusyRetryDelay(d.getLockBusyRetryDelay())
                .dispatchRejectedRetryDelay(d.getDispatchRejectedRetryDelay())
                .finalizeBatching(d.isFinalizeBatching())
                .finalizeBatchMaxSize(d.getFinalizeBatchMaxSize())
                .build();
    }

    /**
     * The session-scoped advisory locker ({@code lock.type=postgres-advisory}) holds one pooled
     * connection for every concurrently-held lock (ADR-0012). If every handler thread can hold a
     * lock at once, the fleet can exhaust the shared HikariCP pool and deadlock against its own
     * handlers — warn at startup when the sums line up that way. The default lease locker ({@code
     * lock.type=postgres-lease}, ADR-0022) holds no connection during the handler, so the scenario
     * is structurally impossible there and the warning stays silent.
     */
    private void warnIfPgLockCanExhaustPool(
            OutboxProperties properties,
            EventTypeConfig resolvedDefaults,
            java.util.List<EventHandler<?>> handlers,
            ObjectProvider<DataSource> qualifiedDataSourceProvider,
            ObjectProvider<DataSource> dataSourceProvider) {
        if (properties.getLock().getType() != OutboxProperties.LockType.postgres_advisory) {
            return;
        }
        // Lenient resolution (ADR-0024): this is best-effort diagnostics — ambiguity must skip the
        // warning, never fail startup (e.g. a user EntityLocker bean with several DataSources).
        DataSource dataSource =
                OutboxDataSourceResolver.resolveIfUnambiguous(
                        qualifiedDataSourceProvider, dataSourceProvider);
        Integer maxPoolSize = hikariMaxPoolSize(dataSource);
        if (maxPoolSize == null) {
            return; // not HikariCP (or no DataSource) — nothing reliable to compare against
        }
        int totalHandlerThreads = 0;
        for (EventHandler<?> h : handlers) {
            OutboxProperties.EventType override =
                    properties.getEventTypes().getOverrides().get(h.eventType());
            EventTypeConfig cfg =
                    override != null
                            ? mergeEventType(override, resolvedDefaults)
                            : resolvedDefaults;
            totalHandlerThreads += cfg.handlerPoolSize();
        }
        pgLockPoolWarning(totalHandlerThreads, maxPoolSize).ifPresent(log::warn);
    }

    /**
     * With a platform executor, {@code claim-min-free} above {@code handler-queue-capacity} means
     * the poller keeps waiting for the refill threshold after the queue is already empty — up to
     * {@code claim-min-free - handler-queue-capacity} handler threads idle until then. Valid (the
     * hard bound is {@code pool + queue}, checked by {@code EventTypeConfig}) but almost never
     * intended; for the virtual-thread executor the same setting is a deliberate concurrency /
     * batching trade and stays silent.
     */
    private void warnIfRefillThresholdIdlesThreads(
            OutboxProperties properties,
            EventTypeConfig resolvedDefaults,
            java.util.List<EventHandler<?>> handlers) {
        if (properties.getHandlerExecutor().getType() != OutboxProperties.ExecutorType.platform) {
            return;
        }
        for (EventHandler<?> h : handlers) {
            OutboxProperties.EventType override =
                    properties.getEventTypes().getOverrides().get(h.eventType());
            EventTypeConfig cfg =
                    override != null
                            ? mergeEventType(override, resolvedDefaults)
                            : resolvedDefaults;
            refillThresholdWarning(h.eventType(), cfg).ifPresent(log::warn);
        }
    }

    /**
     * Package-private for tests.
     */
    static java.util.Optional<String> refillThresholdWarning(
            String eventType, EventTypeConfig cfg) {
        if (cfg.claimMinFree() <= cfg.handlerQueueCapacity()) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of(
                "event type '"
                        + eventType
                        + "': claim-min-free ("
                        + cfg.claimMinFree()
                        + ") exceeds handler-queue-capacity ("
                        + cfg.handlerQueueCapacity()
                        + ") with handler-executor.type=platform — the poller waits for the refill"
                        + " threshold after the queue is already empty, leaving up to "
                        + (cfg.claimMinFree() - cfg.handlerQueueCapacity())
                        + " of the "
                        + cfg.handlerPoolSize()
                        + " handler thread(s) idle until then. Lower claim-min-free to at most the"
                        + " queue capacity, or raise handler-queue-capacity.");
    }

    /**
     * Package-private for tests.
     */
    static java.util.Optional<String> pgLockPoolWarning(int totalHandlerThreads, int maxPoolSize) {
        if (totalHandlerThreads < maxPoolSize) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of(
                "event-outboxer.lock.type=postgres-advisory holds one pooled connection per "
                        + "concurrently-held entity lock, and the total handler pool size ("
                        + totalHandlerThreads
                        + ") >= HikariCP maximum-pool-size ("
                        + maxPoolSize
                        + "): a saturated handler fleet can exhaust the connection pool and"
                        + " deadlock against its own handlers. Raise"
                        + " spring.datasource.hikari.maximum-pool-size, reduce the per-type handler"
                        + " pools, or switch to the lease locker"
                        + " (event-outboxer.lock.type=postgres-lease, ADR-0022), which holds no"
                        + " connection while the handler runs (ADR-0012).");
    }

    private static @Nullable Integer hikariMaxPoolSize(@Nullable DataSource dataSource) {
        if (dataSource == null
                || !ClassUtils.isPresent(
                        "com.zaxxer.hikari.HikariDataSource",
                        OutboxEngineAutoConfiguration.class.getClassLoader())) {
            return null;
        }
        return HikariSupport.maxPoolSize(dataSource);
    }

    /**
     * Loaded only after the classpath check above — keeps Hikari a truly optional dependency.
     */
    private static final class HikariSupport {

        private HikariSupport() {}

        static @Nullable Integer maxPoolSize(DataSource ds) {
            return ds instanceof HikariDataSource hikari ? hikari.getMaximumPoolSize() : null;
        }
    }

    /**
     * Field-by-field overlay of a (possibly sparse) properties object onto a fully resolved base
     * config — the "thin merge" documented in CONFIGURATION.md. Package-private for tests.
     */
    static EventTypeConfig mergeEventType(OutboxProperties.EventType e, EventTypeConfig base) {
        return EventTypeConfig.builder()
                .pollMinInterval(
                        e.getPollMinInterval() != null
                                ? e.getPollMinInterval()
                                : base.pollMinInterval())
                .pollMaxInterval(
                        e.getPollMaxInterval() != null
                                ? e.getPollMaxInterval()
                                : base.pollMaxInterval())
                .pollMultiplier(
                        e.getPollMultiplier() != null
                                ? e.getPollMultiplier()
                                : base.pollMultiplier())
                .claimBatchSize(
                        e.getClaimBatchSize() != null
                                ? e.getClaimBatchSize()
                                : base.claimBatchSize())
                .claimMinFree(
                        e.getClaimMinFree() != null ? e.getClaimMinFree() : base.claimMinFree())
                .handlerPoolSize(
                        e.getHandlerPoolSize() != null
                                ? e.getHandlerPoolSize()
                                : base.handlerPoolSize())
                .handlerQueueCapacity(
                        e.getHandlerQueueCapacity() != null
                                ? e.getHandlerQueueCapacity()
                                : base.handlerQueueCapacity())
                .handlerMaxRuntime(
                        e.getHandlerMaxRuntime() != null
                                ? e.getHandlerMaxRuntime()
                                : base.handlerMaxRuntime())
                .interruptStuckHandler(
                        e.getInterruptStuckHandler() != null
                                ? e.getInterruptStuckHandler()
                                : base.interruptStuckHandler())
                .lockTtl(e.getLockTtl() != null ? e.getLockTtl() : base.lockTtl())
                .lockWait(e.getLockWait() != null ? e.getLockWait() : base.lockWait())
                .build();
    }

    /**
     * @param client default publishing port
     * @param tracing resolved event-type trace policies for the publisher and dispatcher
     * @param listeners registry shared with the engine
     */
    record DefaultPublisher(
            OutboxEventPublisher client, TracePolicies tracing, OutboxListenerRegistry listeners) {}

    /**
     * @param client default tracking port
     */
    record DefaultTracker(OutboxEventTracker client) {}
}
