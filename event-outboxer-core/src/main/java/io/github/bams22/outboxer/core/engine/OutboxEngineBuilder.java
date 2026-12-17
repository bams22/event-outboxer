/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.core.engine;

import io.github.bams22.outboxer.api.handle.EventHandler;
import io.github.bams22.outboxer.api.handle.FailureHandler;
import io.github.bams22.outboxer.api.handle.builtin.FailureHandlers;
import io.github.bams22.outboxer.api.observer.OutboxListener;
import io.github.bams22.outboxer.api.publish.OutboxEventPublisher;
import io.github.bams22.outboxer.api.track.OutboxEventTracker;
import io.github.bams22.outboxer.core.concurrent.NamedThreadFactory;
import io.github.bams22.outboxer.core.config.EventTypeConfig;
import io.github.bams22.outboxer.core.config.EventTypeConfigProvider;
import io.github.bams22.outboxer.core.config.MaintenanceConfig;
import io.github.bams22.outboxer.core.config.RetentionConfig;
import io.github.bams22.outboxer.core.dispatch.DispatcherConfig;
import io.github.bams22.outboxer.core.dispatch.EventHandlerResolver;
import io.github.bams22.outboxer.core.dispatch.FailureHandlerResolver;
import io.github.bams22.outboxer.core.dispatch.HandlerDispatcher;
import io.github.bams22.outboxer.core.dispatch.InFlightRegistry;
import io.github.bams22.outboxer.core.listener.LoggingOutboxListener;
import io.github.bams22.outboxer.core.listener.OutboxListenerRegistry;
import io.github.bams22.outboxer.core.maintenance.EngineHealthCheckTask;
import io.github.bams22.outboxer.core.maintenance.HeartbeatTask;
import io.github.bams22.outboxer.core.maintenance.MaintenanceScheduler;
import io.github.bams22.outboxer.core.maintenance.OrphanRecoveryTask;
import io.github.bams22.outboxer.core.maintenance.RetentionTask;
import io.github.bams22.outboxer.core.maintenance.StaleClaimSweeperTask;
import io.github.bams22.outboxer.core.maintenance.WatchdogTask;
import io.github.bams22.outboxer.core.polling.HandlerExecutorGate;
import io.github.bams22.outboxer.core.polling.LockAndFetchStrategy;
import io.github.bams22.outboxer.core.polling.PollStrategy;
import io.github.bams22.outboxer.core.polling.Poller;
import io.github.bams22.outboxer.core.polling.PollerWakeHub;
import io.github.bams22.outboxer.core.publish.DefaultOutboxEventPublisher;
import io.github.bams22.outboxer.core.publish.NoTransactionPolicy;
import io.github.bams22.outboxer.core.publish.TransactionContext;
import io.github.bams22.outboxer.core.tracing.SafeOutboxTracer;
import io.github.bams22.outboxer.core.tracing.TracePolicy;
import io.github.bams22.outboxer.core.track.DefaultOutboxEventTracker;
import io.github.bams22.outboxer.core.workerid.WorkerIdFactory;
import io.github.bams22.outboxer.domain.EventType;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.domain.WorkerInfo;
import io.github.bams22.outboxer.domain.exception.NoEventHandlersException;
import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.EntityLocker;
import io.github.bams22.outboxer.spi.EventSerializer;
import io.github.bams22.outboxer.spi.EventSerializerRegistry;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.OutboxAdmin;
import io.github.bams22.outboxer.spi.OutboxTracer;
import io.github.bams22.outboxer.spi.WorkerRegistry;
import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Plain-Java builder for {@link OutboxEngine} — the only way to assemble one; the Spring Boot
 * starter feeds its Spring-managed collaborators through this builder as well.
 *
 * <p>Required collaborators: {@link EventStore}, {@link WorkerRegistry}, {@link EventSerializer},
 * and at least one {@link EventHandler} — unless the engine is declared {@link
 * #publishOnly(boolean) publish-only}. Every other knob has a default.
 *
 * <p>A publish-only engine (ADR-0029) registers its worker, runs heartbeat / orphan recovery /
 * retention and exposes the publisher, but starts no pollers: events it persists wait for an
 * instance that processes them. Handlers registered on a publish-only engine are ignored, which
 * lets one code base run as API nodes and worker nodes. Without the flag an empty handler set is
 * rejected with {@link NoEventHandlersException} — persisting events nobody processes is almost
 * always a wiring mistake.
 */
@Slf4j
public final class OutboxEngineBuilder {

    private @Nullable EventStore store;
    private @Nullable WorkerRegistry registry;
    private @Nullable EventSerializer serializer;
    private final List<EventSerializer> additionalSerializers = new ArrayList<>();
    private final Map<String, EventSerializer> writeSerializerOverrides = new LinkedHashMap<>();
    private EntityLocker locker = EntityLocker.NOOP;
    private Clock clock = Clock.system();
    private @Nullable TransactionContext txContext;
    private @Nullable OutboxEventPublisher publisher;
    private @Nullable OutboxEventTracker tracker;
    private NoTransactionPolicy noTxPolicy = NoTransactionPolicy.IGNORE;
    private final List<EventHandler<?>> handlers = new ArrayList<>();
    private boolean publishOnly = false;
    private @Nullable FailureHandler<?> defaultFailureHandler;
    private final Map<String, FailureHandler<?>> perTypeFailureHandlers = new HashMap<>();
    private EventTypeConfig defaultEventTypeConfig = EventTypeConfig.defaults();
    private final Map<String, EventTypeConfig> perTypeOverrides = new HashMap<>();
    private MaintenanceConfig maintenanceConfig = MaintenanceConfig.defaults();
    private DispatcherConfig dispatcherConfig = DispatcherConfig.defaults();
    private final List<OutboxListener> listeners = new ArrayList<>();
    private @Nullable OutboxListenerRegistry listenerRegistry;
    private boolean includeLoggingListener = true;
    private OutboxTracer tracer = OutboxTracer.NOOP;
    private @Nullable TracePolicy tracePolicy;
    private Map<String, TracePolicy> tracePolicyOverrides = Map.of();
    private OutboxTracer.Propagation deferredPropagation =
            DefaultOutboxEventPublisher.DEFAULT_DEFERRED_PROPAGATION;
    private Duration linkThreshold = DefaultOutboxEventPublisher.DEFAULT_LINK_THRESHOLD;
    private Supplier<WorkerId> workerIdSupplier = WorkerIdFactory.defaultGenerator();
    private @Nullable String host;
    private final Map<String, String> workerMetadata = new LinkedHashMap<>();
    private @Nullable Function<EventTypeConfig, ExecutorService> handlerExecutorFactory;
    private @Nullable PollStrategy pollStrategy;
    private @Nullable PollerWakeHub wakeHub;
    private @Nullable OutboxAdmin admin;
    private boolean archiveEnabled = false;
    private RetentionConfig retentionConfig = RetentionConfig.disabled();

    // ---------------------------------------------------------------------------------------------
    // required collaborators
    // ---------------------------------------------------------------------------------------------

    public OutboxEngineBuilder eventStore(EventStore store) {
        this.store = Objects.requireNonNull(store);
        return this;
    }

    public OutboxEngineBuilder workerRegistry(WorkerRegistry registry) {
        this.registry = Objects.requireNonNull(registry);
        return this;
    }

    /**
     * The write serializer: every published event is serialized with it and stamped with its {@code
     * format()}. It is also registered for reads automatically.
     */
    public OutboxEngineBuilder eventSerializer(EventSerializer serializer) {
        this.serializer = Objects.requireNonNull(serializer);
        return this;
    }

    /**
     * Read-only serializers for formats other than the write serializer's (ADR-0025). During a
     * format migration, register yesterday's serializer here so in-flight events written in the old
     * format keep deserializing until they drain.
     */
    public OutboxEngineBuilder additionalSerializers(EventSerializer... more) {
        for (EventSerializer s : more) {
            additionalSerializers.add(Objects.requireNonNull(s, "serializer must not be null"));
        }
        return this;
    }

    /**
     * Per-event-type write serializer override (ADR-0025 amendment): events of {@code eventType}
     * are serialized with — and stamped with the {@code format()} of — the given serializer instead
     * of the default {@link #eventSerializer(EventSerializer)}. Every other type keeps the default.
     * Useful for a gradual format migration one event type at a time; the override serializer is
     * registered for reads automatically.
     */
    /**
     * Typed variant of {@link #writeSerializerOverride(String, EventSerializer)}.
     */
    public OutboxEngineBuilder writeSerializerOverride(
            EventType<?> type, EventSerializer serializer) {
        return writeSerializerOverride(
                Objects.requireNonNull(type, "type must not be null").name(), serializer);
    }

    public OutboxEngineBuilder writeSerializerOverride(
            String eventType, EventSerializer serializer) {
        Objects.requireNonNull(eventType, "eventType must not be null");
        if (eventType.isBlank()) {
            throw new IllegalArgumentException("eventType must not be blank");
        }
        writeSerializerOverrides.put(
                eventType, Objects.requireNonNull(serializer, "serializer must not be null"));
        return this;
    }

    /**
     * Bulk variant of {@link #writeSerializerOverride(String, EventSerializer)}.
     */
    public OutboxEngineBuilder writeSerializerOverrides(Map<String, EventSerializer> overrides) {
        Objects.requireNonNull(overrides, "overrides must not be null");
        overrides.forEach(this::writeSerializerOverride);
        return this;
    }

    public OutboxEngineBuilder entityLocker(EntityLocker locker) {
        this.locker = Objects.requireNonNull(locker);
        return this;
    }

    public OutboxEngineBuilder clock(Clock clock) {
        this.clock = Objects.requireNonNull(clock);
        return this;
    }

    /**
     * How the default publisher and tracker detect a transaction on the calling thread. When unset,
     * each gets the default that does not break its plain-Java use (ADR-0038): the publisher
     * {@link TransactionContext#alwaysActive()}, the tracker {@link
     * TransactionContext#neverActive()} — its in-transaction guard is then off.
     */
    public OutboxEngineBuilder transactionContext(TransactionContext txContext) {
        this.txContext = Objects.requireNonNull(txContext);
        return this;
    }

    public OutboxEngineBuilder noTransactionPolicy(NoTransactionPolicy policy) {
        this.noTxPolicy = Objects.requireNonNull(policy);
        return this;
    }

    public OutboxEngineBuilder handler(EventHandler<?> handler) {
        handlers.add(Objects.requireNonNull(handler));
        return this;
    }

    public OutboxEngineBuilder handlers(List<? extends EventHandler<?>> list) {
        Objects.requireNonNull(list, "list must not be null");
        for (EventHandler<?> h : list) {
            handler(h);
        }
        return this;
    }

    /**
     * Declares the engine publish-only (ADR-0029): no pollers are started, registered handlers are
     * ignored, everything else (worker registration, maintenance, publisher) runs as usual. Default
     * {@code false} — then at least one handler is required.
     */
    public OutboxEngineBuilder publishOnly(boolean publishOnly) {
        this.publishOnly = publishOnly;
        return this;
    }

    public OutboxEngineBuilder defaultFailureHandler(FailureHandler<?> fh) {
        this.defaultFailureHandler = Objects.requireNonNull(fh);
        return this;
    }

    public OutboxEngineBuilder failureHandlerFor(String eventType, FailureHandler<?> fh) {
        Objects.requireNonNull(eventType, "eventType must not be null");
        Objects.requireNonNull(fh, "fh must not be null");
        perTypeFailureHandlers.put(eventType, fh);
        return this;
    }

    /**
     * Typed variant of {@link #failureHandlerFor(String, FailureHandler)}: the chain's payload type
     * is tied to the key's (ADR-0031).
     */
    public <T> OutboxEngineBuilder failureHandlerFor(EventType<T> type, FailureHandler<T> fh) {
        return failureHandlerFor(Objects.requireNonNull(type, "type must not be null").name(), fh);
    }

    public OutboxEngineBuilder defaultEventTypeConfig(EventTypeConfig cfg) {
        this.defaultEventTypeConfig = Objects.requireNonNull(cfg);
        return this;
    }

    public OutboxEngineBuilder eventTypeConfig(String eventType, EventTypeConfig cfg) {
        Objects.requireNonNull(eventType, "eventType must not be null");
        Objects.requireNonNull(cfg, "cfg must not be null");
        perTypeOverrides.put(eventType, cfg);
        return this;
    }

    /**
     * Typed variant of {@link #eventTypeConfig(String, EventTypeConfig)}.
     */
    public OutboxEngineBuilder eventTypeConfig(EventType<?> type, EventTypeConfig cfg) {
        return eventTypeConfig(Objects.requireNonNull(type, "type must not be null").name(), cfg);
    }

    public OutboxEngineBuilder maintenance(MaintenanceConfig cfg) {
        this.maintenanceConfig = Objects.requireNonNull(cfg);
        return this;
    }

    public OutboxEngineBuilder dispatcher(DispatcherConfig cfg) {
        this.dispatcherConfig = Objects.requireNonNull(cfg);
        return this;
    }

    public OutboxEngineBuilder listener(OutboxListener listener) {
        listeners.add(Objects.requireNonNull(listener));
        return this;
    }

    /**
     * Use a shared listener registry. When supplied, its own registrations replace the listeners
     * and default logging listener configured on this builder.
     */
    public OutboxEngineBuilder listenerRegistry(OutboxListenerRegistry registry) {
        this.listenerRegistry = Objects.requireNonNull(registry);
        return this;
    }

    public OutboxEngineBuilder includeLoggingListener(boolean include) {
        this.includeLoggingListener = include;
        return this;
    }

    /**
     * Tracing port (ADR-0023): PRODUCER span around every event insert, CONSUMER span around every
     * handler invocation. Default: {@link OutboxTracer#NOOP}. The builder wraps the tracer
     * defensively, so implementation failures degrade to no-op instead of breaking dispatch.
     */
    public OutboxEngineBuilder tracer(OutboxTracer tracer) {
        this.tracer = Objects.requireNonNull(tracer);
        return this;
    }

    /**
     * Default publish-time policy. When supplied it takes precedence over the legacy
     * {@code deferredPropagation} and {@code linkThreshold} settings.
     */
    public OutboxEngineBuilder tracePolicy(TracePolicy policy) {
        this.tracePolicy = Objects.requireNonNull(policy);
        return this;
    }

    /**
     * Replaces the resolved per-type policies. Unlisted types use the default policy.
     */
    public OutboxEngineBuilder tracePolicyOverrides(Map<String, TracePolicy> overrides) {
        this.tracePolicyOverrides = Map.copyOf(overrides);
        return this;
    }

    /**
     * Span shape of a deferred event (ADR-0023, 2026-08-28 amendment). {@link
     * OutboxTracer.Propagation#LINK} (default): an event whose {@code runAt} lies further than
     * {@link #linkThreshold(Duration)} ahead of the publish-time clock gets a CONSUMER span that
     * <em>links</em> to the PRODUCER span instead of descending from it, so a deliberately deferred
     * event does not stretch one trace across days. {@link OutboxTracer.Propagation#CHILD} disables
     * the rule — every event keeps parent-child continuity. Decided once at publish time; retries
     * and backlog never revisit it.
     */
    public OutboxEngineBuilder deferredPropagation(OutboxTracer.Propagation propagation) {
        this.deferredPropagation = Objects.requireNonNull(propagation);
        return this;
    }

    /**
     * How far ahead of the publish-time clock {@code runAt} must lie for an event to count as
     * deferred under {@link #deferredPropagation(OutboxTracer.Propagation)}. Default: {@link
     * DefaultOutboxEventPublisher#DEFAULT_LINK_THRESHOLD} (one minute); {@code Duration.ZERO} links
     * every event with an explicit future {@code runAt}.
     */
    public OutboxEngineBuilder linkThreshold(Duration threshold) {
        this.linkThreshold = Objects.requireNonNull(threshold);
        return this;
    }

    public OutboxEngineBuilder workerIdSupplier(Supplier<WorkerId> supplier) {
        this.workerIdSupplier = Objects.requireNonNull(supplier);
        return this;
    }

    public OutboxEngineBuilder host(String host) {
        this.host = Objects.requireNonNull(host);
        return this;
    }

    public OutboxEngineBuilder workerMetadata(String key, String value) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(value, "value must not be null");
        workerMetadata.put(key, value);
        return this;
    }

    public OutboxEngineBuilder handlerExecutorFactory(
            Function<EventTypeConfig, ExecutorService> factory) {
        this.handlerExecutorFactory = Objects.requireNonNull(factory);
        return this;
    }

    public OutboxEngineBuilder pollStrategy(PollStrategy strategy) {
        this.pollStrategy = Objects.requireNonNull(strategy);
        return this;
    }

    /**
     * Externally owned {@link PollerWakeHub} to register this engine's pollers in. Used by the
     * Spring Boot starter, where the {@code OutboxEventPublisher} bean is built independently of
     * the engine and both must share one hub. When unset, the builder creates a private hub for the
     * engine-internal publisher.
     */
    public OutboxEngineBuilder wakeHub(PollerWakeHub hub) {
        this.wakeHub = Objects.requireNonNull(hub);
        return this;
    }

    /**
     * Expose an already configured publisher through {@link OutboxEngine#publisher()}.
     * Configure its store, listener and poller wake hub when constructing it.
     */
    public OutboxEngineBuilder publisher(OutboxEventPublisher publisher) {
        this.publisher = Objects.requireNonNull(publisher);
        return this;
    }

    /**
     * Expose an already configured tracker through {@link OutboxEngine#tracker()}.
     * Configure its store, archive access and polling interval when constructing it.
     */
    public OutboxEngineBuilder tracker(OutboxEventTracker tracker) {
        this.tracker = Objects.requireNonNull(tracker);
        return this;
    }

    /**
     * Admin port used by the optional retention task and, when {@link #archiveEnabled(boolean)} is
     * set, by the default tracker for archive lookups (ADR-0038). Retention consumes the port only
     * when {@link #retention(RetentionConfig)} enables at least one threshold.
     */
    public OutboxEngineBuilder admin(OutboxAdmin admin) {
        this.admin = Objects.requireNonNull(admin);
        return this;
    }

    /**
     * Whether the store archives finalised events (ADR-0008) — mirror the storage adapter's own
     * archive setting. The default tracker consults the archive through the {@link
     * #admin(OutboxAdmin) admin} port when enabled. The default is {@code false} so that schemas
     * without the archive table remain usable (ADR-0038).
     */
    public OutboxEngineBuilder archiveEnabled(boolean archiveEnabled) {
        this.archiveEnabled = archiveEnabled;
        return this;
    }

    /**
     * Opt-in retention windows (ADR-0019). Disabled-event cleanup requires an
     * {@link #admin(OutboxAdmin) admin} implementing {@link io.github.bams22.outboxer.spi.DisabledRetention}.
     */
    public OutboxEngineBuilder retention(RetentionConfig config) {
        this.retentionConfig = Objects.requireNonNull(config);
        return this;
    }

    // ---------------------------------------------------------------------------------------------
    // build
    // ---------------------------------------------------------------------------------------------

    public OutboxEngine build() {
        EventStore eventStore = require(store, "eventStore");
        WorkerRegistry workerRegistry = require(registry, "workerRegistry");
        EventSerializer eventSerializer = require(serializer, "eventSerializer");
        if (handlers.isEmpty() && !publishOnly) {
            throw new NoEventHandlersException(
                    "no EventHandler registered — events would be persisted but never processed."
                            + " Register at least one handler, or declare the engine publish-only"
                            + " (OutboxEngineBuilder.publishOnly(true)) for an instance whose"
                            + " handlers run elsewhere.");
        }

        List<EventSerializer> allSerializers = new ArrayList<>();
        allSerializers.add(eventSerializer);
        allSerializers.addAll(additionalSerializers);
        allSerializers.addAll(writeSerializerOverrides.values());
        EventSerializerRegistry serializerRegistry = EventSerializerRegistry.of(allSerializers);

        OutboxListenerRegistry listener = resolveListenerRegistry();
        if (retentionConfig.disabledEnabled()) {
            require(admin, "admin for automatic DISABLED retention");
        }
        RetentionTask retention =
                admin != null && retentionConfig.enabled()
                        ? new RetentionTask(admin, listener, clock, retentionConfig)
                        : null;

        FailureHandler<?> defaults =
                defaultFailureHandler != null ? defaultFailureHandler : FailureHandlers.defaults();
        FailureHandlerResolver failureResolver =
                new FailureHandlerResolver(perTypeFailureHandlers, defaults);
        EventHandlerResolver handlerResolver = new EventHandlerResolver(handlers);
        EventTypeConfigProvider typeConfig =
                new EventTypeConfigProvider(defaultEventTypeConfig, perTypeOverrides);
        InFlightRegistry inFlight = new InFlightRegistry();

        WorkerId workerId = workerIdSupplier.get();
        WorkerInfo workerInfo =
                WorkerInfo.builder()
                        .id(workerId)
                        .host(host != null ? host : resolveHost())
                        .pid((int) ProcessHandle.current().pid())
                        .startedAt(clock.now())
                        .metadata(Map.copyOf(workerMetadata))
                        .build();

        // Reuse the dispatcher tracer when the builder also constructs the publisher.
        OutboxTracer safeTracer = SafeOutboxTracer.wrap(tracer);

        HandlerDispatcher dispatcher =
                HandlerDispatcher.builder()
                        .store(eventStore)
                        .locker(locker)
                        .serializerRegistry(serializerRegistry)
                        .handlerResolver(handlerResolver)
                        .failureHandlerResolver(failureResolver)
                        .inFlight(inFlight)
                        .listener(listener)
                        .clock(clock)
                        .workerId(workerId)
                        .typeConfig(typeConfig)
                        .dispatcherConfig(dispatcherConfig)
                        .tracer(safeTracer)
                        .build();

        PollStrategy strategy =
                pollStrategy != null ? pollStrategy : new LockAndFetchStrategy(eventStore);
        Function<EventTypeConfig, ExecutorService> executorFactory =
                handlerExecutorFactory != null ? handlerExecutorFactory : defaultExecutorFactory();

        // Publish-only: no executors and no pollers; registered handlers are deliberately ignored.
        List<EventHandler<?>> polledHandlers = publishOnly ? List.of() : handlers;
        if (publishOnly) {
            log.info(
                    "publish-only engine: {} handler(s) registered but no pollers will start on"
                            + " this instance",
                    handlers.size());
        }
        Map<String, EventTypeConfig> executorConfigs = new LinkedHashMap<>();
        for (EventHandler<?> h : polledHandlers) {
            executorConfigs.put(h.eventType(), typeConfig.forType(h.eventType()));
        }
        HandlerExecutorManager executors =
                new HandlerExecutorManager(executorFactory, executorConfigs);

        PollerWakeHub hub = wakeHub != null ? wakeHub : new PollerWakeHub();
        List<Poller> pollers = new ArrayList<>(polledHandlers.size());
        for (EventHandler<?> h : polledHandlers) {
            String type = h.eventType();
            EventTypeConfig cfg =
                    Objects.requireNonNull(
                            executorConfigs.get(type), "no executor config for type " + type);
            HandlerExecutorGate gate = executors.executorFor(type);
            Poller poller =
                    Poller.builder()
                            .eventType(type)
                            .workerId(workerId)
                            .strategy(strategy)
                            .dispatcher(dispatcher)
                            .handlerExecutor(gate)
                            .listener(listener)
                            .config(cfg)
                            .build();
            // Couple the two ends of the pipeline: a saturated executor freeing a slot wakes the
            // poller immediately instead of costing the remainder of the poll interval.
            gate.onCapacityAvailable(poller::wake);
            hub.register(poller);
            pollers.add(poller);
        }

        OutboxEventPublisher enginePublisher =
                publisher != null
                        ? publisher
                        : buildPublisher(eventStore, eventSerializer, listener, hub, safeTracer);
        OutboxEventTracker engineTracker =
                tracker != null
                        ? tracker
                        : DefaultOutboxEventTracker.builder()
                                .store(eventStore)
                                .admin(archiveEnabled ? admin : null)
                                .transactionContext(txContext)
                                .build();

        HeartbeatTask heartbeat = new HeartbeatTask(workerRegistry, workerInfo, clock, listener);
        OrphanRecoveryTask orphanTask =
                OrphanRecoveryTask.builder()
                        .registry(workerRegistry)
                        .store(eventStore)
                        .clock(clock)
                        .config(maintenanceConfig)
                        .listener(listener)
                        .build();
        WatchdogTask watchdog =
                WatchdogTask.builder()
                        .inFlight(inFlight)
                        .store(eventStore)
                        .clock(clock)
                        .typeConfig(typeConfig)
                        .listener(listener)
                        .abandonedGrace(maintenanceConfig.abandonedHandlerGrace())
                        .build();

        // The engine-health-check needs to report crashes to the engine, but the engine isn't
        // constructed yet. Resolve with an AtomicReference the lambda dereferences at run time.
        AtomicReference<OutboxEngine> engineRef = new AtomicReference<>();
        EngineHealthCheckTask engineHealthCheck =
                new EngineHealthCheckTask(
                        pollers,
                        (reason, cause) -> {
                            OutboxEngine e = engineRef.get();
                            if (e != null) {
                                e.markCrashed(reason, cause);
                            }
                        });
        Duration staleClaimThreshold =
                resolveStaleClaimThreshold(maintenanceConfig, executorConfigs.values());
        StaleClaimSweeperTask staleClaimSweeper = null;
        if (staleClaimThreshold == null) {
            log.info(
                    "Local claim recovery disabled because this instance polls no event types and"
                            + " has no explicit stale-claim threshold");
        } else if (!supportsLocalRecovery(eventStore)) {
            log.warn(
                    "Local claim recovery disabled for {}. Implement"
                            + " EventStore.localClaimRecovery() or override sweepStaleOwned() to"
                            + " recover abandoned claims on a live worker",
                    eventStore.getClass().getName());
        } else {
            staleClaimSweeper =
                    StaleClaimSweeperTask.builder()
                            .workerId(workerId)
                            .inFlight(inFlight)
                            .store(eventStore)
                            .listener(listener)
                            .threshold(staleClaimThreshold)
                            .interval(maintenanceConfig.staleClaimSweepInterval())
                            .batchSize(maintenanceConfig.reclaimBatchSize())
                            .build();
        }
        MaintenanceScheduler maintenance =
                MaintenanceScheduler.builder()
                        .heartbeat(heartbeat)
                        .orphanRecovery(orphanTask)
                        .watchdog(watchdog)
                        .engineHealthCheck(engineHealthCheck)
                        .retention(retention)
                        .staleClaimSweeper(staleClaimSweeper)
                        .config(maintenanceConfig)
                        .listener(listener)
                        .build();

        OutboxEngine engine =
                new OutboxEngine(
                        workerRegistry,
                        workerInfo,
                        eventStore,
                        clock,
                        enginePublisher,
                        engineTracker,
                        maintenance,
                        heartbeat,
                        pollers,
                        executors,
                        inFlight,
                        listener,
                        maintenanceConfig.shutdownTimeout());
        engineRef.set(engine);
        return engine;
    }

    /**
     * A legacy adapter can override the single-phase operation without advertising any
     * capability. Check once during assembly, without running a probe against live claims.
     */
    private static boolean supportsLocalRecovery(EventStore store) {
        if (store.localClaimRecovery().isPresent()) return true;
        try {
            return store.getClass()
                            .getMethod(
                                    "sweepStaleOwned",
                                    Duration.class,
                                    int.class,
                                    WorkerId.class,
                                    Set.class)
                            .getDeclaringClass()
                    != EventStore.class;
        } catch (NoSuchMethodException e) {
            // Keep the compatible single-phase path if reflection metadata is unavailable.
            return true;
        }
    }

    /**
     * Use the explicit threshold or twice the largest handler runtime among locally polled
     * types. Publish-only engines need an explicit threshold to enable a local sweep.
     */
    static @Nullable Duration resolveStaleClaimThreshold(
            MaintenanceConfig maintenance, Collection<EventTypeConfig> typeConfigs) {
        Duration maxRuntime = Duration.ZERO;
        for (EventTypeConfig cfg : typeConfigs) {
            if (cfg.handlerMaxRuntime().compareTo(maxRuntime) > 0) {
                maxRuntime = cfg.handlerMaxRuntime();
            }
        }
        Duration explicit = maintenance.staleClaimThreshold();
        if (explicit == null) {
            return typeConfigs.isEmpty() ? null : maxRuntime.multipliedBy(2);
        }
        if (explicit.compareTo(maxRuntime) <= 0) {
            throw new IllegalArgumentException(
                    "staleClaimThreshold ("
                            + explicit
                            + ") must exceed the largest per-type handlerMaxRuntime ("
                            + maxRuntime
                            + ")");
        }
        return explicit;
    }

    // ---------------------------------------------------------------------------------------------
    // defaults
    // ---------------------------------------------------------------------------------------------

    private OutboxListenerRegistry resolveListenerRegistry() {
        if (listenerRegistry != null) {
            return listenerRegistry;
        }
        var registry = new OutboxListenerRegistry(listeners);
        if (includeLoggingListener) {
            registry.add(new LoggingOutboxListener());
        }
        return registry;
    }

    private OutboxEventPublisher buildPublisher(
            EventStore eventStore,
            EventSerializer eventSerializer,
            OutboxListenerRegistry listener,
            PollerWakeHub hub,
            OutboxTracer safeTracer) {
        return DefaultOutboxEventPublisher.builder()
                .store(eventStore)
                .serializer(eventSerializer)
                .writeSerializerOverrides(writeSerializerOverrides)
                .clock(clock)
                .transactionContext(txContext)
                .noTransactionPolicy(noTxPolicy)
                .listener(listener)
                .waker(hub)
                .tracer(safeTracer)
                .tracePolicy(tracePolicy)
                .tracePolicyOverrides(tracePolicyOverrides)
                .deferredPropagation(deferredPropagation)
                .linkThreshold(linkThreshold)
                .build();
    }

    private static Function<EventTypeConfig, ExecutorService> defaultExecutorFactory() {
        return cfg -> {
            BlockingQueue<Runnable> queue =
                    cfg.handlerQueueCapacity() == 0
                            ? new SynchronousQueue<>()
                            : (cfg.handlerQueueCapacity() > 0
                                    ? new ArrayBlockingQueue<>(cfg.handlerQueueCapacity())
                                    : new LinkedBlockingQueue<>());
            return new ThreadPoolExecutor(
                    cfg.handlerPoolSize(),
                    cfg.handlerPoolSize(),
                    0L,
                    TimeUnit.MILLISECONDS,
                    queue,
                    new NamedThreadFactory("outbox-handler", true),
                    new ThreadPoolExecutor.AbortPolicy());
        };
    }

    private static String resolveHost() {
        try {
            String h = InetAddress.getLocalHost().getHostName();
            if (h != null && !h.isBlank()) {
                return h;
            }
        } catch (UnknownHostException _) {
            // fall through
        }
        String name = ManagementFactory.getRuntimeMXBean().getName();
        int at = name.indexOf('@');
        return at >= 0 && at + 1 < name.length() ? name.substring(at + 1) : "unknown-host";
    }

    private static <T> T require(@Nullable T value, String name) {
        if (value == null) {
            throw new IllegalStateException(name + " must be configured before build()");
        }
        return value;
    }
}
