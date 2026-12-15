/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.tracing.otel;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.OutboxTracer;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.baggage.Baggage;
import io.opentelemetry.api.baggage.propagation.W3CBaggagePropagator;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanId;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.LinkData;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OtelOutboxTracerTest {

    private static final WorkerId WORKER = new WorkerId("otel-test-worker");

    private InMemorySpanExporter exporter;
    private OpenTelemetrySdk sdk;
    private OtelOutboxTracer tracer;

    @BeforeEach
    void setUp() {
        exporter = InMemorySpanExporter.create();
        sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(
                                SdkTracerProvider.builder()
                                        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                                        .build())
                        .setPropagators(
                                ContextPropagators.create(
                                        TextMapPropagator.composite(
                                                W3CTraceContextPropagator.getInstance(),
                                                W3CBaggagePropagator.getInstance())))
                        .build();
        tracer = new OtelOutboxTracer(sdk);
    }

    @AfterEach
    void tearDown() {
        sdk.close();
    }

    private static OutboxTracer.ProcessSpanInfo processInfo(
            UUID eventId, Map<String, String> stored) {
        return new OutboxTracer.ProcessSpanInfo(eventId, "T", 1, WORKER, stored);
    }

    @Test
    void consumerSpanCarriesTheLockKeyAndWaitWhenTheHandlerDeclaresOne() {
        UUID id = UUID.randomUUID();
        OutboxTracer.ProcessSpan process =
                tracer.startProcessSpan(
                        new OutboxTracer.ProcessSpanInfo(
                                id,
                                "T",
                                1,
                                WORKER,
                                Map.of(),
                                OutboxTracer.Propagation.CHILD,
                                "order-42",
                                Duration.ofMillis(37)));
        process.close();

        SpanData consumer = exporter.getFinishedSpanItems().get(0);
        assertThat(consumer.getAttributes().get(AttributeKey.stringKey("event_outboxer.lock.key")))
                .isEqualTo("order-42");
        assertThat(
                        consumer.getAttributes()
                                .get(AttributeKey.longKey("event_outboxer.lock.wait_ms")))
                .isEqualTo(37L);

        exporter.reset();
        tracer.startProcessSpan(processInfo(id, Map.of())).close();
        SpanData keyless = exporter.getFinishedSpanItems().get(0);
        assertThat(keyless.getAttributes().get(AttributeKey.stringKey("event_outboxer.lock.key")))
                .isNull();
    }

    private static OutboxTracer.ProcessSpanInfo linkedInfo(
            UUID eventId, Map<String, String> stored) {
        return new OutboxTracer.ProcessSpanInfo(
                eventId, "T", 1, WORKER, stored, OutboxTracer.Propagation.LINK);
    }

    @Test
    void publishSpanCapturesItsOwnContext() {
        UUID id = UUID.randomUUID();

        OutboxTracer.PublishSpan span = tracer.startPublishSpan(id, "T");
        Map<String, String> stored = span.contextToStore();
        span.close();

        assertThat(stored).containsKey("traceparent");
        List<SpanData> finished = exporter.getFinishedSpanItems();
        assertThat(finished).hasSize(1);
        SpanData data = finished.get(0);
        assertThat(data.getName()).isEqualTo("outbox publish T");
        assertThat(data.getKind()).isEqualTo(SpanKind.PRODUCER);
        assertThat(stored.get("traceparent"))
                .contains(data.getTraceId())
                .contains(data.getSpanId());
        assertThat(data.getAttributes().get(AttributeKey.stringKey("messaging.system")))
                .isEqualTo("event_outboxer");
        assertThat(data.getAttributes().get(AttributeKey.stringKey("messaging.operation.type")))
                .isEqualTo("send");
        assertThat(data.getAttributes().get(AttributeKey.stringKey("messaging.destination.name")))
                .isEqualTo("T");
        assertThat(data.getAttributes().get(AttributeKey.stringKey("messaging.message.id")))
                .isEqualTo(id.toString());
        assertThat(data.getInstrumentationScopeInfo().getName())
                .isEqualTo(OtelOutboxTracer.INSTRUMENTATION_SCOPE);
    }

    @Test
    void publishSpanIsChildOfTheCallerSpanAndCarriesBaggage() {
        Tracer callerTracer = sdk.getTracer("test-caller");
        Span caller = callerTracer.spanBuilder("business-op").startSpan();
        Map<String, String> stored;
        try (Scope callerScope = caller.makeCurrent();
                Scope baggageScope =
                        Baggage.builder().put("tenant", "acme").build().makeCurrent()) {
            OutboxTracer.PublishSpan span = tracer.startPublishSpan(UUID.randomUUID(), "T");
            stored = span.contextToStore();
            span.close();
        }
        caller.end();

        List<SpanData> finished = exporter.getFinishedSpanItems();
        SpanData producer =
                finished.stream()
                        .filter(s -> s.getName().equals("outbox publish T"))
                        .findFirst()
                        .orElseThrow();
        SpanData business =
                finished.stream()
                        .filter(s -> s.getName().equals("business-op"))
                        .findFirst()
                        .orElseThrow();
        assertThat(producer.getTraceId()).isEqualTo(business.getTraceId());
        assertThat(producer.getParentSpanId()).isEqualTo(business.getSpanId());
        // Baggage is injected as a flat single-string header value — FlatMapJson-compatible.
        assertThat(stored.get("baggage")).contains("tenant=acme");
        assertThat(stored.values()).allSatisfy(v -> assertThat(v).isInstanceOf(String.class));
    }

    @Test
    void processSpanContinuesTheStoredTraceAsChildOfProducer() {
        UUID id = UUID.randomUUID();
        OutboxTracer.PublishSpan publish = tracer.startPublishSpan(id, "T");
        Map<String, String> stored = publish.contextToStore();
        publish.close();

        OutboxTracer.ProcessSpan process = tracer.startProcessSpan(processInfo(id, stored));
        process.close();

        List<SpanData> finished = exporter.getFinishedSpanItems();
        SpanData producer =
                finished.stream()
                        .filter(s -> s.getKind() == SpanKind.PRODUCER)
                        .findFirst()
                        .orElseThrow();
        SpanData consumer =
                finished.stream()
                        .filter(s -> s.getKind() == SpanKind.CONSUMER)
                        .findFirst()
                        .orElseThrow();
        assertThat(consumer.getName()).isEqualTo("outbox process T");
        assertThat(consumer.getTraceId()).isEqualTo(producer.getTraceId());
        assertThat(consumer.getParentSpanId()).isEqualTo(producer.getSpanId());
        assertThat(consumer.getAttributes().get(AttributeKey.longKey("event_outboxer.attempt")))
                .isEqualTo(1L);
        assertThat(consumer.getAttributes().get(AttributeKey.stringKey("event_outboxer.worker.id")))
                .isEqualTo(WORKER.value());
        assertThat(consumer.getAttributes().get(AttributeKey.stringKey("messaging.operation.type")))
                .isEqualTo("process");
    }

    @Test
    void processSpanIsCurrentAndBaggageRestoredWhileOpen() {
        Map<String, String> stored;
        try (Scope baggageScope = Baggage.builder().put("tenant", "acme").build().makeCurrent()) {
            OutboxTracer.PublishSpan publish = tracer.startPublishSpan(UUID.randomUUID(), "T");
            stored = publish.contextToStore();
            publish.close();
        }

        Span before = Span.current();
        OutboxTracer.ProcessSpan process =
                tracer.startProcessSpan(processInfo(UUID.randomUUID(), stored));
        Span during = Span.current();
        String tenantDuring = Baggage.current().getEntryValue("tenant");
        process.close();
        Span after = Span.current();

        assertThat(during.getSpanContext().isValid()).isTrue();
        assertThat(during).isNotEqualTo(before);
        assertThat(tenantDuring).isEqualTo("acme"); // extracted baggage restored for the handler
        assertThat(after).isEqualTo(before); // scope fully unwound
    }

    @Test
    void errorRecordsExceptionAndErrorStatus() {
        OutboxTracer.ProcessSpan process =
                tracer.startProcessSpan(processInfo(UUID.randomUUID(), Map.of()));
        IllegalStateException boom = new IllegalStateException("handler exploded");
        process.error(boom);
        process.close();

        SpanData data = exporter.getFinishedSpanItems().get(0);
        assertThat(data.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
        assertThat(data.getEvents())
                .anySatisfy(event -> assertThat(event.getName()).isEqualTo("exception"));
    }

    @Test
    void emptyStoredContextStartsANewTrace() {
        OutboxTracer.ProcessSpan process =
                tracer.startProcessSpan(processInfo(UUID.randomUUID(), Map.of()));
        process.close();

        SpanData data = exporter.getFinishedSpanItems().get(0);
        assertThat(data.getParentSpanId()).isEqualTo("0000000000000000"); // root span
        assertThat(data.getKind()).isEqualTo(SpanKind.CONSUMER);
    }

    /**
     * Deferred event (ADR-0023, 2026-08-28 amendment): the consumer span starts a new trace and
     * carries a span link to the producer instead of descending from it.
     */
    @Test
    void linkedProcessSpanIsARootThatLinksToTheProducerSpan() {
        UUID id = UUID.randomUUID();
        OutboxTracer.PublishSpan publish = tracer.startPublishSpan(id, "T");
        Map<String, String> stored = publish.contextToStore();
        publish.close();

        tracer.startProcessSpan(linkedInfo(id, stored)).close();

        List<SpanData> finished = exporter.getFinishedSpanItems();
        SpanData producer =
                finished.stream().filter(s -> s.getKind() == SpanKind.PRODUCER).findFirst().get();
        SpanData consumer =
                finished.stream().filter(s -> s.getKind() == SpanKind.CONSUMER).findFirst().get();
        assertThat(consumer.getParentSpanId()).isEqualTo(SpanId.getInvalid());
        assertThat(consumer.getTraceId()).isNotEqualTo(producer.getTraceId());
        assertThat(consumer.getLinks()).hasSize(1);
        LinkData link = consumer.getLinks().get(0);
        assertThat(link.getSpanContext().getTraceId()).isEqualTo(producer.getTraceId());
        assertThat(link.getSpanContext().getSpanId()).isEqualTo(producer.getSpanId());
        assertThat(
                        consumer.getAttributes()
                                .get(AttributeKey.stringKey("event_outboxer.source.trace_id")))
                .isEqualTo(producer.getTraceId());
        assertThat(
                        consumer.getAttributes()
                                .get(AttributeKey.stringKey("event_outboxer.source.span_id")))
                .isEqualTo(producer.getSpanId());
        assertThat(
                        consumer.getAttributes()
                                .get(AttributeKey.stringKey("event_outboxer.propagation")))
                .isEqualTo("link");
        // The regular child mode never carries the attribute.
        assertThat(
                        producer.getAttributes()
                                .get(AttributeKey.stringKey("event_outboxer.propagation")))
                .isNull();
    }

    @Test
    void linkedProcessSpanStillRestoresBaggageAndBecomesCurrent() {
        Map<String, String> stored;
        try (Scope baggageScope = Baggage.builder().put("tenant", "acme").build().makeCurrent()) {
            OutboxTracer.PublishSpan publish = tracer.startPublishSpan(UUID.randomUUID(), "T");
            stored = publish.contextToStore();
            publish.close();
        }

        Span before = Span.current();
        OutboxTracer.ProcessSpan process =
                tracer.startProcessSpan(linkedInfo(UUID.randomUUID(), stored));
        Span during = Span.current();
        String tenantDuring = Baggage.current().getEntryValue("tenant");
        process.close();

        assertThat(during.getSpanContext().isValid()).isTrue();
        assertThat(during).isNotEqualTo(before);
        assertThat(tenantDuring).isEqualTo("acme");
        assertThat(Span.current()).isEqualTo(before);
        SpanData consumer = exporter.getFinishedSpanItems().get(1);
        assertThat(consumer.getKind()).isEqualTo(SpanKind.CONSUMER);
        assertThat(consumer.getParentSpanId()).isEqualTo(SpanId.getInvalid());
    }

    @Test
    void linkedProcessSpanWithEmptyStoredContextIsAPlainRoot() {
        tracer.startProcessSpan(linkedInfo(UUID.randomUUID(), Map.of())).close();

        SpanData consumer = exporter.getFinishedSpanItems().get(0);
        assertThat(consumer.getParentSpanId()).isEqualTo(SpanId.getInvalid());
        assertThat(
                        consumer.getAttributes()
                                .get(AttributeKey.stringKey("event_outboxer.source.trace_id")))
                .isNull();
        assertThat(
                        consumer.getAttributes()
                                .get(AttributeKey.stringKey("event_outboxer.source.span_id")))
                .isNull();
        assertThat(consumer.getLinks()).isEmpty();
        assertThat(
                        consumer.getAttributes()
                                .get(AttributeKey.stringKey("event_outboxer.propagation")))
                .isEqualTo("link");
    }

    @Test
    void linkedTagsTheProducerSpan() {
        OutboxTracer.PublishSpan span = tracer.startPublishSpan(UUID.randomUUID(), "T");
        span.linked();
        span.close();

        SpanData data = exporter.getFinishedSpanItems().get(0);
        assertThat(data.getAttributes().get(AttributeKey.stringKey("event_outboxer.propagation")))
                .isEqualTo("link");
    }

    @Test
    void consumerSpanCountsAndLinksTheSweptDuplicates() {
        OutboxTracer.PublishSpan swept = tracer.startPublishSpan(UUID.randomUUID(), "T");
        Map<String, String> sweptContext = swept.contextToStore();
        swept.close();
        String sweptSpanId = exporter.getFinishedSpanItems().get(0).getSpanId();
        exporter.reset();

        OutboxTracer.ProcessSpan process =
                tracer.startProcessSpan(
                        new OutboxTracer.ProcessSpanInfo(
                                UUID.randomUUID(),
                                "T",
                                1,
                                WORKER,
                                Map.of(),
                                OutboxTracer.Propagation.CHILD,
                                null,
                                null,
                                List.of(sweptContext, Map.of("garbage", "not a carrier"))));
        process.close();

        // ADR-0037: the count includes every swept duplicate, the links only those whose stored
        // carrier parses to a valid span context.
        SpanData consumer = exporter.getFinishedSpanItems().get(0);
        assertThat(
                        consumer.getAttributes()
                                .get(AttributeKey.longKey("event_outboxer.coalesced_count")))
                .isEqualTo(2L);
        assertThat(consumer.getLinks()).hasSize(1);
        assertThat(consumer.getLinks().get(0).getSpanContext().getSpanId()).isEqualTo(sweptSpanId);

        exporter.reset();
        tracer.startProcessSpan(processInfo(UUID.randomUUID(), Map.of())).close();
        SpanData plain = exporter.getFinishedSpanItems().get(0);
        assertThat(
                        plain.getAttributes()
                                .get(AttributeKey.longKey("event_outboxer.coalesced_count")))
                .isNull();
        assertThat(plain.getLinks()).isEmpty();
    }

    @Test
    void closeIsIdempotent() {
        OutboxTracer.PublishSpan publish = tracer.startPublishSpan(UUID.randomUUID(), "T");
        publish.close();
        publish.close();
        OutboxTracer.ProcessSpan process =
                tracer.startProcessSpan(processInfo(UUID.randomUUID(), Map.of()));
        process.close();
        process.close();

        assertThat(exporter.getFinishedSpanItems()).hasSize(2);
    }

    @Test
    void noopOpenTelemetryDegradesToEmptyContext() {
        OtelOutboxTracer noop = new OtelOutboxTracer(OpenTelemetry.noop());

        OutboxTracer.PublishSpan publish = noop.startPublishSpan(UUID.randomUUID(), "T");
        assertThat(publish.contextToStore()).isEmpty();
        publish.close();

        OutboxTracer.ProcessSpan process =
                noop.startProcessSpan(processInfo(UUID.randomUUID(), Map.of()));
        process.close(); // nothing throws
    }

    @Test
    void primaryLinkSurvivesTheSdkLinkLimitWhenManyDuplicatesAreSwept() {
        var primary =
                Map.of("traceparent", "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1111111111111111-01");
        var duplicate =
                Map.of("traceparent", "00-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-2222222222222222-01");
        var info =
                new OutboxTracer.ProcessSpanInfo(
                        UUID.randomUUID(),
                        "T",
                        1,
                        WORKER,
                        primary,
                        OutboxTracer.Propagation.LINK,
                        null,
                        null,
                        java.util.Collections.nCopies(200, duplicate));
        tracer.startProcessSpan(info).close();
        SpanData consumer = exporter.getFinishedSpanItems().getFirst();
        assertThat(consumer.getLinks())
                .extracting(link -> link.getSpanContext().getSpanId())
                .contains("1111111111111111", "2222222222222222");
    }
}
