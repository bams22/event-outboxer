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

import io.github.bams22.outboxer.core.publish.DefaultOutboxEventPublisher;
import io.github.bams22.outboxer.core.tracing.TracePolicy;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Resolves policies for both publisher construction paths, including publish-only nodes.
 *
 * @param defaults policy for unlisted event types
 * @param overrides policies after merging configured fields independently
 */
record TracePolicies(TracePolicy defaults, Map<String, TracePolicy> overrides) {
    private static final TracePolicy DEFAULT_POLICY =
            new TracePolicy(
                    TracePolicy.Mode.AUTO, DefaultOutboxEventPublisher.DEFAULT_LINK_THRESHOLD);

    static TracePolicies from(OutboxProperties.EventTypes types) {
        TracePolicy defaults = merge(types.getDefaults().getTracing(), DEFAULT_POLICY, "defaults");
        Map<String, TracePolicy> overrides = new LinkedHashMap<>();
        types.getOverrides()
                .forEach(
                        (name, type) -> {
                            var tracing = type.getTracing();
                            if (tracing.getPropagation() != null
                                    || tracing.getLinkThreshold() != null) {
                                overrides.put(name, merge(tracing, defaults, "overrides." + name));
                            }
                        });
        return new TracePolicies(defaults, Map.copyOf(overrides));
    }

    private static TracePolicy merge(
            OutboxProperties.EventTracing configured, TracePolicy inherited, String path) {
        Duration threshold = configured.getLinkThreshold();
        if (threshold != null && threshold.isNegative()) {
            throw new IllegalArgumentException(
                    "event-outboxer.event-types."
                            + path
                            + ".tracing.link-threshold must not be negative, got "
                            + threshold);
        }
        return new TracePolicy(
                configured.getPropagation() != null
                        ? configured.getPropagation()
                        : inherited.propagation(),
                threshold != null ? threshold : inherited.linkThreshold());
    }
}
