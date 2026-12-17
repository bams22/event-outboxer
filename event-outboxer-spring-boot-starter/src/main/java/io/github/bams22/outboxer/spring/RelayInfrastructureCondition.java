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

import org.springframework.boot.autoconfigure.condition.AnyNestedCondition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

/**
 * The operator and the bulk worker can run on separate instances. Both must see the
 * publisher's data source and the actual serializer registry of the engine.
 */
public final class RelayInfrastructureCondition extends AnyNestedCondition {
    public RelayInfrastructureCondition() {
        super(ConfigurationPhase.REGISTER_BEAN);
    }

    @ConditionalOnProperty(
            prefix = "event-outboxer.relay.stream.admin",
            name = "enabled",
            havingValue = "true")
    static class Administration {}

    @ConditionalOnProperty(
            prefix = "event-outboxer.relay.stream.bulk",
            name = "enabled",
            havingValue = "true")
    static class Worker {}
}
