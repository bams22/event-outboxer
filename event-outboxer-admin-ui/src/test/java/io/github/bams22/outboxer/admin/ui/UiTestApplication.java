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

import io.github.bams22.outboxer.spi.OutboxAdmin;
import io.github.bams22.outboxer.storage.inmemory.InMemoryEventStore;
import io.github.bams22.outboxer.storage.inmemory.InMemoryOutboxAdmin;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.security.servlet.SecurityAutoConfiguration;
import org.springframework.boot.autoconfigure.security.servlet.UserDetailsServiceAutoConfiguration;
import org.springframework.context.annotation.Bean;

/**
 * Minimal servlet application. The UI must work without any security infrastructure.
 */
@SpringBootConfiguration
@EnableAutoConfiguration(
        exclude = {SecurityAutoConfiguration.class, UserDetailsServiceAutoConfiguration.class})
class UiTestApplication {

    @Bean
    InMemoryEventStore store() {
        return new InMemoryEventStore();
    }

    @Bean
    OutboxAdmin admin(InMemoryEventStore store) {
        return new InMemoryOutboxAdmin(store);
    }
}
