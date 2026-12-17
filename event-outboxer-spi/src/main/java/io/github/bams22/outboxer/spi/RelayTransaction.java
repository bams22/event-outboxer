/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.spi;

import java.util.List;
import java.util.function.Supplier;

/**
 * Runs receipt reservation and publishing on the same outbox data source.
 */
@FunctionalInterface
public interface RelayTransaction {
    /**
     * Commit all queued copies and their receipt together, rolling back on failure.
     */
    List<RelayAdmin.Copy> execute(Supplier<List<RelayAdmin.Copy>> action);
}
