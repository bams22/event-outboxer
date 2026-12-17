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

import static io.github.bams22.outboxer.admin.ui.UiRoutes.json;
import static io.github.bams22.outboxer.admin.ui.UiRoutes.response;

import io.github.bams22.outboxer.admin.rest.AdminDtos;
import io.github.bams22.outboxer.admin.rest.AdminOperations;
import io.github.bams22.outboxer.admin.rest.RelayDtos;
import io.github.bams22.outboxer.admin.rest.RelayJobDtos;
import io.github.bams22.outboxer.admin.ui.OutboxAdminUiProperties.Basic;
import io.github.bams22.outboxer.domain.EventStatus;
import io.github.bams22.outboxer.spi.RelayJobs;
import jakarta.servlet.ServletException;
import java.io.IOException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.servlet.function.HandlerFunction;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.RouterFunctions;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;

/**
 * HTTP bindings for the isolated UI API. Operations and DTOs are shared with admin-rest.
 */
final class BasicApi {
    private BasicApi() {}

    static RouterFunction<ServerResponse> routes(
            String base, Basic credentials, AdminOperations admin) {
        return RouterFunctions.route()
                .GET(base + "/overview", request -> json(admin.overview()))
                .GET(base + "/pending-types", request -> json(admin.pendingTypes()))
                .GET(base + "/workers", request -> json(admin.workers()))
                .GET(
                        base + "/events",
                        request ->
                                json(
                                        admin.events(
                                                EventStatus.valueOf(
                                                        request.param("status").orElse("DISABLED")),
                                                request.param("type").orElse(null),
                                                limit(request),
                                                request.param("cursor").orElse(null))))
                .GET(base + "/events/{id}", request -> result(admin.event(id(request))))
                .GET(
                        base + "/archive",
                        request ->
                                json(
                                        admin.archive(
                                                request.param("type").orElse(null),
                                                request.param("archivedAfter")
                                                        .map(Instant::parse)
                                                        .orElse(null),
                                                request.param("archivedBefore")
                                                        .map(Instant::parse)
                                                        .orElse(null),
                                                limit(request),
                                                request.param("cursor").orElse(null))))
                .GET(base + "/archive/{id}", request -> result(admin.archivedEvent(id(request))))
                .POST(base + "/relay/search", jsonBody(RelayDtos.Search.class, admin::searchRelay))
                .POST(
                        base + "/relay/republish",
                        jsonBody(RelayDtos.Republish.class, admin::republish))
                .POST(
                        base + "/relay/jobs",
                        jsonBody(RelayJobDtos.Prepare.class, admin::prepareRelayJob))
                .GET(
                        base + "/relay/jobs",
                        request ->
                                result(
                                        admin.relayJobs(
                                                request.param("limit")
                                                        .map(Integer::parseInt)
                                                        .orElse(20),
                                                request.param("cursor").orElse(null))))
                .GET(base + "/relay/jobs/{id}", request -> result(admin.relayJob(id(request))))
                .GET(
                        base + "/relay/jobs/{id}/items",
                        request ->
                                result(
                                        admin.relayJobItems(
                                                id(request),
                                                limit(request),
                                                request.param("cursor").orElse(null),
                                                request.param("status").orElse(null))))
                .POST(
                        base + "/relay/jobs/{id}/{action:start|pause|resume|rate|cancel}",
                        request ->
                                result(
                                        admin.commandRelayJob(
                                                id(request),
                                                RelayJobs.Action.valueOf(
                                                        request.pathVariable("action")
                                                                .toUpperCase(Locale.ROOT)),
                                                requiredBody(request, RelayJobDtos.Command.class))))
                .POST(
                        base + "/events/{id}/reenable",
                        request -> result(admin.reenable(id(request))))
                .POST(base + "/events/{id}/replay", request -> result(admin.replay(id(request))))
                .POST(
                        base + "/events/reenable-all",
                        jsonBody(AdminDtos.ReenableAllRequest.class, admin::reenableAll))
                .POST(
                        base + "/events/replay-all",
                        jsonBody(AdminDtos.ReplayAllRequest.class, admin::replayAll))
                .POST(
                        base + "/purge/disabled",
                        jsonBody(AdminDtos.PurgeDisabledRequest.class, admin::purgeDisabled))
                .POST(
                        base + "/purge/archive",
                        jsonBody(AdminDtos.PurgeArchiveRequest.class, admin::purgeArchive))
                .filter(new BasicAuthentication(credentials))
                .onError(
                        ex ->
                                ex instanceof IllegalArgumentException
                                        || ex instanceof DateTimeParseException
                                        || ex instanceof HttpMessageNotReadableException,
                        (ex, request) ->
                                response(HttpStatus.BAD_REQUEST)
                                        .contentType(MediaType.APPLICATION_JSON)
                                        .body(new AdminDtos.ErrorResponse("Invalid admin request")))
                .build();
    }

    private static int limit(ServerRequest request) {
        return request.param("limit").map(Integer::parseInt).orElse(50);
    }

    private static UUID id(ServerRequest request) {
        return UUID.fromString(request.pathVariable("id"));
    }

    private static <T> HandlerFunction<ServerResponse> jsonBody(
            Class<T> type, Function<T, Object> operation) {
        return request -> {
            Object value = operation.apply(requiredBody(request, type));
            return value instanceof ResponseEntity<?> entity ? result(entity) : json(value);
        };
    }

    private static <T> T requiredBody(ServerRequest request, Class<T> type)
            throws ServletException, IOException {
        T parsed = request.body(type);
        if (parsed == null) {
            throw new IllegalArgumentException("Request body is required");
        }
        return parsed;
    }

    private static ServerResponse result(ResponseEntity<?> result) {
        var response = response(result.getStatusCode());
        Object body = result.getBody();
        return body == null
                ? response.build()
                : response.contentType(MediaType.APPLICATION_JSON).body(body);
    }
}
