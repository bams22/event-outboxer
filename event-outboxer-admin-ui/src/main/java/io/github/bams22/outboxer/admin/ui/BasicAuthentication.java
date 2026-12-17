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

import static io.github.bams22.outboxer.admin.ui.UiRoutes.response;
import static java.nio.charset.StandardCharsets.UTF_8;

import io.github.bams22.outboxer.admin.ui.OutboxAdminUiProperties.Basic;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.web.servlet.function.HandlerFilterFunction;
import org.springframework.web.servlet.function.HandlerFunction;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;

/**
 * Stateless guard applied to the entire Basic API router. Reject browser requests from other
 * origins even when the host has a permissive CORS configuration. A 401 carries no browser login
 * challenge because the UI owns the form and explicitly sends credentials on every request.
 */
final class BasicAuthentication implements HandlerFilterFunction<ServerResponse, ServerResponse> {
    private final byte[] expected;

    BasicAuthentication(Basic credentials) {
        expected =
                digest(
                        (credentials.getUsername() + ":" + credentials.getPassword())
                                .getBytes(UTF_8));
    }

    @Override
    public ServerResponse filter(ServerRequest request, HandlerFunction<ServerResponse> next)
            throws Exception {
        var authorization = request.headers().header(HttpHeaders.AUTHORIZATION);
        if (authorization.size() != 1 || !matches(authorization.getFirst())) {
            return response(HttpStatus.UNAUTHORIZED).build();
        }
        if (!sameOrigin(request)) {
            return response(HttpStatus.FORBIDDEN).build();
        }
        return next.handle(request);
    }

    private boolean matches(String header) {
        if (!header.regionMatches(true, 0, "Basic ", 0, 6)) {
            return false;
        }
        try {
            byte[] credentials = Base64.getDecoder().decode(header.substring(6));
            return MessageDigest.isEqual(expected, digest(credentials));
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    private static byte[] digest(byte[] input) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(input);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }

    private static boolean sameOrigin(ServerRequest request) {
        var origins = request.headers().header(HttpHeaders.ORIGIN);
        if (HttpMethod.GET.equals(request.method()) && origins.isEmpty()) {
            return true;
        }
        String expected = request.uri().getScheme() + "://" + request.uri().getRawAuthority();
        return origins.size() == 1
                && expected.equalsIgnoreCase(origins.getFirst())
                && (HttpMethod.GET.equals(request.method())
                        || "1".equals(request.headers().firstHeader("X-Outbox-UI")));
    }
}
