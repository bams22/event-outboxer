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

import io.github.bams22.outboxer.admin.ui.OutboxAdminUiProperties.Mode;
import io.swagger.v3.oas.annotations.media.Schema;
import java.net.URI;
import java.util.List;
import java.util.Objects;
import org.springframework.core.io.ClassPathResource;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.RouterFunctions;
import org.springframework.web.servlet.function.ServerResponse;
import org.springframework.web.util.ServletRequestPathUtils;

/**
 * Public login page and immutable asset allowlist. Files are outside all default Boot static
 * directories, so disabling the router also hides the shell.
 */
final class UiRoutes {
    private static final String POLICY =
            "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:;"
                    + " connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action"
                    + " 'none'";

    private UiRoutes() {}

    static RouterFunction<ServerResponse> shell(
            OutboxAdminUiProperties ui, String apiBase, String applicationName) {
        String base = ui.getBasePath();
        URI slash = URI.create(base.substring(base.lastIndexOf('/') + 1) + "/");
        boolean basic = ui.getAuth().getMode() == Mode.BASIC;
        var token = ui.getAuth().getToken();
        var routes =
                RouterFunctions.route()
                        .GET(
                                base,
                                request ->
                                        response(HttpStatus.TEMPORARY_REDIRECT)
                                                .location(slash)
                                                .build())
                        .GET(base + "/", request -> asset("index.html", MediaType.TEXT_HTML))
                        .GET(
                                base + "/index.html",
                                request -> asset("index.html", MediaType.TEXT_HTML))
                        .GET(
                                base + "/app.css",
                                request -> asset("app.css", MediaType.parseMediaType("text/css")))
                        .GET(
                                base + "/config",
                                request -> {
                                    var servlet = request.servletRequest();
                                    String prefix =
                                            Objects.toString(
                                                    ServletRequestPathUtils.getServletPathPrefix(
                                                            servlet),
                                                    "");
                                    return json(
                                            new ClientSettings(
                                                    applicationName,
                                                    Objects.requireNonNull(ui.getAuth().getMode()),
                                                    servlet.getContextPath() + prefix + apiBase,
                                                    basic ? "Authorization" : token.getHeaderName(),
                                                    basic ? "Basic" : token.getPrefix()));
                                });
        for (String script :
                List.of(
                        "app.js",
                        "api.js",
                        "actions.js",
                        "views.js",
                        "icons.js",
                        "relay.js",
                        "jobs.js")) {
            routes.GET(
                    base + "/" + script,
                    request -> asset(script, MediaType.parseMediaType("text/javascript")));
        }
        return routes.build();
    }

    private static ServerResponse asset(String name, MediaType type) {
        return response(HttpStatus.OK)
                .contentType(type)
                .body(new ClassPathResource("event-outboxer/ui/" + name));
    }

    static ServerResponse json(Object body) {
        return response(HttpStatus.OK).contentType(MediaType.APPLICATION_JSON).body(body);
    }

    static ServerResponse.BodyBuilder response(HttpStatusCode status) {
        return ServerResponse.status(status)
                .cacheControl(CacheControl.noStore())
                .header("Content-Security-Policy", POLICY)
                .header("X-Content-Type-Options", "nosniff")
                .header("Referrer-Policy", "no-referrer");
    }

    @Schema(description = "Public, non-secret settings for the embedded admin UI")
    private record ClientSettings(
            @Schema(description = "Service displayed in the panel") String applicationName,
            @Schema(description = "Login form variant") Mode mode,
            @Schema(description = "Same-origin API path including servlet mappings") String apiBase,
            @Schema(description = "Request header carrying the credentials") String headerName,
            @Schema(description = "Credential scheme or an empty string") String prefix) {}
}
