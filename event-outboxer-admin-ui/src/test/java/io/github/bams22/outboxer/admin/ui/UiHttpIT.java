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

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.bams22.outboxer.domain.PendingEvent;
import io.github.bams22.outboxer.domain.SerializedPayload;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.ClaimRequest;
import io.github.bams22.outboxer.storage.inmemory.InMemoryEventStore;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.authority.AuthorityUtils;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.AnonymousAuthenticationFilter;
import org.springframework.security.web.util.matcher.RequestMatcher;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.RouterFunctions;
import org.springframework.web.servlet.function.ServerResponse;

/**
 * HTTP boundary with a real servlet prefix and a host-owned security chain.
 */
class UiHttpIT {
    private static final String BASIC =
            "Basic "
                    + Base64.getEncoder()
                            .encodeToString("operator:pass".getBytes(StandardCharsets.UTF_8));
    private static final String HEADER = "X-Admin-Token";

    @ParameterizedTest
    @ValueSource(strings = {"BASIC", "APPLICATION_TOKEN"})
    void disabledListAndDetailsIncludeTheDisableTimeAndOriginalSchedule(String mode)
            throws Exception {
        try (var app = start(mode);
                var client = HttpClient.newHttpClient()) {
            var store = app.getBean(InMemoryEventStore.class);
            var id = UUID.randomUUID();
            var worker = new WorkerId("ui-test");
            store.save(
                    PendingEvent.builder()
                            .id(id)
                            .eventType("order")
                            .payload(SerializedPayload.ofText("{}"))
                            .payloadFormat("json")
                            .payloadClass("test.Order")
                            .runAt(Instant.EPOCH)
                            .traceContext(Map.of())
                            .build());
            var claim = store.claim(new ClaimRequest("order", worker, 1)).getFirst();
            store.markDisabled(id, worker, claim.claimedVersion(), "test");

            boolean basic = "BASIC".equals(mode);
            String events =
                    origin(app) + "/svc/v1" + (basic ? "/tools/api" : "/manage") + "/events";
            var request =
                    HttpRequest.newBuilder()
                            .header(
                                    basic ? HttpHeaders.AUTHORIZATION : HEADER,
                                    basic ? BASIC : "admin");
            var page = send(client, request.uri(URI.create(events + "?status=DISABLED")));
            var details = send(client, request.uri(URI.create(events + "/" + id)));
            assertThat(page.statusCode()).isEqualTo(200);
            assertThat(details.statusCode()).isEqualTo(200);
            var mapper = app.getBean(ObjectMapper.class);
            var disabledAt = store.findById(id).orElseThrow().disabledAt();
            assertThat(disabledAt).isNotNull();
            var row = mapper.readTree(page.body()).at("/events/0");
            for (var event : List.of(row, mapper.readTree(details.body()))) {
                assertThat(event.path("disabledAt").textValue()).isEqualTo(disabledAt.toString());
                assertThat(event.path("runAt").textValue()).isEqualTo("1970-01-01T00:00:00Z");
            }
        }
    }

    @Test
    void applicationOwnsTokenValidationAndControllerChecksTheConfiguredPermission()
            throws Exception {
        try (var app = start("APPLICATION_TOKEN");
                var client = HttpClient.newHttpClient()) {
            var root = origin(app) + "/svc/v1";
            var config = send(client, HttpRequest.newBuilder(URI.create(root + "/tools/config")));
            assertThat(config.statusCode()).isEqualTo(200);
            var settings = app.getBean(ObjectMapper.class).readTree(config.body());
            assertThat(settings.path("apiBase").textValue()).isEqualTo("/svc/v1/manage");
            assertThat(settings.path("headerName").textValue()).isEqualTo(HEADER);
            assertThat(settings.path("prefix").textValue()).isEmpty();
            var endpoint = HttpRequest.newBuilder(URI.create(root + "/manage/overview"));
            assertThat(send(client, endpoint).statusCode()).isEqualTo(401);
            assertThat(
                            send(client, endpoint.copy().header(HttpHeaders.AUTHORIZATION, BASIC))
                                    .statusCode())
                    .isEqualTo(401);
            assertThat(send(client, endpoint.copy().header(HEADER, "ordinary")).statusCode())
                    .isEqualTo(403);
            var response = send(client, endpoint.copy().header(HEADER, "admin"));
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.body()).contains("totalPending");
            assertThat(settings.has("relayEnabled")).isFalse();
            assertThat(settings.has("relayBulkEnabled")).isFalse();
            assertThat(
                            app.getBean(ObjectMapper.class)
                                    .readTree(response.body())
                                    .path("relayBulkEnabled")
                                    .asBoolean())
                    .isTrue();
            assertThat(
                            app.getBean(ObjectMapper.class)
                                    .readTree(response.body())
                                    .path("relayEnabled")
                                    .asBoolean())
                    .isTrue();
            for (var entry :
                    java.util.Map.of(
                                    "search",
                                    RelayHttpFixture.SEARCH,
                                    "republish",
                                    RelayHttpFixture.COPY)
                            .entrySet()) {
                var relay =
                        HttpRequest.newBuilder(URI.create(root + "/manage/relay/" + entry.getKey()))
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(entry.getValue()));
                assertThat(send(client, relay.copy().header(HEADER, "ordinary")).statusCode())
                        .isEqualTo(403);
                var ok = send(client, relay.copy().header(HEADER, "admin"));
                assertThat(ok.statusCode()).isEqualTo(200);
                assertThat(ok.body()).contains(RelayHttpFixture.ID.toString());
                assertThat(ok.headers().firstValue("Cache-Control")).hasValue("no-store");
            }
            String jobsPath = root + "/manage/relay/jobs";
            var prepare =
                    HttpRequest.newBuilder(URI.create(jobsPath))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(RelayHttpFixture.PREPARE));
            assertThat(send(client, prepare).statusCode()).isEqualTo(401);
            assertThat(send(client, prepare.copy().header(HEADER, "ordinary")).statusCode())
                    .isEqualTo(403);
            var prepared = send(client, prepare.copy().header(HEADER, "admin"));
            assertThat(prepared.statusCode()).isEqualTo(202);
            assertThat(prepared.headers().firstValue("Cache-Control")).hasValue("no-store");
            assertThat(
                            app.getBean(ObjectMapper.class)
                                    .readTree(prepared.body())
                                    .path("id")
                                    .asText())
                    .isEqualTo(RelayHttpFixture.ID.toString());
            var job = HttpRequest.newBuilder(URI.create(jobsPath + "/" + RelayHttpFixture.ID));
            assertThat(send(client, job.copy().header(HEADER, "ordinary")).statusCode())
                    .isEqualTo(403);
            assertThat(send(client, job.copy().header(HEADER, "admin")).statusCode())
                    .isEqualTo(200);
            var pause =
                    job.uri(URI.create(jobsPath + "/" + RelayHttpFixture.ID + "/pause"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"version\":3}"));
            assertThat(send(client, pause.copy().header(HEADER, "ordinary")).statusCode())
                    .isEqualTo(403);
            assertThat(send(client, pause.copy().header(HEADER, "admin")).statusCode())
                    .isEqualTo(200);
            assertThat(response.headers().allValues("Set-Cookie")).isEmpty();
            assertThat(send(client, endpoint).statusCode()).isEqualTo(401);
            var mutation =
                    HttpRequest.newBuilder(URI.create(root + "/manage/events/reenable-all"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"eventType\":\"order\"}"));
            assertThat(send(client, mutation.copy().header(HEADER, "ordinary")).statusCode())
                    .isEqualTo(403);
            assertThat(send(client, mutation.copy().header(HEADER, "admin")).statusCode())
                    .isEqualTo(200);
            assertThat(
                            send(
                                            client,
                                            HttpRequest.newBuilder(
                                                            URI.create(root + "/tools/api/events"))
                                                    .header(HttpHeaders.AUTHORIZATION, BASIC))
                                    .statusCode())
                    .isEqualTo(404);
        }
    }

    @Test
    void isolatedBasicDoesNotAuthenticateTheHostOrTheParallelRestController() throws Exception {
        try (var app = start("BASIC");
                var client = HttpClient.newHttpClient()) {
            var root = origin(app) + "/svc/v1";
            var api = HttpRequest.newBuilder(URI.create(root + "/tools/api/overview"));
            assertThat(send(client, api.copy().header(HEADER, "admin")).statusCode())
                    .isEqualTo(401);
            assertThat(
                            send(client, api.copy().header(HttpHeaders.AUTHORIZATION, BASIC))
                                    .statusCode())
                    .isEqualTo(200);
            var write =
                    HttpRequest.newBuilder(URI.create(root + "/tools/api/events/reenable-all"))
                            .header("Content-Type", "application/json")
                            .header("X-Outbox-UI", "1")
                            .header(HttpHeaders.AUTHORIZATION, BASIC)
                            .POST(HttpRequest.BodyPublishers.ofString("{\"eventType\":\"order\"}"));
            assertThat(
                            send(client, write.copy().header("Origin", "https://example.test"))
                                    .statusCode())
                    .isEqualTo(403);
            assertThat(send(client, write.copy().header("Origin", origin(app))).statusCode())
                    .isEqualTo(200);
            var ordinary = HttpRequest.newBuilder(URI.create(root + "/private"));
            assertThat(
                            send(client, ordinary.copy().header(HttpHeaders.AUTHORIZATION, BASIC))
                                    .statusCode())
                    .isEqualTo(401);
            assertThat(send(client, ordinary.copy().header(HEADER, "ordinary")).body())
                    .isEqualTo("private");
            assertThat(
                            send(
                                            client,
                                            HttpRequest.newBuilder(
                                                            URI.create(root + "/manage/events"))
                                                    .header(HttpHeaders.AUTHORIZATION, BASIC))
                                    .statusCode())
                    .isEqualTo(401);
        }
    }

    private static ServletWebServerApplicationContext start(String mode) {
        return (ServletWebServerApplicationContext)
                new SpringApplicationBuilder(
                                UiTestApplication.class, HostSecurity.class, RelayHttpFixture.class)
                        .properties(
                                "server.port=0",
                                "server.address=127.0.0.1",
                                "server.servlet.context-path=/svc",
                                "spring.mvc.servlet.path=/v1",
                                "event-outboxer.admin.ui.enabled=true",
                                "event-outboxer.admin.ui.base-path=/tools",
                                "event-outboxer.admin.ui.auth.mode=" + mode,
                                "event-outboxer.admin.ui.auth.token.header-name=" + HEADER,
                                "event-outboxer.admin.ui.auth.token.prefix=",
                                "event-outboxer.admin.ui.auth.basic.username=operator",
                                "event-outboxer.admin.ui.auth.basic.password=pass",
                                "event-outboxer.admin.rest.enabled=true",
                                "event-outboxer.admin.rest.base-path=/manage",
                                "event-outboxer.admin.rest.required-authority=MY_ADMIN")
                        .run();
    }

    private static String origin(ServletWebServerApplicationContext context) {
        return "http://127.0.0.1:" + context.getWebServer().getPort();
    }

    private static HttpResponse<String> send(HttpClient client, HttpRequest.Builder request)
            throws Exception {
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Configuration(proxyBeanMethods = false)
    @EnableWebSecurity
    @EnableMethodSecurity
    static class HostSecurity {
        @Bean
        RouterFunction<ServerResponse> ordinaryRoute() {
            return RouterFunctions.route()
                    .GET("/private", request -> ServerResponse.ok().body("private"))
                    .build();
        }

        @Bean
        SecurityFilterChain hostChain(HttpSecurity http) throws Exception {
            RequestMatcher tools = request -> request.getRequestURI().startsWith("/svc/v1/tools/");
            RequestMatcher rest = request -> request.getRequestURI().startsWith("/svc/v1/manage/");
            Filter tokenFilter =
                    (request, response, chain) -> {
                        String token = ((HttpServletRequest) request).getHeader(HEADER);
                        if ("ordinary".equals(token) || "admin".equals(token)) {
                            var auth =
                                    UsernamePasswordAuthenticationToken.authenticated(
                                            "user",
                                            null,
                                            AuthorityUtils.createAuthorityList(
                                                    "admin".equals(token)
                                                            ? "MY_ADMIN"
                                                            : "OUTBOX_ADMIN"));
                            SecurityContextHolder.getContext().setAuthentication(auth);
                        }
                        chain.doFilter(request, response);
                    };
            return http.authorizeHttpRequests(
                            auth ->
                                    auth.dispatcherTypeMatchers(DispatcherType.ERROR)
                                            .permitAll()
                                            .requestMatchers(tools)
                                            .permitAll()
                                            .anyRequest()
                                            .authenticated())
                    .sessionManagement(
                            session ->
                                    session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                    .csrf(csrf -> csrf.ignoringRequestMatchers(tools, rest))
                    .addFilterBefore(tokenFilter, AnonymousAuthenticationFilter.class)
                    .exceptionHandling(
                            errors ->
                                    errors.authenticationEntryPoint(
                                            (req, res, ex) -> res.setStatus(401)))
                    .build();
        }
    }
}
