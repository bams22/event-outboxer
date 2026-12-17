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
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.github.bams22.outboxer.domain.EventStatus;
import io.github.bams22.outboxer.domain.PendingEvent;
import io.github.bams22.outboxer.domain.SerializedPayload;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.ClaimRequest;
import io.github.bams22.outboxer.storage.inmemory.InMemoryEventStore;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@SpringBootTest(
        classes = UiTestApplication.class,
        properties = {
            "spring.application.name=Example",
            "event-outboxer.admin.ui.enabled=true",
            "event-outboxer.admin.ui.auth.mode=BASIC",
            "event-outboxer.admin.ui.auth.basic.username=operator",
            "event-outboxer.admin.ui.auth.basic.password=Логин:!21"
        })
@AutoConfigureMockMvc
@org.springframework.context.annotation.Import(RelayHttpFixture.class)
class BasicRoutesTest {
    private static final String API = "/outbox-ui/api";
    private static final String AUTH = basic("operator:Логин:!21");
    private static final String ID = "c50cb742-7eef-43ba-ae66-be748eb8d257";

    @Autowired MockMvc mvc;
    @Autowired InMemoryEventStore store;

    @Test
    void bulkJobsUseTheSameApiAndReturnBoundedPages() throws Exception {
        String path = "/relay/jobs";
        String idPath = path + "/" + RelayHttpFixture.ID;
        mvc.perform(get(API + "/overview").header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(jsonPath("$.relayBulkEnabled").value(true))
                .andExpect(jsonPath("$.relayDefaultRate").value(42))
                .andExpect(jsonPath("$.relayMaxRate").value(200));
        mvc.perform(
                        write(path)
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(RelayHttpFixture.PREPARE))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.id").value(RelayHttpFixture.ID.toString()))
                .andExpect(jsonPath("$.status").value("PREPARING"))
                .andExpect(jsonPath("$.filter.value").value("demo"))
                .andExpect(header().string("Cache-Control", "no-store"));
        String cursor = RelayHttpFixture.AT + "_" + RelayHttpFixture.ID;
        mvc.perform(get(API + path).param("limit", "1").header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.jobs.length()").value(1))
                .andExpect(jsonPath("$.nextCursor").value(cursor));
        mvc.perform(get(API + path).param("cursor", cursor).header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.jobs[0].status").value("COMPLETED"))
                .andExpect(jsonPath("$.nextCursor").doesNotExist());
        mvc.perform(
                        get(API + idPath + "/items")
                                .param("limit", "1")
                                .param("status", "SELECTED")
                                .header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].archivedAt").value(RelayHttpFixture.AT.toString()))
                .andExpect(jsonPath("$.nextCursor").value(cursor));
        mvc.perform(
                        get(API + idPath + "/items")
                                .param("cursor", cursor)
                                .param("status", "SELECTED")
                                .header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isOk())
                .andExpect(
                        jsonPath("$.items[0].archivedAt")
                                .value(RelayHttpFixture.AT.minusNanos(1000).toString()));
        mvc.perform(
                        get(API + idPath + "/items")
                                .param("status", "READY")
                                .header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isBadRequest());
        mvc.perform(get(API + path + "/" + ID).header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isNotFound());
        mvc.perform(
                        write(idPath + "/start")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"version\":3,\"rate\":25}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.version").value(4))
                .andExpect(jsonPath("$.status").value("RUNNING"))
                .andExpect(jsonPath("$.rate").value(25));
        mvc.perform(
                        write(idPath + "/start")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"version\":2,\"rate\":25}"))
                .andExpect(status().isConflict());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{}",
                "{\"version\":3}",
                "{\"version\":3,\"rate\":25.5}",
                "{\"version\":3.5,\"rate\":25}",
                "{\"version\":9223372036854775808,\"rate\":25}",
                "{\"version\":-1,\"rate\":25}",
                "{\"version\":3,\"rate\":0}",
                "{\"version\":3,\"rate\":201}"
            })
    void bulkStartRejectsInvalidVersionsAndRates(String body) throws Exception {
        mvc.perform(
                        write("/relay/jobs/" + RelayHttpFixture.ID + "/start")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(body))
                .andExpect(status().isBadRequest());
    }

    @Test
    void relayReadsAndWritesShareTheBasicBoundaryAndPreservePrecision() throws Exception {
        mvc.perform(get("/outbox-ui/relay.js")).andExpect(status().isOk());
        mvc.perform(get(API + "/overview").header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(jsonPath("$.relayEnabled").value(true));
        mvc.perform(
                        write("/relay/search")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(RelayHttpFixture.SEARCH))
                .andExpect(status().isOk())
                .andExpect(
                        jsonPath("$.messages[0].archivedAt").value(RelayHttpFixture.AT.toString()))
                .andExpect(
                        jsonPath("$.nextCursor")
                                .value(RelayHttpFixture.AT + "_" + RelayHttpFixture.ID))
                .andExpect(jsonPath("$.route").value("ALLOWED"));
        mvc.perform(
                        write("/relay/republish")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(RelayHttpFixture.COPY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.copies[0].sourceId").value(RelayHttpFixture.ID.toString()));
        mvc.perform(
                        write("/relay/republish")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(RelayHttpFixture.COPY.replace("123456", "123455")))
                .andExpect(status().isConflict());
        mvc.perform(write("/relay/search").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void publicConfigOnlyExposesTheLoginContractAndKeepsContextPath() throws Exception {
        mvc.perform(get("/shop/outbox-ui/config").contextPath("/shop"))
                .andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", containsString("no-store")))
                .andExpect(jsonPath("$.mode").value("BASIC"))
                .andExpect(jsonPath("$.apiBase").value("/shop/outbox-ui/api"))
                .andExpect(jsonPath("$.applicationName").value("Example"))
                .andExpect(jsonPath("$.headerName").value("Authorization"))
                .andExpect(jsonPath("$.prefix").value("Basic"))
                .andExpect(content().string(not(containsString("operator"))))
                .andExpect(content().string(not(containsString("!21"))));
    }

    @Test
    void shellAndScriptsAreAccessibleOnlyUnderUiPrefix() throws Exception {
        mvc.perform(get("/outbox-ui"))
                .andExpect(status().is3xxRedirection())
                .andExpect(header().string("Location", "outbox-ui/"));
        mvc.perform(get("/outbox-ui/"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.TEXT_HTML))
                .andExpect(
                        header().string(
                                        "Content-Security-Policy",
                                        containsString("frame-ancestors 'none'")))
                .andExpect(header().string("X-Content-Type-Options", "nosniff"))
                .andExpect(header().string("Referrer-Policy", "no-referrer"));
        mvc.perform(get("/outbox-ui/app.js"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith("text/javascript"));
        mvc.perform(get("/outbox-ui/jobs.js"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith("text/javascript"));
        mvc.perform(get("/outbox-ui/app.css"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith("text/css"));
        mvc.perform(get("/outbox-ui/META-INF/MANIFEST.MF")).andExpect(status().isNotFound());
        mvc.perform(get("/app.js")).andExpect(status().isNotFound());
        mvc.perform(get("/jobs.js")).andExpect(status().isNotFound());
        mvc.perform(get("/outbox-admin/events").header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isNotFound());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "/overview",
                "/pending-types",
                "/events",
                "/events/" + ID,
                "/archive",
                "/archive/" + ID,
                "/workers",
                "/relay/jobs",
                "/relay/jobs/" + ID,
                "/relay/jobs/" + ID + "/items"
            })
    void allReadsRequireCredentials(String path) throws Exception {
        mvc.perform(get(API + path))
                .andExpect(status().isUnauthorized())
                .andExpect(header().doesNotExist("WWW-Authenticate"))
                .andExpect(header().string("Cache-Control", containsString("no-store")));
        mvc.perform(get(API + path).header(HttpHeaders.AUTHORIZATION, basic("operator:wrong")))
                .andExpect(status().isUnauthorized());
    }

    @ParameterizedTest
    @ValueSource(strings = {"Basic ?!", "Basic ", "Bearer anything", "basic aQ=="})
    void malformedCredentialsAreRejected(String value) throws Exception {
        mvc.perform(get(API + "/events").header(HttpHeaders.AUTHORIZATION, value))
                .andExpect(status().isUnauthorized());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "/events/" + ID + "/reenable",
                "/events/" + ID + "/replay",
                "/events/reenable-all",
                "/events/replay-all",
                "/relay/search",
                "/relay/republish",
                "/relay/jobs",
                "/relay/jobs/" + ID + "/start",
                "/relay/jobs/" + ID + "/pause",
                "/relay/jobs/" + ID + "/resume",
                "/relay/jobs/" + ID + "/rate",
                "/relay/jobs/" + ID + "/cancel",
                "/purge/archive",
                "/purge/disabled"
            })
    void everyWriteChecksCredentialsAndOriginBeforeReadingAnyPayload(String path) throws Exception {
        mvc.perform(
                        post(API + path)
                                .header("Origin", "http://localhost")
                                .header("X-Outbox-UI", "1"))
                .andExpect(status().isUnauthorized());
        mvc.perform(
                        post(API + path)
                                .header(HttpHeaders.AUTHORIZATION, AUTH)
                                .header("Origin", "http://localhost"))
                .andExpect(status().isForbidden());
        mvc.perform(
                        post(API + path)
                                .header(HttpHeaders.AUTHORIZATION, AUTH)
                                .header("X-Outbox-UI", "1"))
                .andExpect(status().isForbidden());
        mvc.perform(
                        post(API + path)
                                .header(HttpHeaders.AUTHORIZATION, AUTH)
                                .header("X-Outbox-UI", "1")
                                .header("Origin", "http://localhost.evil"))
                .andExpect(status().isForbidden());
    }

    @Test
    void authenticatedRequestsOperateOnTheSameStoreAsTheHost() throws Exception {
        var id = UUID.randomUUID();
        var type = "Orders-" + id;
        var worker = new WorkerId("ui-test");
        store.save(
                PendingEvent.builder()
                        .id(id)
                        .eventType(type)
                        .payload(SerializedPayload.ofText("{\"value\":42}"))
                        .payloadFormat("json")
                        .payloadClass("test.Order")
                        .runAt(Instant.EPOCH)
                        .traceContext(Map.of())
                        .build());
        var claim = store.claim(new ClaimRequest(type, worker, 1)).getFirst();
        store.markDisabled(id, worker, claim.claimedVersion(), "test");
        mvc.perform(
                        get(API + "/events")
                                .param("type", type)
                                .header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", containsString("no-store")))
                .andExpect(jsonPath("$.events[0].id").value(id.toString()));
        mvc.perform(get(API + "/events/" + id).header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DISABLED"));
        mvc.perform(write("/events/" + id + "/reenable"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.count").value(1));
        assertThat(store.findById(id).orElseThrow().status()).isEqualTo(EventStatus.PENDING);
        mvc.perform(write("/events/" + id + "/reenable")).andExpect(status().isConflict());
        mvc.perform(write("/events/" + id + "/replay")).andExpect(status().isNotFound());
        mvc.perform(get(API + "/archive/" + id).header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isNotFound());
        mvc.perform(get(API + "/pending-types").header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.types[0].eventType").value(type));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "/events/reenable-all",
                "/events/replay-all",
                "/purge/archive",
                "/purge/disabled"
            })
    void bulkWritesRejectMalformedBodiesAndAcceptCorrectOnes(String path) throws Exception {
        mvc.perform(write(path).contentType(MediaType.APPLICATION_JSON).content("{bad"))
                .andExpect(status().isBadRequest());
        var json =
                switch (path) {
                    case "/purge/archive" -> "{\"archivedBefore\":\"2025-01-01T00:00:00Z\"}";
                    case "/purge/disabled" -> "{\"olderThan\":\"2025-01-01T00:00:00Z\"}";
                    default -> "{\"eventType\":\"missing\"}";
                };
        mvc.perform(write(path).contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(status().isOk());
    }

    @Test
    void diagnosticsAndCursorErrorsReachTheUi() throws Exception {
        mvc.perform(get(API + "/overview").header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalPending").isNumber());
        mvc.perform(get(API + "/workers").header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.available").value(false));
        mvc.perform(get(API + "/archive").header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.available").value(false));
        mvc.perform(get(API + "/events?cursor=oops").header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isBadRequest());
        mvc.perform(
                        get(API + "/archive?archivedAfter=oops")
                                .header(HttpHeaders.AUTHORIZATION, AUTH))
                .andExpect(status().isBadRequest());
    }

    private static String basic(String credentials) {
        return "Basic "
                + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
    }

    private static MockHttpServletRequestBuilder write(String path) {
        return post(API + path)
                .header(HttpHeaders.AUTHORIZATION, AUTH)
                .header("X-Outbox-UI", "1")
                .header("Origin", "http://localhost");
    }
}
