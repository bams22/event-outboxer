/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package com.example.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpStatus;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.util.ClassUtils;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Check the opt-in Maven profile against the packaged UI, without Spring Security.
 */
@EnabledIf("hasUi")
@ActiveProfiles("admin-ui")
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {"OUTBOX_ADMIN_USERNAME=operator", "OUTBOX_ADMIN_PASSWORD=example-only"})
@DirtiesContext
class AdminUiTest {

  static boolean hasUi() {
    return ClassUtils.isPresent(
        "io.github.bams22.outboxer.admin.ui.OutboxAdminUiAutoConfiguration",
        AdminUiTest.class.getClassLoader());
  }

  @TestConfiguration(proxyBeanMethods = false)
  static class Config {
    @Bean
    @ServiceConnection
    PostgreSQLContainer<?> postgres() {
      return new PostgreSQLContainer<>("postgres:15");
    }
  }

  @Test
  void basicProtectsTheOrderArchiveWithoutOpeningRest(
      @Autowired TestRestTemplate http, @Autowired OrderService orders) {
    var path = "/outbox-ui/api/archive";
    assertThat(http.getForEntity(path, String.class).getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
    assertThat(http.getForEntity("/outbox-admin/events", String.class).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(http.getForObject("/outbox-ui/", String.class)).contains("Event Outboxer");
    var id = orders.createOrder("customer", "demo@example.org", 123);
    var admin = http.withBasicAuth("operator", "example-only");
    await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
        assertThat(admin.getForObject(path, String.class))
            .contains("SEND_ORDER_CONFIRMATION", id.toString()));
  }
}
