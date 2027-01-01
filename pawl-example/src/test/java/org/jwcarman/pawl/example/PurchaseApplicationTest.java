/*
 * Copyright © 2026 James Carman
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.jwcarman.pawl.example;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.jwcarman.pawl.example.Purchases.Item;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.RestClient;
import org.testcontainers.postgresql.PostgreSQLContainer;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PurchaseApplicationTest {

  /** Mail that can be read, and a supplier that is down once for every order. */
  static final class Outside implements Mail, Supplier {
    private final BlockingQueue<String> links = new LinkedBlockingQueue<>();
    private final AtomicInteger orders = new AtomicInteger();

    @Override
    public void askToApprove(String manager, Item item, String purchaseId, String taskId) {
      links.add("/purchases/" + purchaseId + "/answers/" + taskId);
    }

    @Override
    public String order(Item item, String idempotencyKey) throws IOException {
      if (orders.incrementAndGet() % 2 == 1) {
        throw new IOException("the supplier is down");
      }
      return "PO-1";
    }
  }

  @TestConfiguration
  static class Doubles {
    @Bean
    @Primary
    Outside outside() {
      return new Outside();
    }

    @Bean
    @ServiceConnection
    PostgreSQLContainer postgres() {
      return new PostgreSQLContainer("postgres:18-alpine");
    }
  }

  private final RestClient http;
  private final Outside outside;

  @Autowired
  PurchaseApplicationTest(@LocalServerPort int port, Outside outside) {
    this.http = RestClient.create("http://localhost:" + port);
    this.outside = outside;
  }

  private URI askForAChair() {
    return http.post()
        .uri("/purchases")
        .body(Map.of("name", "chair", "manager", "mo@example.com", "cents", 24000))
        .retrieve()
        .toBodilessEntity()
        .getHeaders()
        .getLocation();
  }

  private String mailed() throws InterruptedException {
    String link = outside.links.poll(10, TimeUnit.SECONDS);
    assertThat(link).as("the manager was asked").isNotNull();
    return link;
  }

  private String answer(String link) {
    return http.post().uri(link).retrieve().body(String.class);
  }

  private String look(URI purchase) {
    return http.get().uri(purchase.toString()).retrieve().body(String.class);
  }

  @Test
  void an_approved_purchase_is_ordered_though_the_supplier_was_down() throws Exception {
    URI purchase = askForAChair();
    assertThat(look(purchase)).contains("\"@type\":\"Waiting\"");
    String link = mailed();
    assertThat(answer(link + "/approve")).startsWith("Thank you");
    await().until(() -> look(purchase).contains("\"@type\":\"Ordered\""));
    assertThat(look(purchase)).contains("PO-1", "PurchaseApproved");
    assertThat(answer(link + "/deny")).startsWith("This has already been answered");
    assertThat(answer(purchase + "/answers/" + UUID.randomUUID() + "/deny"))
        .startsWith("Nothing is waiting for this answer");
  }

  @Test
  void a_denied_purchase_is_over() throws Exception {
    URI purchase = askForAChair();
    answer(mailed() + "/deny");
    assertThat(look(purchase)).contains("\"@type\":\"Denied\"", "the manager said no");
  }

  @Test
  void one_that_nobody_asked_for_is_not_found() {
    HttpStatus status =
        http.get()
            .uri("/purchases/nothing")
            .exchange((request, response) -> HttpStatus.valueOf(response.getStatusCode().value()));
    assertThat(status).isEqualTo(HttpStatus.NOT_FOUND);
  }
}
