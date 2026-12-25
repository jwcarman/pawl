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
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.RestClient;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Buys a chair from the native image. Only the {@code native} profile runs it. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class NativeImageCheck {

  private static final Pattern STARTED = Pattern.compile("Started PurchaseApplication");
  private static final Pattern MAILED =
      Pattern.compile("(/purchases/[^/ ]+/answers/[^/ ]+)/approve");
  private static final Pattern ORDERING = Pattern.compile("Ordering a chair");

  /** The supplier takes five seconds, and fails half the time. */
  private static final Duration PATIENCE = Duration.ofMinutes(2);

  private static final PostgreSQLContainer DATABASE = new PostgreSQLContainer("postgres:18-alpine");

  private Process image;
  private Path log;
  private RestClient http;

  @BeforeAll
  static void startDatabase() {
    DATABASE.start();
  }

  @AfterAll
  static void stopDatabase() {
    DATABASE.stop();
  }

  @AfterEach
  void stop() {
    image.destroyForcibly();
  }

  private void start() throws IOException {
    int port;
    try (var any = new ServerSocket(0)) {
      port = any.getLocalPort();
    }
    log = Files.createTempFile(Path.of("target"), "native-image-", ".log");
    image =
        new ProcessBuilder(
                System.getProperty("purchases.image"),
                "--server.port=" + port,
                "--spring.datasource.url=" + DATABASE.getJdbcUrl(),
                "--spring.datasource.username=" + DATABASE.getUsername(),
                "--spring.datasource.password=" + DATABASE.getPassword(),
                "--spring.docker.compose.enabled=false")
            .redirectErrorStream(true)
            .redirectOutput(log.toFile())
            .start();
    http = RestClient.create("http://localhost:" + port);
    logged(STARTED);
  }

  private Matcher logged(Pattern pattern) {
    return await().atMost(PATIENCE).until(() -> pattern.matcher(read(log)), Matcher::find);
  }

  private static String read(Path file) {
    try {
      return Files.readString(file);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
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

  private String answer(String link) {
    return http.post().uri(link).retrieve().body(String.class);
  }

  private String look(URI purchase) {
    return http.get().uri(purchase.toString()).retrieve().body(String.class);
  }

  @Test
  void a_purchase_is_ordered_though_the_application_was_killed() throws Exception {
    start();
    URI purchase = askForAChair();
    assertThat(look(purchase)).contains("\"@type\":\"Waiting\"");
    assertThat(answer(logged(MAILED).group(1) + "/approve")).startsWith("Thank you");
    logged(ORDERING);
    image.destroyForcibly().waitFor();
    start();
    await().atMost(PATIENCE).until(() -> look(purchase).contains("\"@type\":\"Ordered\""));
    assertThat(look(purchase)).contains("PurchaseRequested", "PurchaseApproved", "ItemOrdered");
  }

  @Test
  void a_purchase_can_be_denied() throws Exception {
    start();
    URI purchase = askForAChair();
    assertThat(answer(logged(MAILED).group(1) + "/deny")).isNotBlank();
    assertThat(look(purchase)).contains("\"@type\":\"Denied\"");
  }
}
