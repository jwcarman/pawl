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

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import org.jwcarman.pawl.example.Purchases.Item;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** Takes five seconds to answer, which is time enough to kill the server, and is often down. */
@Component
class UnreliableSupplier implements Supplier {

  private static final Logger LOG = LoggerFactory.getLogger(UnreliableSupplier.class);
  private static final Duration SLOW = Duration.ofSeconds(5);

  @Override
  public String order(Item item, String idempotencyKey) throws IOException {
    LOG.info("Ordering a {}, which takes {} seconds", item.name(), SLOW.toSeconds());
    try {
      Thread.sleep(SLOW);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("interrupted", e);
    }
    if (ThreadLocalRandom.current().nextBoolean()) {
      throw new IOException("the supplier is down");
    }
    // The same key gets the same confirmation, so ordering twice buys one chair.
    String confirmation = "PO-" + idempotencyKey.substring(0, 8);
    LOG.info("Ordered a {}: {}", item.name(), confirmation);
    return confirmation;
  }
}
