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

import org.jwcarman.pawl.example.Purchases.Item;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** Sends no mail. It says in the log what the manager would have read. */
@Component
class LoggedMail implements Mail {

  private static final Logger LOG = LoggerFactory.getLogger(LoggedMail.class);

  @Override
  public void askToApprove(String manager, Item item, String purchaseId, String taskId) {
    String link = "http://localhost:8080/purchases/" + purchaseId + "/answers/" + taskId;
    LOG.info(
        """
        Mail to {}: may we buy a {} for {} cents?
          yes: curl -X POST {}/approve
          no:  curl -X POST {}/deny
        """,
        manager,
        item.name(),
        item.cents(),
        link,
        link);
  }
}
