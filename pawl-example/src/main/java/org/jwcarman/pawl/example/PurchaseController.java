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

import java.net.URI;
import java.util.List;
import java.util.UUID;
import org.jwcarman.pawl.Recorded;
import org.jwcarman.pawl.ReplyOutcome;
import org.jwcarman.pawl.StateMachine;
import org.jwcarman.pawl.example.Purchases.Command;
import org.jwcarman.pawl.example.Purchases.Event;
import org.jwcarman.pawl.example.Purchases.Item;
import org.jwcarman.pawl.example.Purchases.State;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/purchases")
class PurchaseController {

  /** Where a purchase has got to, and how it got there. */
  record Purchase(State state, List<Recorded<Event>> history) {}

  private final StateMachine<State, Command, Event> purchases;

  PurchaseController(StateMachine<State, Command, Event> purchases) {
    this.purchases = purchases;
  }

  @PostMapping
  ResponseEntity<Void> request(@RequestBody Item item) {
    String id = UUID.randomUUID().toString();
    purchases.tell(id, new Command.RequestPurchase(item));
    return ResponseEntity.created(URI.create("/purchases/" + id)).build();
  }

  @GetMapping("/{id}")
  Purchase find(@PathVariable String id) {
    List<Recorded<Event>> history = purchases.history(id);
    if (history.isEmpty()) {
      throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    }
    return new Purchase(purchases.state(id), history);
  }

  /** The two links in the manager's mail. A real one would check who is following them. */
  @PostMapping("/{id}/answers/{taskId}/approve")
  String approve(@PathVariable String id, @PathVariable String taskId) {
    return answer(id, taskId, new Command.Approve());
  }

  @PostMapping("/{id}/answers/{taskId}/deny")
  String deny(@PathVariable String id, @PathVariable String taskId) {
    return answer(id, taskId, new Command.Deny("the manager said no"));
  }

  private String answer(String id, String taskId, Command command) {
    return switch (purchases.reply(id, taskId, command)) {
      case ReplyOutcome.Accepted(_, _) -> "Thank you.\n";
      case ReplyOutcome.Ignored(_) -> "This no longer needs an answer.\n";
      case ReplyOutcome.AlreadyAnswered(_) -> "This has already been answered.\n";
      case ReplyOutcome.Expired(_) -> "The time to answer this has passed.\n";
      case ReplyOutcome.NotWaiting() -> "Nothing is waiting for this answer.\n";
    };
  }
}
