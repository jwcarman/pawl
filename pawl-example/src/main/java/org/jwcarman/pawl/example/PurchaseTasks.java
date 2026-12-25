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
import java.util.Optional;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.jwcarman.pawl.example.Purchases.Command;
import org.jwcarman.pawl.example.Purchases.Item;
import org.jwcarman.pawl.example.Purchases.Task;
import org.springframework.stereotype.Component;

// tag::handler
/** What the rules ask for, done in the outside world. */
@Component
final class PurchaseTasks implements TaskHandler<Task, Command> {

  private final Mail mail;
  private final Supplier supplier;

  PurchaseTasks(Mail mail, Supplier supplier) {
    this.mail = mail;
    this.supplier = supplier;
  }

  // tag::policy
  @Override
  public TaskPolicy policyFor(Task task) {
    return switch (task) {
      // Three tries at sending the mail, and ten days for somebody to answer it.
      case Task.AskManager _ -> TaskPolicy.retrying(3).totalTimeout(Duration.ofDays(10));
      // Silent for ten seconds, and the server that was ordering is presumed dead.
      case Task.OrderItem _ -> TaskPolicy.retrying(10).attemptTimeout(Duration.ofSeconds(10));
    };
  }

  // end::policy

  // tag::perform
  @Override
  public TaskOutcome<Command> perform(Task task, TaskContext context) throws IOException {
    return switch (task) {
      case Task.AskManager(Item item) -> {
        mail.askToApprove(item.manager(), item, context.instanceId(), context.taskId());
        yield TaskOutcome.awaitReply();
      }
      case Task.OrderItem(Item item) ->
          TaskOutcome.tell(new Command.RecordOrder(supplier.order(item, context.taskId())));
    };
  }

  // end::perform

  // tag::abandoned
  @Override
  public Optional<Command> onAbandoned(AbandonedTask<Task> abandoned, TaskContext context) {
    return Optional.of(
        switch (abandoned) {
          case AbandonedTask.Known<Task> known ->
              switch (known.task()) {
                case Task.AskManager _ -> new Command.RecordNoAnswer();
                case Task.OrderItem _ -> new Command.ReportProblem();
              };
          case AbandonedTask.Unreadable<Task> _ -> new Command.ReportProblem();
        });
  }
  // end::abandoned
}
// end::handler
