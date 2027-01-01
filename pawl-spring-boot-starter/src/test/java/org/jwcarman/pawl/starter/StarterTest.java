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
package org.jwcarman.pawl.starter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Decider;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.Projection;
import org.jwcarman.pawl.StateMachine;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.transaction.support.TransactionTemplate;

/** An application with the starter, an empty database, and nothing else. */
@SpringBootTest
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class StarterTest {

  enum Parcel {
    PACKED,
    ASKED,
    SENT
  }

  record Post(String to) {}

  static class Parcels
      implements Projection<Parcel, Parcel>, Decider<Parcel, Parcel, Parcel, Post> {
    @Override
    public Parcel initial(String instanceId) {
      return Parcel.PACKED;
    }

    @Override
    public Decision<Parcel, Post> decide(Parcel state, Parcel wanted, Instant now) {
      var decision = happened(wanted);
      return wanted == Parcel.ASKED ? decision.perform(new Post("Dana")) : decision;
    }

    @Override
    public Parcel apply(Parcel state, Parcel event) {
      return event;
    }
  }

  static class Courier implements TaskHandler<Post, Parcel> {
    @Override
    public TaskPolicy policyFor(Post task) {
      return TaskPolicy.once();
    }

    @Override
    public TaskOutcome<Parcel> perform(Post task, TaskContext context) {
      return TaskOutcome.tell(Parcel.SENT);
    }

    @Override
    public Optional<Parcel> onAbandoned(AbandonedTask<Post> abandoned, TaskContext context) {
      return Optional.empty();
    }
  }

  @SpringBootApplication
  static class Application {
    @Bean
    StateMachine<Parcel, Parcel, Parcel> parcels(Pawl pawl) {
      return pawl.stateMachine("parcels")
          .states(Parcel.class, new Parcels()::initial)
          .events(Parcel.class, new Parcels()::apply)
          .tasks(Post.class, new Courier())
          .decider(new Parcels())
          .build();
    }
  }

  private final StateMachine<Parcel, Parcel, Parcel> parcels;
  private final TransactionTemplate transactions;
  private final String id = UUID.randomUUID().toString();

  @Autowired
  StarterTest(StateMachine<Parcel, Parcel, Parcel> parcels, TransactionTemplate transactions) {
    this.parcels = parcels;
    this.transactions = transactions;
  }

  @Test
  void makes_its_tables_and_performs_tasks() {
    parcels.tell(id, Parcel.ASKED);
    await().until(() -> parcels.state(id) == Parcel.SENT);
    assertThat(parcels.history(id)).hasSize(2);
  }

  @Test
  void joins_the_applications_transactions() {
    transactions.executeWithoutResult(status -> {
      parcels.tell(id, Parcel.ASKED);
      status.setRollbackOnly();
    });
    assertThat(parcels.history(id)).isEmpty();
  }
}
