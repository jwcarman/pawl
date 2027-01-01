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

import java.time.Duration;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.StateMachine;
import org.jwcarman.pawl.example.Purchases.Command;
import org.jwcarman.pawl.example.Purchases.Event;
import org.jwcarman.pawl.example.Purchases.State;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class PurchaseApplication {

  public static void main(String[] args) {
    SpringApplication.run(PurchaseApplication.class, args);
  }

  /**
   * The starter supplies the {@code Pawl}, on this application's own database, and starts it once
   * every bean is in place.
   */
  @Bean
  StateMachine<State, Command, Event> purchases(Pawl pawl, PurchaseTasks tasks) {
    return pawl.stateMachine("purchases")
        .smartStates(State.class, id -> new State.New())
        .tasks(tasks)
        // So that a manager who clicks twice is told why nothing happens.
        .rememberReplies(Duration.ofDays(30))
        .build();
  }
}
