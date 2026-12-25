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
package org.jwcarman.pawl;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import liquibase.Contexts;
import liquibase.Liquibase;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.DirectoryResourceAccessor;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.simple.JdbcClient;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ChangelogTest {

  private static final String CHANGES =
      "org/jwcarman/pawl/postgres/db/changes/0001-create-tables.xml";

  private static List<String> filesRun() {
    return JdbcClient.create(Backing.dataSource())
        .sql("SELECT filename FROM databasechangelog WHERE author = 'pawl'")
        .query(String.class)
        .list();
  }

  /** Or somebody who includes it another way would have the tables made twice, which fails. */
  @Test
  void a_change_that_has_run_does_not_run_again_from_another_place(@TempDir Path elsewhere)
      throws Exception {
    List<String> before = filesRun();
    assertThat(before).isNotEmpty().containsOnly(CHANGES);
    try (InputStream changes = getClass().getClassLoader().getResourceAsStream(CHANGES)) {
      Files.copy(changes, elsewhere.resolve("moved.xml"));
    }
    var files = new DirectoryResourceAccessor(elsewhere);
    try (Connection connection = Backing.dataSource().getConnection();
        var liquibase = new Liquibase("moved.xml", files, new JdbcConnection(connection))) {
      liquibase.update(new Contexts());
    }
    assertThat(filesRun()).isEqualTo(before);
  }
}
