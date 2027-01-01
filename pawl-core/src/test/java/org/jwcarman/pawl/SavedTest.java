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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class SavedTest {

  private static String text(Saved saved) {
    return new String(saved.toBytes(), UTF_8);
  }

  /** If this fails, nobody can read what they have encrypted. Change the code, not the test. */
  @Test
  void the_bytes_stay_as_they_are() {
    assertThat(new Saved.Event("m", "é", 258).toBytes())
        .isEqualTo(
            HexFormat.of()
                .parseHex(
                    "0000000a7061776c2e6576656e74"
                        + "000000016d"
                        + "00000002c3a9"
                        + "000000080000000000000102"));
    assertThat(text(new Saved.Snapshot("m", "i", 1)))
        .isEqualTo("\0\0\0\rpawl.snapshot\0\0\0\1m\0\0\0\1i\0\0\0\10\0\0\0\0\0\0\0\1");
    assertThat(text(new Saved.Task("m", "i", "t")))
        .isEqualTo("\0\0\0\tpawl.task\0\0\0\1m\0\0\0\1i\0\0\0\1t");
  }

  @Test
  void no_two_things_have_the_same_bytes() {
    var different =
        List.<Saved>of(
            new Saved.Event("m", "i", 1),
            new Saved.Event("m", "i", 2),
            new Saved.Event("m", "other", 1),
            new Saved.Event("other", "i", 1),
            new Saved.Event("mi", "", 1),
            new Saved.Event("", "mi", 1),
            new Saved.Snapshot("m", "i", 1),
            new Saved.Task("m", "i", "1"),
            new Saved.Task("m", "i1", ""),
            new Saved.Task("m", "i", "\0\0\0\0\0\0\0\1"));
    assertThat(different)
        .extracting(saved -> HexFormat.of().formatHex(saved.toBytes()))
        .doesNotHaveDuplicates();
  }
}
