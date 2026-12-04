/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.fuzz.examples;

import static org.apache.cassandra.fuzz.Property.qt;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.cassandra.fuzz.Gens;
import org.apache.cassandra.fuzz.RandomSource;
import org.junit.jupiter.api.Test;

class PropertyExamplesTest {
    @Test
    void basicRandomSource() {
        // @start region="property-random"
        qt().check(rs -> {
            int value = rs.nextInt(1, 100);
            RandomSource child = rs.fork();
            boolean coin = child.decide(0.5);
            String chosen = rs.pick("a", "b", "c");

            // Interop with JDK APIs expecting java.util.random.RandomGenerator
            List<String> items = new ArrayList<>(List.of("x", "y", "z"));
            Collections.shuffle(items, rs.asJdkRandom());

            assertThat(value).isBetween(1, 99);
            assertThat(chosen).isIn("a", "b", "c");
            assertThat(coin).isIn(true, false);
            assertThat(items).containsExactlyInAnyOrder("x", "y", "z");
        });
        // @end
    }

    @Test
    void forAllGenerators() {
        // @start region="property-for-all"
        // Single generator (IntGen converted via boxed())
        qt().forAll(Gens.ints().between(0, 1_000).boxed())
                .check(n -> assertThat(n).isBetween(0, 1_000));

        // Multiple generators
        qt().forAll(
                        Gens.strings().ascii().ofLengthBetween(0, 20),
                        Gens.lists(Gens.ints().between(1, 10).boxed()).ofSizeBetween(0, 5))
                .check((str, nums) -> {
                    assertThat(str.length()).isBetween(0, 20);
                    assertThat(nums).allSatisfy(v -> assertThat(v).isBetween(1, 10));
                });
        // @end
    }
}
