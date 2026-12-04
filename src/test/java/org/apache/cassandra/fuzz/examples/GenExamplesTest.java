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

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.apache.cassandra.fuzz.Choices;
import org.apache.cassandra.fuzz.Gen;
import org.apache.cassandra.fuzz.Gens;
import org.apache.cassandra.fuzz.IntGen;
import org.apache.cassandra.fuzz.LongGen;
import org.apache.cassandra.fuzz.RandomSource;
import org.junit.jupiter.api.Test;

class GenExamplesTest {
    record Person(String name, int age) {}

    enum Level {
        IC1,
        IC2,
        IC3,
        IC4
    }

    @Test
    void composeGenerators() {
        RandomSource rs = RandomSource.create(42L);
        // @start region="gen-compose"
        // Primitive IntGen / LongGen avoid boxing; call boxed() when a Gen<Integer> is needed
        IntGen ageGen = Gens.ints().between(18, 100);
        LongGen idGen = Gens.longs().between(1, 1_000_000);
        Gen<String> nameGen = Gens.strings().ascii().ofLengthBetween(3, 12);

        // Compose generators into domain objects
        Gen<Person> personGen = r -> new Person(nameGen.next(r), ageGen.nextInt(r));

        // Transform and filter
        IntGen evenAges = ageGen.filter(age -> age % 2 == 0);
        Gen<String> labelGen = idGen.mapToObj(id -> "user-" + id);
        // @end

        Person person = personGen.next(rs);
        assertThat(person.name()).hasSizeBetween(3, 12);
        assertThat(person.age()).isBetween(18, 100);
        assertThat(evenAges.nextInt(rs) % 2).isZero();
        assertThat(labelGen.next(rs)).startsWith("user-");
    }

    @Test
    void weightedAndMetaRandomness() {
        RandomSource rs = RandomSource.create(7L);
        // @start region="gen-weighted-and-meta"
        // Weighted selection across generators
        Gen<String> roleGen = Gens.<String>oneOf()
                .add(5, Gens.constant("reader"))
                .add(2, Gens.constant("writer"))
                .add(1, Gens.constant("admin"))
                .build();

        // Meta-randomness: pick a distribution first, then sample from it
        Gen<Gen<Level>> levelDistributions = Gens.enums().allMixedDistribution(Level.class);
        Gen<Level> levelGen = levelDistributions.next(rs);

        // Collections sized by a range
        Gen<List<Level>> teamGen = Gens.lists(levelGen).ofSizeBetween(1, 5);
        // @end

        assertThat(roleGen.next(rs)).isIn("reader", "writer", "admin");
        assertThat(teamGen.next(rs)).hasSizeBetween(1, 5);
    }

    @Test
    void choicesDistributionsAndRemoval() {
        RandomSource rs = RandomSource.create(11L);
        // @start region="gen-choices"
        // Fixed Zipfian or median-biased choices, or a mixed meta-distribution across all shapes
        Choices<String> zipf = Gens.choices().zipf("hot", "warm", "cold");
        Choices<String> biased = Gens.choices().medianBiased(1, "a", "b", "c", "d");
        Gen<Choices<String>> mixed = Gens.choices().mixedDistribution("read", "write", "delete");

        // Remove an option mid-test while renormalizing the remaining weights
        Choices<String> active = mixed.next(rs).without("delete");
        // @end

        assertThat(zipf.next(rs)).isIn("hot", "warm", "cold");
        assertThat(biased.next(rs)).isIn("a", "b", "c", "d");
        assertThat(active.next(rs)).isIn("read", "write");
    }
}
