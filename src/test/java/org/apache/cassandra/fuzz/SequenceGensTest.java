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

package org.apache.cassandra.fuzz;

import static org.apache.cassandra.fuzz.Property.qt;
import static org.apache.cassandra.fuzz.Stateful.commands;
import static org.apache.cassandra.fuzz.Stateful.stateful;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.cassandra.fuzz.Stateful.SimpleCommand;
import org.junit.jupiter.api.Test;

class SequenceGensTest {
    @Test
    void listUniqueProducesUniqueElementsAndIsPure() {
        Gen<List<Integer>> gen =
                Gens.lists(Gens.ints().between(0, 10).boxed()).unique().ofSize(5);

        qt().withExamples(50).withPure(true).forAll(gen).check(list -> {
            assertThat(list).hasSize(5);
            assertThat(new HashSet<>(list)).hasSize(5);
        });

        List<List<Integer>> run1 = new ArrayList<>();
        List<List<Integer>> run2 = new ArrayList<>();
        qt().withSeed(42L).withExamples(10).forAll(gen).check(run1::add);
        qt().withSeed(42L).withExamples(10).forAll(gen).check(run2::add);
        assertThat(run2).isEqualTo(run1);
    }

    @Test
    void listUniqueBestEffortReturnsAtMostDomainSizeWithoutThrowing() {
        Gen<List<Integer>> gen =
                Gens.lists(Gens.ints().between(0, 2).boxed()).uniqueBestEffort().ofSize(10);

        qt().withExamples(20).withPure(true).forAll(gen).check(list -> {
            assertThat(list.size()).isBetween(1, 3);
            assertThat(new HashSet<>(list)).hasSameSizeAs(list);
            assertThat(list).allSatisfy(v -> assertThat(v).isBetween(0, 2));
        });
    }

    @Test
    void arrayUniqueProducesUniqueElementsAndIsPure() {
        Gen<Integer[]> gen = Gens.arrays(
                        Integer.class, Gens.ints().between(0, 10).boxed())
                .unique()
                .ofSize(5);

        qt().withExamples(50).withPure(true).forAll(gen).check(array -> {
            assertThat(array).hasSize(5);
            assertThat(new HashSet<>(Arrays.asList(array))).hasSize(5);
        });

        List<Integer[]> run1 = new ArrayList<>();
        List<Integer[]> run2 = new ArrayList<>();
        qt().withSeed(99L).withExamples(10).forAll(gen).check(run1::add);
        qt().withSeed(99L).withExamples(10).forAll(gen).check(run2::add);
        assertThat(run2).usingRecursiveComparison().isEqualTo(run1);
    }

    @Test
    void arrayUniqueBestEffortReturnsTrimmedUniqueArrayWithoutThrowing() {
        Gen<String[]> gen = Gens.arrays(String.class, Gens.pick("a", "b", "c"))
                .uniqueBestEffort()
                .ofSize(10);

        qt().withExamples(20).withPure(true).forAll(gen).check(array -> {
            assertThat(array).isInstanceOf(String[].class);
            assertThat(array.length).isBetween(1, 3);
            assertThat(new HashSet<>(Arrays.asList(array))).hasSize(array.length);
            assertThat(array).allSatisfy(v -> assertThat(v).isIn("a", "b", "c"));
        });
    }

    @Test
    void intArrayUniqueIsPureAndReproducibleAcrossManyExamples() {
        Gen<int[]> gen = Gens.arrays(Gens.ints().between(0, 10)).unique().ofSize(5);

        qt().withExamples(50).withPure(true).forAll(gen).check(array -> {
            assertThat(array).hasSize(5);
            Set<Integer> seen = new HashSet<>();
            for (int value : array) {
                assertThat(seen.add(value)).isTrue();
                assertThat(value).isBetween(0, 10);
            }
        });

        List<int[]> run1 = new ArrayList<>();
        List<int[]> run2 = new ArrayList<>();
        qt().withSeed(1234L).withExamples(10).forAll(gen).check(run1::add);
        qt().withSeed(1234L).withExamples(10).forAll(gen).check(run2::add);
        assertThat(run2).usingRecursiveComparison().isEqualTo(run1);
    }

    @Test
    void longArrayUniqueIsPureAndReproducibleAcrossManyExamples() {
        Gen<long[]> gen = Gens.arrays(Gens.longs().between(0L, 10L)).unique().ofSize(5);

        qt().withExamples(50).withPure(true).forAll(gen).check(array -> {
            assertThat(array).hasSize(5);
            Set<Long> seen = new HashSet<>();
            for (long value : array) {
                assertThat(seen.add(value)).isTrue();
                assertThat(value).isBetween(0L, 10L);
            }
        });

        List<long[]> run1 = new ArrayList<>();
        List<long[]> run2 = new ArrayList<>();
        qt().withSeed(5678L).withExamples(10).forAll(gen).check(run1::add);
        qt().withSeed(5678L).withExamples(10).forAll(gen).check(run2::add);
        assertThat(run2).usingRecursiveComparison().isEqualTo(run1);
    }

    @Test
    void primitiveArraysUniqueBestEffortTruncatesToAvailableUniqueValues() {
        Gen<int[]> intGen =
                Gens.arrays(Gens.ints().between(0, 2)).uniqueBestEffort().ofSize(10);
        qt().withExamples(10).forAll(intGen).check(array -> {
            assertThat(array.length).isLessThanOrEqualTo(3);
            Set<Integer> seen = new HashSet<>();
            for (int v : array) assertThat(seen.add(v)).isTrue();
        });

        Gen<long[]> longGen =
                Gens.arrays(Gens.longs().between(0L, 2L)).uniqueBestEffort().ofSize(10);
        qt().withExamples(10).forAll(longGen).check(array -> {
            assertThat(array.length).isLessThanOrEqualTo(3);
            Set<Long> seen = new HashSet<>();
            for (long v : array) assertThat(seen.add(v)).isTrue();
        });
    }

    @Test
    void strictUniqueThrowsIllegalStateExceptionWhenDomainSmallerThanRequestedSize() {
        RandomSource rs = RandomSource.create(7L);

        Gen<List<Integer>> listGen =
                Gens.lists(Gens.ints().between(0, 2).boxed()).unique().ofSize(5);
        assertThatThrownBy(() -> listGen.next(rs)).isInstanceOf(IllegalStateException.class);

        Gen<Integer[]> arrayGen = Gens.arrays(
                        Integer.class, Gens.ints().between(0, 2).boxed())
                .unique()
                .ofSize(5);
        assertThatThrownBy(() -> arrayGen.next(rs)).isInstanceOf(IllegalStateException.class);

        Gen<int[]> intArrayGen = Gens.arrays(Gens.ints().between(0, 2)).unique().ofSize(5);
        assertThatThrownBy(() -> intArrayGen.next(rs)).isInstanceOf(IllegalStateException.class);

        Gen<long[]> longArrayGen =
                Gens.arrays(Gens.longs().between(0L, 2L)).unique().ofSize(5);
        assertThatThrownBy(() -> longArrayGen.next(rs)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void sequencesAcceptIntGenSize() {
        IntGen sizeGen = Gens.ints().between(2, 5);

        Gen<List<Integer>> listGen =
                Gens.lists(Gens.ints().between(0, 100).boxed()).unique().ofSize(sizeGen);
        qt().withExamples(30).withPure(true).forAll(listGen).check(list -> {
            assertThat(list.size()).isBetween(2, 5);
            assertThat(new HashSet<>(list)).hasSameSizeAs(list);
        });

        Gen<String[]> arrayGen = Gens.arrays(
                        String.class, Gens.strings().asciiVisible().ofLength(3))
                .ofSize(sizeGen);
        qt().withExamples(30).withPure(true).forAll(arrayGen).check(array -> {
            assertThat(array.length).isBetween(2, 5);
        });

        Gen<int[]> intArrayGen =
                Gens.arrays(Gens.ints().between(0, 100)).unique().ofSize(sizeGen);
        qt().withExamples(30).withPure(true).forAll(intArrayGen).check(array -> {
            assertThat(array.length).isBetween(2, 5);
            Set<Integer> seen = new HashSet<>();
            for (int v : array) assertThat(seen.add(v)).isTrue();
        });

        Gen<long[]> longArrayGen = Gens.arrays(Gens.longs().between(0L, 100L)).ofSize(sizeGen);
        qt().withExamples(30).withPure(true).forAll(longArrayGen).check(array -> {
            assertThat(array.length).isBetween(2, 5);
        });
    }

    @Test
    void statefulDynamicWeightsResetBetweenExamples() {
        AtomicInteger weightSamples = new AtomicInteger();
        int examples = 5;

        stateful()
                .withExamples(examples)
                .withSteps(5)
                .check(commands(() -> rs -> new AtomicInteger())
                        .unknownWeight(rs -> {
                            weightSamples.incrementAndGet();
                            return rs.nextInt(1, 10);
                        })
                        .add((rs, state) -> new SimpleCommand<>("inc", AtomicInteger::incrementAndGet))
                        .addIf(
                                state -> state.get() > 0,
                                (rs, state) -> new SimpleCommand<>("dec", AtomicInteger::decrementAndGet))
                        .build());

        // Each example has 2 unweighted commands (1 unconditional + 1 conditional), so weights must be sampled
        // once per example (2 * examples total) rather than only on the first example.
        assertThat(weightSamples.get()).isEqualTo(2 * examples);
    }
}
