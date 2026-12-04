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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.SequencedSet;
import java.util.Set;
import java.util.SortedSet;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

/**
 * Extension of {@link RandomGenerator} that adds convenience helpers for property-based testing
 * (such as {@link #fork()}, {@link #decide(double)}, biased distributions, and collection picking).
 * <p>
 * Because this interface extends {@link RandomGenerator}, instances can be passed directly to
 * {@link Gen}, {@link IntGen}, {@link LongGen}, and any standard JDK API accepting a {@link RandomGenerator}.
 */
public interface RandomGeneratorPlus extends RandomGenerator {
    /**
     * Creates an independent child {@link RandomGeneratorPlus} seeded from this generator.
     */
    default RandomGeneratorPlus fork() {
        return RandomGenerators.create(nextLong());
    }

    default BooleanSupplier uniformBools() {
        return this::nextBoolean;
    }

    default BooleanSupplier biasedUniformBools(float chance) {
        return () -> decide(chance);
    }

    default Supplier<BooleanSupplier> biasedUniformBoolsSupplier(float minChance) {
        return () -> {
            float chance = minChance + (1 - minChance) * nextFloat();
            return () -> decide(chance);
        };
    }

    /**
     * Returns true with a probability of {@code chance}. This is logically the same as
     * {@code nextFloat() < chance}.
     *
     * @param chance cumulative probability in range [0..1]
     */
    default boolean decide(float chance) {
        return RandomGenerators.decide(this, chance);
    }

    /**
     * Returns true with a probability of {@code chance}. This is logically the same as
     * {@code nextDouble() < chance}.
     *
     * @param chance cumulative probability in range [0..1]
     */
    default boolean decide(double chance) {
        return RandomGenerators.decide(this, chance);
    }

    default int nextBiasedInt(int minInclusive, int median, int maxExclusive) {
        return RandomGenerators.nextBiasedInt(this, minInclusive, median, maxExclusive);
    }

    default IntSupplier uniformInts(int minInclusive, int maxExclusive) {
        return () -> nextInt(minInclusive, maxExclusive);
    }

    default IntSupplier biasedUniformInts(int minInclusive, int median, int maxExclusive) {
        RandomGenerators.checkBiasedUniform(minInclusive, median, maxExclusive);
        return () -> nextBiasedInt(minInclusive, median, maxExclusive);
    }

    default long nextBiasedLong(long minInclusive, long median, long maxExclusive) {
        return RandomGenerators.nextBiasedLong(this, minInclusive, median, maxExclusive);
    }

    default LongSupplier uniformLongs(long minInclusive, long maxExclusive) {
        return () -> nextLong(minInclusive, maxExclusive);
    }

    default LongSupplier biasedUniformLongs(long minInclusive, long median, long maxExclusive) {
        RandomGenerators.checkBiasedUniform(minInclusive, median, maxExclusive);
        return () -> nextBiasedLong(minInclusive, median, maxExclusive);
    }

    default int pickInt(int first, int second, int... rest) {
        int offset = nextInt(0, rest.length + 2);
        return switch (offset) {
            case 0 -> first;
            case 1 -> second;
            default -> rest[offset - 2];
        };
    }

    default int pickInt(int[] array) {
        return pickInt(array, 0, array.length);
    }

    default int pickInt(int[] array, int offset, int length) {
        Objects.checkFromIndexSize(offset, length, array.length);
        if (length == 1) return array[offset];
        return array[nextInt(offset, offset + length)];
    }

    default long pickLong(long first, long second, long... rest) {
        int offset = nextInt(0, rest.length + 2);
        return switch (offset) {
            case 0 -> first;
            case 1 -> second;
            default -> rest[offset - 2];
        };
    }

    default long pickLong(long[] array) {
        return pickLong(array, 0, array.length);
    }

    default long pickLong(long[] array, int offset, int length) {
        Objects.checkFromIndexSize(offset, length, array.length);
        if (length == 1) return array[offset];
        return array[nextInt(offset, offset + length)];
    }

    default <T> T pickOrderedSet(SequencedSet<T> set) {
        if (set.isEmpty()) throw new IllegalStateException("can not pick from an empty collection");
        if (set.size() == 1) return set.getFirst();
        int offset = nextInt(0, set.size());
        Iterator<T> it = set.iterator();
        for (int i = 0; i < offset; i++) it.next();
        return it.next();
    }

    default <T extends Enum<T>> T pickOrderedSet(EnumSet<T> set) {
        if (set.isEmpty()) throw new IllegalStateException("can not pick from an empty collection");
        Iterator<T> it = set.iterator();
        if (set.size() == 1) return it.next();
        int offset = nextInt(0, set.size());
        for (int i = 0; i < offset; i++) it.next();
        return it.next();
    }

    default <T extends Comparable<? super T>> T pickUnorderedSet(Set<T> set) {
        if (set.isEmpty()) throw new IllegalStateException("can not pick from an empty collection");
        if (set.size() == 1) return set.iterator().next();
        if (set instanceof SortedSet<T> sorted) return pickOrderedSet(sorted);
        List<T> values = new ArrayList<>(set);
        // Non-ordered sets may have different iteration order on different environments, which would make a seed
        // produce different histories. Sort first to keep selection deterministic.
        values.sort(Comparator.naturalOrder());
        return pick(values);
    }

    @SuppressWarnings("unchecked")
    default <T> T pick(T first, T second, T... rest) {
        int offset = nextInt(0, rest.length + 2);
        return switch (offset) {
            case 0 -> first;
            case 1 -> second;
            default -> rest[offset - 2];
        };
    }

    default <T> T pick(T[] array) {
        return RandomGenerators.pick(this, array);
    }

    default <T> T pick(List<T> values) {
        return RandomGenerators.pick(this, values);
    }

    default <T> T pick(List<T> values, int offset, int length) {
        return RandomGenerators.pick(this, values, offset, length);
    }

    default float[] randomWeights(int length) {
        return RandomGenerators.randomWeights(this, length);
    }

    default Random asJdkRandom() {
        return Random.from(this);
    }
}
