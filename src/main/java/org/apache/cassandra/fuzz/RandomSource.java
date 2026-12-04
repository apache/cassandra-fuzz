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
import java.util.SequencedSet;
import java.util.Set;
import java.util.SortedSet;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

/**
 * Rich random source used throughout {@code cassandra-fuzz}.
 * <p>
 * Mirrors the core methods of {@link RandomGenerator} while adding property-testing helpers
 * ({@link #fork()}, {@link #decide(double)}, {@link #pick(List)}, {@link #pickInt(int, int, int...)},
 * biased distributions, etc.). Use {@link #asJdkRandom()} to interoperate with JDK APIs expecting
 * a {@link RandomGenerator}, and {@link #wrap(RandomGenerator)} to adapt any JDK {@link RandomGenerator}.
 */
public interface RandomSource {
    static RandomSource create(long seed) {
        return WrappedRandomSource.create(seed);
    }

    static RandomSource wrap(RandomGenerator delegate) {
        Objects.requireNonNull(delegate, "delegate");
        return new WrappedRandomSource(delegate);
    }

    static long nextSeed() {
        return WrappedRandomSource.nextSeed();
    }

    /**
     * Returns a {@link RandomGenerator} backed by this random source for interop with JDK APIs.
     */
    RandomGenerator asJdkRandom();

    /**
     * Creates an independent child {@link RandomSource}. Uses {@link RandomGenerator.SplittableGenerator#split()}
     * when supported by the underlying generator, otherwise seeds a new generator from {@link #nextLong()}.
     */
    default RandomSource fork() {
        RandomGenerator jdk = asJdkRandom();
        if (jdk instanceof RandomGenerator.SplittableGenerator splittable) {
            return wrap(splittable.split());
        }
        return create(nextLong());
    }

    void nextBytes(byte[] bytes);

    boolean nextBoolean();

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
     * Returns true with a probability of {@code chance}. Logically equivalent to {@code nextFloat() < chance}.
     */
    default boolean decide(float chance) {
        return nextFloat() < chance;
    }

    /**
     * Returns true with a probability of {@code chance}. Logically equivalent to {@code nextDouble() < chance}.
     */
    default boolean decide(double chance) {
        return nextDouble() < chance;
    }

    int nextInt();

    int nextInt(int bound);

    int nextInt(int origin, int bound);

    default int nextBiasedInt(int minInclusive, int median, int maxExclusive) {
        WrappedRandomSource.checkBiasedUniform(minInclusive, median, maxExclusive);

        int range = Math.max(maxExclusive - median, median - minInclusive) * 2;
        int next = nextInt(range) - range / 2;
        next += median;
        return next >= median
                ? next < maxExclusive ? next : nextInt(median, maxExclusive)
                : next >= minInclusive ? next : minInclusive == median ? median : nextInt(minInclusive, median);
    }

    default IntSupplier uniformInts(int minInclusive, int maxExclusive) {
        return () -> nextInt(minInclusive, maxExclusive);
    }

    default IntSupplier biasedUniformInts(int minInclusive, int median, int maxExclusive) {
        WrappedRandomSource.checkBiasedUniform(minInclusive, median, maxExclusive);
        return () -> nextBiasedInt(minInclusive, median, maxExclusive);
    }

    long nextLong();

    long nextLong(long bound);

    long nextLong(long origin, long bound);

    default long nextBiasedLong(long minInclusive, long median, long maxExclusive) {
        WrappedRandomSource.checkBiasedUniform(minInclusive, median, maxExclusive);

        long range = Math.max(maxExclusive - median, median - minInclusive) * 2;
        long next = nextLong(range) - range / 2;
        next += median;
        return next >= median
                ? next < maxExclusive ? next : nextLong(median, maxExclusive)
                : next >= minInclusive ? next : minInclusive == median ? median : nextLong(minInclusive, median);
    }

    default LongSupplier uniformLongs(long minInclusive, long maxExclusive) {
        return () -> nextLong(minInclusive, maxExclusive);
    }

    default LongSupplier biasedUniformLongs(long minInclusive, long median, long maxExclusive) {
        WrappedRandomSource.checkBiasedUniform(minInclusive, median, maxExclusive);
        return () -> nextBiasedLong(minInclusive, median, maxExclusive);
    }

    float nextFloat();

    float nextFloat(float bound);

    float nextFloat(float origin, float bound);

    double nextDouble();

    double nextDouble(double bound);

    double nextDouble(double origin, double bound);

    double nextGaussian();

    double nextGaussian(double mean, double stddev);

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
        return array[nextInt(array.length)];
    }

    default <T> T pick(List<T> values) {
        return pick(values, 0, values.size());
    }

    default <T> T pick(List<T> values, int offset, int length) {
        Objects.checkFromIndexSize(offset, length, values.size());
        if (length == 1) return values.get(offset);
        return values.get(nextInt(offset, offset + length));
    }

    default float[] randomWeights(int length) {
        float[] weights = new float[length - 1];
        float sum = 0;
        for (int i = 0; i < weights.length; ++i) {
            weights[i] = sum += nextFloat();
        }
        sum += nextFloat();
        for (int i = 0; i < weights.length; ++i) {
            weights[i] /= sum;
        }
        return weights;
    }
}
