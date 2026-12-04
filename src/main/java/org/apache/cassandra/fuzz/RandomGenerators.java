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

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.random.RandomGenerator;
import java.util.random.RandomGeneratorFactory;
import java.util.stream.DoubleStream;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

public final class RandomGenerators {
    private static final RandomGeneratorFactory<RandomGenerator> DEFAULT_FACTORY =
            RandomGeneratorFactory.of("L64X128MixRandom");

    private static final AtomicLong SEED_UNIQUIFIER = new AtomicLong(8682522807148012L);

    private RandomGenerators() {}

    public static RandomGeneratorPlus create(long seed) {
        return wrap(DEFAULT_FACTORY.create(seed));
    }

    public static RandomGeneratorPlus wrap(RandomGenerator delegate) {
        Objects.requireNonNull(delegate, "delegate");
        if (delegate instanceof RandomGeneratorPlus plus) {
            return plus;
        }
        return new DelegatingRandomGeneratorPlus(delegate);
    }

    public static long nextSeed() {
        return seedUniquifier() ^ System.nanoTime();
    }

    private static long seedUniquifier() {
        // L'Ecuyer, "Tables of Linear Congruential Generators of
        // Different Sizes and Good Lattice Structure", 1999
        for (; ; ) {
            long current = SEED_UNIQUIFIER.get();
            long next = current * 1181783497276652981L;
            if (SEED_UNIQUIFIER.compareAndSet(current, next)) {
                return next;
            }
        }
    }

    public static boolean decide(RandomGenerator rs, float chance) {
        return rs.nextFloat() < chance;
    }

    public static boolean decide(RandomGenerator rs, double chance) {
        return rs.nextDouble() < chance;
    }

    public static int nextBiasedInt(RandomGenerator rs, int minInclusive, int median, int maxExclusive) {
        checkBiasedUniform(minInclusive, median, maxExclusive);

        int range = Math.max(maxExclusive - median, median - minInclusive) * 2;
        int next = rs.nextInt(range) - range / 2;
        next += median;
        return next >= median
                ? next < maxExclusive ? next : rs.nextInt(median, maxExclusive)
                : next >= minInclusive ? next : minInclusive == median ? median : rs.nextInt(minInclusive, median);
    }

    public static long nextBiasedLong(RandomGenerator rs, long minInclusive, long median, long maxExclusive) {
        checkBiasedUniform(minInclusive, median, maxExclusive);

        long range = Math.max(maxExclusive - median, median - minInclusive) * 2;
        long next = rs.nextLong(range) - range / 2;
        next += median;
        return next >= median
                ? next < maxExclusive ? next : rs.nextLong(median, maxExclusive)
                : next >= minInclusive ? next : minInclusive == median ? median : rs.nextLong(minInclusive, median);
    }

    static void checkBiasedUniform(long minInclusive, long median, long maxExclusive) {
        if (minInclusive > median) {
            throw new IllegalArgumentException(
                    String.format("Min (%s) should be equal to or less than median (%d).", minInclusive, median));
        }
        if (median >= maxExclusive) {
            throw new IllegalArgumentException(
                    String.format("Median (%s) should be less than max (%d).", median, maxExclusive));
        }
    }

    public static <T> T pick(RandomGenerator rs, T[] array) {
        return array[rs.nextInt(array.length)];
    }

    public static <T> T pick(RandomGenerator rs, List<T> values) {
        return pick(rs, values, 0, values.size());
    }

    public static <T> T pick(RandomGenerator rs, List<T> values, int offset, int length) {
        Objects.checkFromIndexSize(offset, length, values.size());
        if (length == 1) {
            return values.get(offset);
        }
        return values.get(rs.nextInt(offset, offset + length));
    }

    public static float[] randomWeights(RandomGenerator rs, int length) {
        float[] weights = new float[length - 1];
        float sum = 0;
        for (int i = 0; i < weights.length; ++i) {
            weights[i] = sum += rs.nextFloat();
        }
        sum += rs.nextFloat();
        for (int i = 0; i < weights.length; ++i) {
            weights[i] /= sum;
        }
        return weights;
    }

    private static final class DelegatingRandomGeneratorPlus implements RandomGeneratorPlus {
        private final RandomGenerator delegate;

        private DelegatingRandomGeneratorPlus(RandomGenerator delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean isDeprecated() {
            return delegate.isDeprecated();
        }

        @Override
        public DoubleStream doubles() {
            return delegate.doubles();
        }

        @Override
        public DoubleStream doubles(double randomNumberOrigin, double randomNumberBound) {
            return delegate.doubles(randomNumberOrigin, randomNumberBound);
        }

        @Override
        public DoubleStream doubles(long streamSize) {
            return delegate.doubles(streamSize);
        }

        @Override
        public DoubleStream doubles(long streamSize, double randomNumberOrigin, double randomNumberBound) {
            return delegate.doubles(streamSize, randomNumberOrigin, randomNumberBound);
        }

        @Override
        public IntStream ints() {
            return delegate.ints();
        }

        @Override
        public IntStream ints(int randomNumberOrigin, int randomNumberBound) {
            return delegate.ints(randomNumberOrigin, randomNumberBound);
        }

        @Override
        public IntStream ints(long streamSize) {
            return delegate.ints(streamSize);
        }

        @Override
        public IntStream ints(long streamSize, int randomNumberOrigin, int randomNumberBound) {
            return delegate.ints(streamSize, randomNumberOrigin, randomNumberBound);
        }

        @Override
        public LongStream longs() {
            return delegate.longs();
        }

        @Override
        public LongStream longs(long randomNumberOrigin, long randomNumberBound) {
            return delegate.longs(randomNumberOrigin, randomNumberBound);
        }

        @Override
        public LongStream longs(long streamSize) {
            return delegate.longs(streamSize);
        }

        @Override
        public LongStream longs(long streamSize, long randomNumberOrigin, long randomNumberBound) {
            return delegate.longs(streamSize, randomNumberOrigin, randomNumberBound);
        }

        @Override
        public boolean nextBoolean() {
            return delegate.nextBoolean();
        }

        @Override
        public void nextBytes(byte[] bytes) {
            delegate.nextBytes(bytes);
        }

        @Override
        public float nextFloat() {
            return delegate.nextFloat();
        }

        @Override
        public float nextFloat(float bound) {
            return delegate.nextFloat(bound);
        }

        @Override
        public float nextFloat(float origin, float bound) {
            return delegate.nextFloat(origin, bound);
        }

        @Override
        public double nextDouble() {
            return delegate.nextDouble();
        }

        @Override
        public double nextDouble(double bound) {
            return delegate.nextDouble(bound);
        }

        @Override
        public double nextDouble(double origin, double bound) {
            return delegate.nextDouble(origin, bound);
        }

        @Override
        public int nextInt() {
            return delegate.nextInt();
        }

        @Override
        public int nextInt(int bound) {
            return delegate.nextInt(bound);
        }

        @Override
        public int nextInt(int origin, int bound) {
            return delegate.nextInt(origin, bound);
        }

        @Override
        public long nextLong() {
            return delegate.nextLong();
        }

        @Override
        public long nextLong(long bound) {
            return delegate.nextLong(bound);
        }

        @Override
        public long nextLong(long origin, long bound) {
            return delegate.nextLong(origin, bound);
        }

        @Override
        public double nextGaussian() {
            return delegate.nextGaussian();
        }

        @Override
        public double nextGaussian(double mean, double stddev) {
            return delegate.nextGaussian(mean, stddev);
        }

        @Override
        public double nextExponential() {
            return delegate.nextExponential();
        }
    }
}
