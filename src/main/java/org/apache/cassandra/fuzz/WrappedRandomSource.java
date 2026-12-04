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

import java.util.concurrent.atomic.AtomicLong;
import java.util.random.RandomGenerator;
import java.util.random.RandomGeneratorFactory;

final class WrappedRandomSource implements RandomSource {
    private static final RandomGeneratorFactory<RandomGenerator> FACTORY =
            RandomGeneratorFactory.of("L64X128MixRandom");

    private static final AtomicLong SEED_UNIQUIFIER = new AtomicLong(8682522807148012L);

    private final RandomGenerator delegate;

    WrappedRandomSource(RandomGenerator delegate) {
        this.delegate = delegate;
    }

    static RandomSource create(long seed) {
        return new WrappedRandomSource(FACTORY.create(seed));
    }

    static long nextSeed() {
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

    @Override
    public RandomGenerator asJdkRandom() {
        return delegate;
    }

    @Override
    public void nextBytes(byte[] bytes) {
        delegate.nextBytes(bytes);
    }

    @Override
    public boolean nextBoolean() {
        return delegate.nextBoolean();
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
    public double nextGaussian() {
        return delegate.nextGaussian();
    }

    @Override
    public double nextGaussian(double mean, double stddev) {
        return delegate.nextGaussian(mean, stddev);
    }
}
