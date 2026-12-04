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

/**
 * Stateful bounded random-walk {@link LongGen} over {@code [min, max]}.
 * <p>
 * On construction, picks an initial value in {@code [min, max]} and a random step scale
 * ({@code range/32}, {@code range/256}, {@code range/2048}, or {@code range/16384}), then
 * drifts incrementally on each call while staying clamped to {@code [min, max]}.
 */
final class RandomWalkRange implements LongGen {
    private final long min;
    private final long max;
    private final long maxStepSize;
    private long cur;

    RandomWalkRange(RandomSource random, long min, long max) {
        if (min > max) {
            throw new IllegalArgumentException("min (" + min + ") must be <= max (" + max + ")");
        }
        this.min = min;
        this.max = max;
        this.maxStepSize = maxStepSize(random, min, max);
        this.cur = min == max ? min : random.nextLong(min, max + 1);
    }

    private static long maxStepSize(RandomSource random, long min, long max) {
        long range = max - min;
        if (range == 0) return 0;
        return Math.max(1, (long) (stepSize(random) * range));
    }

    private static double stepSize(RandomSource random) {
        return switch (random.nextInt(4)) {
            case 0 -> 1.0 / 32;
            case 1 -> 1.0 / 256;
            case 2 -> 1.0 / 2048;
            case 3 -> 1.0 / 16384;
            default -> throw new AssertionError();
        };
    }

    @Override
    public long nextLong(RandomSource random) {
        long result = cur;
        if (maxStepSize > 0) {
            long step = random.nextLong(-maxStepSize, maxStepSize + 1);
            cur = Math.clamp(cur + step, min, max);
        }
        return result;
    }
}
