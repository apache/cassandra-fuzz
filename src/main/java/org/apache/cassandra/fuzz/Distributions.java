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
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.SortedMap;

/**
 * Package-private discrete weighted, Zipfian, random-weight, and mixed-distribution index samplers.
 */
final class Distributions {
    private static final int SMALL_RANGE_THRESHOLD = 200;
    private static final int DEFAULT_BUCKETS = 10;

    private Distributions() {}

    static double[] uniformCumulativeWeights(int size) {
        if (size <= 0) {
            throw new IllegalArgumentException("size must be positive; got " + size);
        }
        double[] cumulative = new double[size];
        for (int i = 0; i < size - 1; i++) {
            cumulative[i] = (double) (i + 1) / size;
        }
        cumulative[size - 1] = 1.0;
        return cumulative;
    }

    static double[] cumulativeWeights(float[] proportionalWeights) {
        Objects.requireNonNull(proportionalWeights, "proportionalWeights");
        if (proportionalWeights.length == 0) {
            throw new IllegalArgumentException("proportionalWeights must not be empty");
        }
        double[] cumulative = new double[proportionalWeights.length];
        double sum = 0.0;
        for (int i = 0; i < proportionalWeights.length; i++) {
            float w = proportionalWeights[i];
            if (w < 0f || Float.isNaN(w) || Float.isInfinite(w)) {
                throw new IllegalArgumentException("Weight must be finite and non-negative; got " + w);
            }
            sum += w;
            cumulative[i] = sum;
        }
        return normalizeCumulative(cumulative, sum);
    }

    static double[] cumulativeWeights(double[] proportionalWeights) {
        Objects.requireNonNull(proportionalWeights, "proportionalWeights");
        if (proportionalWeights.length == 0) {
            throw new IllegalArgumentException("proportionalWeights must not be empty");
        }
        double[] cumulative = new double[proportionalWeights.length];
        double sum = 0.0;
        for (int i = 0; i < proportionalWeights.length; i++) {
            double w = proportionalWeights[i];
            if (w < 0.0 || Double.isNaN(w) || Double.isInfinite(w)) {
                throw new IllegalArgumentException("Weight must be finite and non-negative; got " + w);
            }
            sum += w;
            cumulative[i] = sum;
        }
        return normalizeCumulative(cumulative, sum);
    }

    static double[] randomCumulativeWeights(RandomSource rs, int size) {
        Objects.requireNonNull(rs, "rs");
        if (size <= 0) {
            throw new IllegalArgumentException("size must be positive; got " + size);
        }
        double[] cumulative = new double[size];
        double sum = 0.0;
        for (int i = 0; i < size; i++) {
            sum += Math.nextUp(rs.nextFloat());
            cumulative[i] = sum;
        }
        return normalizeCumulative(cumulative, sum);
    }

    static double[] randomCumulativeWeights(RandomSource rs, float[] bias) {
        Objects.requireNonNull(rs, "rs");
        Objects.requireNonNull(bias, "bias");
        if (bias.length == 0) {
            throw new IllegalArgumentException("bias must not be empty");
        }
        double[] cumulative = new double[bias.length];
        double sum = 0.0;
        for (int i = 0; i < bias.length; i++) {
            float b = bias[i];
            if (b < 0f || Float.isNaN(b) || Float.isInfinite(b)) {
                throw new IllegalArgumentException("Bias must be finite and non-negative; got " + b);
            }
            sum += (double) Math.nextUp(rs.nextFloat()) * b;
            cumulative[i] = sum;
        }
        return normalizeCumulative(cumulative, sum);
    }

    static double[] withoutIndex(double[] cumulative, int removeIndex) {
        int nextLen = cumulative.length - 1;
        double[] nextWeights = new double[nextLen];
        int dst = 0;
        for (int i = 0; i < cumulative.length; i++) {
            if (i == removeIndex) continue;
            double prev = i == 0 ? 0.0 : cumulative[i - 1];
            nextWeights[dst++] = Math.max(0.0, cumulative[i] - prev);
        }
        return cumulativeWeights(nextWeights);
    }

    /**
     * Samples an index in {@code [0, cumulative.length)} using upper-bound binary search so
     * zero-weight entries (duplicate cumulative thresholds) are never selected.
     */
    static int sampleIndex(RandomSource rs, double[] cumulative) {
        if (cumulative.length == 1) return 0;
        double sample = rs.nextDouble();
        int lo = 0;
        int hi = cumulative.length - 1;
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (cumulative[mid] <= sample) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    static double[] zipfCumulativeWeights(int size) {
        return zipfCumulativeWeights(size, false);
    }

    static double[] zipfCumulativeWeights(int size, boolean reversed) {
        if (size <= 0) {
            throw new IllegalArgumentException("size must be positive; got " + size);
        }
        double[] cumulative = new double[size];
        double sum = 0.0;
        for (int i = 0; i < size; i++) {
            sum += reversed ? 1.0 / (size - i) : 1.0 / (i + 1);
            cumulative[i] = sum;
        }
        return normalizeCumulative(cumulative, sum);
    }

    static double[] medianBiasedCumulativeWeights(int size, int median) {
        if (size <= 0) {
            throw new IllegalArgumentException("size must be positive; got " + size);
        }
        if (median < 0 || median >= size) {
            throw new IllegalArgumentException("median (" + median + ") must be in [0, " + size + ")");
        }
        if (size == 1) {
            return new double[] {1.0};
        }
        double[] cumulative = new double[size];
        double sum = 0.0;
        if (median == 0) {
            double tail = 0.5 / size;
            sum += 0.5 + tail;
            cumulative[0] = sum;
            for (int i = 1; i < size; i++) {
                sum += tail;
                cumulative[i] = sum;
            }
        } else {
            double low = 0.5 / median;
            double high = 0.5 / (size - median);
            for (int i = 0; i < median; i++) {
                sum += low;
                cumulative[i] = sum;
            }
            for (int i = median; i < size; i++) {
                sum += high;
                cumulative[i] = sum;
            }
        }
        return normalizeCumulative(cumulative, sum);
    }

    static double[] mixedCumulativeWeights(RandomSource rs, int size) {
        if (size <= 0) {
            throw new IllegalArgumentException("size must be positive; got " + size);
        }
        if (size == 1) {
            return new double[] {1.0};
        }
        return switch (rs.nextInt(0, 4)) {
            case 0 -> uniformCumulativeWeights(size);
            case 1 -> medianBiasedCumulativeWeights(size, rs.nextInt(0, size));
            case 2 -> zipfCumulativeWeights(size, rs.nextBoolean());
            case 3 -> randomCumulativeWeights(rs, size);
            default -> throw new AssertionError();
        };
    }

    static IntGen zipfIndex(int size) {
        return zipfIndex(size, false);
    }

    static IntGen zipfIndex(int size, boolean reversed) {
        if (size <= 0) {
            throw new IllegalArgumentException("size must be positive; got " + size);
        }
        if (size == 1) return ignore -> 0;
        double[] cumulative = zipfCumulativeWeights(size);
        if (reversed) {
            int last = size - 1;
            return rs -> last - sampleIndex(rs, cumulative);
        }
        return rs -> sampleIndex(rs, cumulative);
    }

    static <T> Gen<T> weightedPick(Map<T, Integer> values) {
        if (values == null || values.isEmpty()) {
            throw new IllegalArgumentException("values is empty");
        }
        checkIterationSafe("pick(Map)", values);
        List<T> items = new ArrayList<>(values.size());
        double[] cumulative = new double[values.size()];
        double sum = 0.0;
        int i = 0;
        for (Map.Entry<T, Integer> entry : values.entrySet()) {
            Integer weight = entry.getValue();
            if (weight == null || weight < 0) {
                throw new IllegalArgumentException("Weight must be non-null and non-negative; got " + weight);
            }
            items.add(entry.getKey());
            sum += weight;
            cumulative[i++] = sum;
        }
        if (sum <= 0.0) {
            throw new IllegalArgumentException("Total weight must be positive");
        }
        if (items.size() == 1) {
            return Gens.constant(items.get(0));
        }
        normalizeCumulative(cumulative, sum);
        return rs -> items.get(sampleIndex(rs, cumulative));
    }

    static Gen<IntGen> mixedIndex(int size) {
        if (size <= 0) {
            throw new IllegalArgumentException("size must be positive; got " + size);
        }
        if (size == 1) return ignore -> r -> 0;
        return rs -> switch (rs.nextInt(0, 4)) {
            case 0 -> r -> r.nextInt(0, size);
            case 1 -> {
                int median = rs.nextInt(0, size);
                yield r -> r.nextBiasedInt(0, median, size);
            }
            case 2 -> zipfIndex(size, rs.nextBoolean());
            case 3 -> {
                double[] weights = randomCumulativeWeights(rs, size);
                yield r -> sampleIndex(r, weights);
            }
            default -> throw new AssertionError();
        };
    }

    static Gen<IntGen> mixedRange(int minInclusive, int maxExclusive, int numBuckets) {
        if (minInclusive >= maxExclusive) {
            throw new IllegalArgumentException(
                    "Expected minInclusive < maxExclusive; got [" + minInclusive + ", " + maxExclusive + ")");
        }
        long domainSize = (long) maxExclusive - (long) minInclusive;
        if (numBuckets <= 0 || numBuckets > domainSize) {
            throw new IllegalArgumentException(
                    "Num buckets must be between 1 and " + domainSize + "; given " + numBuckets);
        }
        int[] bucketStarts = buildIntBuckets(minInclusive, domainSize, numBuckets);
        Gen<IntGen> indexDistro = mixedIndex(numBuckets);
        return rs -> {
            IntGen indexGen = indexDistro.next(rs);
            return switch (rs.nextInt(0, 2)) {
                case 0 -> r -> sampleIntBucket(r, bucketStarts, maxExclusive, indexGen.nextInt(r));
                case 1 -> {
                    int[] medians = new int[bucketStarts.length];
                    for (int i = 0; i < medians.length; i++) {
                        int start = bucketStarts[i];
                        int end = i == bucketStarts.length - 1 ? maxExclusive : bucketStarts[i + 1];
                        medians[i] = rs.nextInt(start, end);
                    }
                    yield r -> {
                        int idx = indexGen.nextInt(r);
                        int start = bucketStarts[idx];
                        int end = idx == bucketStarts.length - 1 ? maxExclusive : bucketStarts[idx + 1];
                        return r.nextBiasedInt(start, medians[idx], end);
                    };
                }
                default -> throw new AssertionError();
            };
        };
    }

    static Gen<IntGen> mixedRange(int minInclusive, int maxExclusive) {
        if (minInclusive >= maxExclusive) {
            throw new IllegalArgumentException(
                    "Expected minInclusive < maxExclusive; got [" + minInclusive + ", " + maxExclusive + ")");
        }
        long domainSize = (long) maxExclusive - (long) minInclusive;
        if (domainSize == 1) return ignore -> r -> minInclusive;
        if (domainSize <= SMALL_RANGE_THRESHOLD) {
            Gen<IntGen> indexDistro = mixedIndex((int) domainSize);
            return rs -> {
                IntGen indexGen = indexDistro.next(rs);
                return r -> minInclusive + indexGen.nextInt(r);
            };
        }
        int[] bucketStarts = buildIntBuckets(minInclusive, domainSize, DEFAULT_BUCKETS);
        return rs -> switch (rs.nextInt(0, 4)) {
            case 0 -> r -> r.nextInt(minInclusive, maxExclusive);
            case 1 -> {
                int median = rs.nextInt(minInclusive, maxExclusive);
                yield r -> r.nextBiasedInt(minInclusive, median, maxExclusive);
            }
            case 2 -> {
                IntGen bucketIdx = zipfIndex(bucketStarts.length, rs.nextBoolean());
                yield r -> sampleIntBucket(r, bucketStarts, maxExclusive, bucketIdx.nextInt(r));
            }
            case 3 -> {
                double[] weights = randomCumulativeWeights(rs, bucketStarts.length);
                yield r -> sampleIntBucket(r, bucketStarts, maxExclusive, sampleIndex(r, weights));
            }
            default -> throw new AssertionError();
        };
    }

    static Gen<LongGen> mixedRange(long minInclusive, long maxExclusive) {
        if (minInclusive >= maxExclusive) {
            throw new IllegalArgumentException(
                    "Expected minInclusive < maxExclusive; got [" + minInclusive + ", " + maxExclusive + ")");
        }
        long domainSize = maxExclusive - minInclusive;
        if (domainSize < 0) {
            throw new IllegalArgumentException("Range is too large; min=" + minInclusive + ", max=" + maxExclusive);
        }
        if (domainSize == 1) return ignore -> r -> minInclusive;
        if (domainSize <= SMALL_RANGE_THRESHOLD) {
            Gen<IntGen> indexDistro = mixedIndex((int) domainSize);
            return rs -> {
                IntGen indexGen = indexDistro.next(rs);
                return r -> minInclusive + indexGen.nextInt(r);
            };
        }
        long[] bucketStarts = buildLongBuckets(minInclusive, domainSize, DEFAULT_BUCKETS);
        return rs -> switch (rs.nextInt(0, 4)) {
            case 0 -> r -> r.nextLong(minInclusive, maxExclusive);
            case 1 -> {
                long median = rs.nextLong(minInclusive, maxExclusive);
                yield r -> r.nextBiasedLong(minInclusive, median, maxExclusive);
            }
            case 2 -> {
                IntGen bucketIdx = zipfIndex(bucketStarts.length, rs.nextBoolean());
                yield r -> sampleLongBucket(r, bucketStarts, maxExclusive, bucketIdx.nextInt(r));
            }
            case 3 -> {
                double[] weights = randomCumulativeWeights(rs, bucketStarts.length);
                yield r -> sampleLongBucket(r, bucketStarts, maxExclusive, sampleIndex(r, weights));
            }
            default -> throw new AssertionError();
        };
    }

    private static double[] normalizeCumulative(double[] cumulative, double sum) {
        if (sum <= 0.0 || Double.isNaN(sum) || Double.isInfinite(sum)) {
            throw new IllegalArgumentException("Total weight must be finite and positive; got " + sum);
        }
        for (int i = 0; i < cumulative.length - 1; i++) {
            cumulative[i] /= sum;
        }
        cumulative[cumulative.length - 1] = 1.0;
        return cumulative;
    }

    private static int[] buildIntBuckets(int minInclusive, long domainSize, int numBuckets) {
        int[] starts = new int[numBuckets];
        long delta = domainSize / numBuckets;
        for (int i = 0; i < numBuckets; i++) {
            starts[i] = (int) (minInclusive + i * delta);
        }
        return starts;
    }

    private static long[] buildLongBuckets(long minInclusive, long domainSize, int numBuckets) {
        long[] starts = new long[numBuckets];
        long delta = domainSize / numBuckets;
        for (int i = 0; i < numBuckets; i++) {
            starts[i] = minInclusive + i * delta;
        }
        return starts;
    }

    private static int sampleIntBucket(RandomSource r, int[] bucketStarts, int maxExclusive, int idx) {
        int start = bucketStarts[idx];
        int end = idx == bucketStarts.length - 1 ? maxExclusive : bucketStarts[idx + 1];
        return r.nextInt(start, end);
    }

    private static long sampleLongBucket(RandomSource r, long[] bucketStarts, long maxExclusive, int idx) {
        long start = bucketStarts[idx];
        long end = idx == bucketStarts.length - 1 ? maxExclusive : bucketStarts[idx + 1];
        return r.nextLong(start, end);
    }

    private static void checkIterationSafe(String name, Map<?, ?> values) {
        if (!(values instanceof EnumMap || values instanceof LinkedHashMap || values instanceof SortedMap)) {
            throw new IllegalArgumentException(
                    name + " requires a map with deterministic iteration; given " + values.getClass());
        }
    }
}
