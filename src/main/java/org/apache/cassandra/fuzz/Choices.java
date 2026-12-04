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

import java.util.Arrays;
import java.util.Objects;

/**
 * Immutable weighted categorical distribution over a fixed set of options, using cumulative
 * probabilities and binary search for {@code O(log n)} selection.
 * <p>
 * Supports uniform, explicit proportional weights, random weights (with optional per-option bias),
 * and dynamic removal with automatic weight renormalization via {@link #without(Object)}.
 *
 * @param <T> the option type
 */
public final class Choices<T> implements Gen<T> {
    private final T[] options;
    private final float[] cumulativeProbabilities;

    private Choices(T[] options, float[] cumulativeProbabilities) {
        this.options = options;
        this.cumulativeProbabilities = cumulativeProbabilities;
    }

    @SafeVarargs
    public static <T> Choices<T> uniform(T... options) {
        Objects.requireNonNull(options, "options");
        if (options.length == 0) {
            throw new IllegalArgumentException("options must not be empty");
        }
        T[] copy = options.clone();
        float[] weights = new float[copy.length];
        Arrays.fill(weights, 1.0f);
        return weighted(copy, weights);
    }

    public static <T> Choices<T> weighted(T[] options, float[] proportionalWeights) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(proportionalWeights, "proportionalWeights");
        if (options.length == 0) {
            throw new IllegalArgumentException("options must not be empty");
        }
        if (options.length != proportionalWeights.length) {
            throw new IllegalArgumentException("options.length (" + options.length + ") != proportionalWeights.length ("
                    + proportionalWeights.length + ")");
        }
        float[] cumulative = new float[options.length];
        float sum = 0f;
        for (int i = 0; i < proportionalWeights.length; i++) {
            float w = proportionalWeights[i];
            if (w < 0f || Float.isNaN(w) || Float.isInfinite(w)) {
                throw new IllegalArgumentException("Weight must be finite and non-negative; got " + w);
            }
            sum += w;
            cumulative[i] = sum;
        }
        if (sum <= 0f) {
            throw new IllegalArgumentException("Total weight must be positive");
        }
        for (int i = 0; i < cumulative.length - 1; i++) {
            cumulative[i] /= sum;
        }
        cumulative[cumulative.length - 1] = 1.0f;
        return new Choices<>(options.clone(), cumulative);
    }

    public static <T> Choices<T> random(RandomSource rs, T[] options) {
        Objects.requireNonNull(rs, "rs");
        Objects.requireNonNull(options, "options");
        if (options.length == 0) {
            throw new IllegalArgumentException("options must not be empty");
        }
        float[] weights = new float[options.length];
        for (int i = 0; i < weights.length; i++) {
            weights[i] = Math.nextUp(rs.nextFloat());
        }
        return weighted(options, weights);
    }

    public static <T> Choices<T> random(RandomSource rs, T[] options, float[] bias) {
        Objects.requireNonNull(rs, "rs");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(bias, "bias");
        if (options.length == 0) {
            throw new IllegalArgumentException("options must not be empty");
        }
        if (options.length != bias.length) {
            throw new IllegalArgumentException(
                    "options.length (" + options.length + ") != bias.length (" + bias.length + ")");
        }
        float[] weights = new float[options.length];
        for (int i = 0; i < weights.length; i++) {
            if (bias[i] < 0f || Float.isNaN(bias[i]) || Float.isInfinite(bias[i])) {
                throw new IllegalArgumentException("Bias must be finite and non-negative; got " + bias[i]);
            }
            weights[i] = Math.nextUp(rs.nextFloat()) * bias[i];
        }
        return weighted(options, weights);
    }

    @Override
    public T next(RandomSource rs) {
        if (options.length == 1) return options[0];
        float sample = rs.nextFloat();
        int idx = Arrays.binarySearch(cumulativeProbabilities, sample);
        if (idx < 0) {
            idx = -1 - idx;
        }
        if (idx >= options.length) {
            idx = options.length - 1;
        }
        return options[idx];
    }

    public int size() {
        return options.length;
    }

    /**
     * Returns a new {@link Choices} with {@code option} removed and the remaining weights renormalized.
     * If {@code option} is not present, returns {@code this}.
     */
    public Choices<T> without(T option) {
        int removeIndex = -1;
        for (int i = 0; i < options.length; i++) {
            if (Objects.equals(options[i], option)) {
                removeIndex = i;
                break;
            }
        }
        if (removeIndex < 0) return this;
        if (options.length == 1) {
            throw new IllegalStateException("Cannot remove the only remaining option");
        }

        T[] nextOptions = Arrays.copyOf(options, options.length - 1);
        float[] nextWeights = new float[options.length - 1];
        int dst = 0;
        for (int i = 0; i < options.length; i++) {
            if (i == removeIndex) continue;
            nextOptions[dst] = options[i];
            float prev = i == 0 ? 0f : cumulativeProbabilities[i - 1];
            nextWeights[dst] = Math.max(0f, cumulativeProbabilities[i] - prev);
            dst++;
        }
        return weighted(nextOptions, nextWeights);
    }
}
