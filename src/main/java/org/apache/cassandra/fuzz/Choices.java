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
    private final double[] cumulativeProbabilities;

    private Choices(T[] options, double[] cumulativeProbabilities) {
        this.options = options;
        this.cumulativeProbabilities = cumulativeProbabilities;
    }

    @SafeVarargs
    public static <T> Choices<T> uniform(T... options) {
        Objects.requireNonNull(options, "options");
        if (options.length == 0) {
            throw new IllegalArgumentException("options must not be empty");
        }
        return new Choices<>(options.clone(), Distributions.uniformCumulativeWeights(options.length));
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
        return new Choices<>(options.clone(), Distributions.cumulativeWeights(proportionalWeights));
    }

    public static <T> Choices<T> random(RandomSource rs, T[] options) {
        Objects.requireNonNull(rs, "rs");
        Objects.requireNonNull(options, "options");
        if (options.length == 0) {
            throw new IllegalArgumentException("options must not be empty");
        }
        return new Choices<>(options.clone(), Distributions.randomCumulativeWeights(rs, options.length));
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
        return new Choices<>(options.clone(), Distributions.randomCumulativeWeights(rs, bias));
    }

    @Override
    public T next(RandomSource rs) {
        return options[Distributions.sampleIndex(rs, cumulativeProbabilities)];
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
        int dst = 0;
        for (int i = 0; i < options.length; i++) {
            if (i == removeIndex) continue;
            nextOptions[dst++] = options[i];
        }
        return new Choices<>(nextOptions, Distributions.withoutIndex(cumulativeProbabilities, removeIndex));
    }
}
