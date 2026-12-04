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
 * Create instances via {@link Gens#choices()}.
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

    static void validateOptions(Object[] options) {
        Objects.requireNonNull(options, "options");
        if (options.length == 0) {
            throw new IllegalArgumentException("options must not be empty");
        }
    }

    static void validateOptionsAndWeights(Object[] options, float[] weights, String weightsName) {
        validateOptions(options);
        Objects.requireNonNull(weights, weightsName);
        if (options.length != weights.length) {
            throw new IllegalArgumentException(
                    "options.length (" + options.length + ") != " + weightsName + ".length (" + weights.length + ")");
        }
    }

    @SafeVarargs
    static <T> Choices<T> uniform(T... options) {
        validateOptions(options);
        return new Choices<>(options.clone(), Distributions.uniformCumulativeWeights(options.length));
    }

    static <T> Choices<T> weighted(T[] options, float[] proportionalWeights) {
        validateOptionsAndWeights(options, proportionalWeights, "proportionalWeights");
        return new Choices<>(options.clone(), Distributions.cumulativeWeights(proportionalWeights));
    }

    static <T> Choices<T> random(RandomSource rs, T[] options) {
        Objects.requireNonNull(rs, "rs");
        validateOptions(options);
        return new Choices<>(options.clone(), Distributions.randomCumulativeWeights(rs, options.length));
    }

    static <T> Choices<T> random(RandomSource rs, T[] options, float[] bias) {
        Objects.requireNonNull(rs, "rs");
        validateOptionsAndWeights(options, bias, "bias");
        return new Choices<>(options.clone(), Distributions.randomCumulativeWeights(rs, bias));
    }

    static <T> Choices<T> zipf(T[] options, boolean reversed) {
        validateOptions(options);
        return new Choices<>(options.clone(), Distributions.zipfCumulativeWeights(options.length, reversed));
    }

    static <T> Choices<T> medianBiased(int median, T[] options) {
        validateOptions(options);
        return new Choices<>(options.clone(), Distributions.medianBiasedCumulativeWeights(options.length, median));
    }

    static <T> Choices<T> mixed(RandomSource rs, T[] options) {
        Objects.requireNonNull(rs, "rs");
        validateOptions(options);
        return new Choices<>(options.clone(), Distributions.mixedCumulativeWeights(rs, options.length));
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
