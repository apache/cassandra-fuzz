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

import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.function.IntSupplier;
import java.util.function.IntToLongFunction;
import java.util.function.IntUnaryOperator;
import java.util.random.RandomGenerator;
import java.util.stream.IntStream;

/**
 * A primitive {@code int} generator interface that produces values using a {@link RandomGenerator}
 * without boxing overhead. Mirrors the {@link Gen} API and can be converted to {@code Gen<Integer>}
 * via {@link #boxed()}.
 */
@FunctionalInterface
public interface IntGen {
    /**
     * For cases where method handles aren't able to detect the proper type, this method acts as a cast
     * to inform the compiler of the desired type.
     */
    static IntGen of(IntGen fn) {
        return fn;
    }

    int nextInt(RandomGenerator random);

    default Gen<Integer> boxed() {
        return this::nextInt;
    }

    default IntGen map(IntUnaryOperator fn) {
        return r -> fn.applyAsInt(this.nextInt(r));
    }

    default IntGen map(Int2IntMapFunction fn) {
        return r -> fn.applyAsInt(r, this.nextInt(r));
    }

    default LongGen mapToLong(IntToLongFunction fn) {
        return r -> fn.applyAsLong(this.nextInt(r));
    }

    default LongGen mapToLong(Int2LongMapFunction fn) {
        return r -> fn.applyAsLong(r, this.nextInt(r));
    }

    default <B> Gen<B> mapToObj(IntFunction<? extends B> fn) {
        return r -> fn.apply(this.nextInt(r));
    }

    default <B> Gen<B> mapToObj(Int2ObjMapFunction<? extends B> fn) {
        return r -> fn.apply(r, this.nextInt(r));
    }

    default IntGen flatMap(IntFunction<IntGen> mapper) {
        return rs -> mapper.apply(this.nextInt(rs)).nextInt(rs);
    }

    default IntGen flatMap(Int2ObjMapFunction<IntGen> mapper) {
        return rs -> mapper.apply(rs, this.nextInt(rs)).nextInt(rs);
    }

    default <B> Gen<B> flatMapToObj(IntFunction<Gen<? extends B>> mapper) {
        return rs -> mapper.apply(this.nextInt(rs)).next(rs);
    }

    default <B> Gen<B> flatMapToObj(Int2ObjMapFunction<Gen<? extends B>> mapper) {
        return rs -> mapper.apply(rs, this.nextInt(rs)).next(rs);
    }

    /**
     * Creates a new generator that only produces values matching the provided predicate.
     * <p>
     * <strong>Warning:</strong> This method is unbounded and will loop indefinitely if the predicate
     * never returns true for any generated value. Use with caution, especially with rare conditions.
     * <p>
     * For a bounded alternative that will stop after a specified number of attempts,
     * see {@link #filter(int, int, IntPredicate)}.
     */
    default IntGen filter(IntPredicate fn) {
        IntGen self = this;
        return rs -> {
            int value;
            do {
                value = self.nextInt(rs);
            } while (!fn.test(value));
            return value;
        };
    }

    /**
     * Creates a new bounded generator that only produces values matching the provided predicate.
     * <p>
     * Unlike the unbounded {@link #filter(IntPredicate)}, this method will make at most {@code maxAttempts}
     * attempts to generate a value that satisfies the predicate. If no matching value is found within
     * the specified number of attempts, it returns the provided {@code defaultValue} instead.
     */
    default IntGen filter(int maxAttempts, int defaultValue, IntPredicate fn) {
        if (maxAttempts <= 0)
            throw new IllegalArgumentException(String.format("Max attempts must be positive; given %d", maxAttempts));
        IntGen self = this;
        return rs -> {
            for (int i = 0; i < maxAttempts; i++) {
                int v = self.nextInt(rs);
                if (fn.test(v)) return v;
            }
            return defaultValue;
        };
    }

    default IntSupplier asSupplier(RandomGenerator rs) {
        return () -> nextInt(rs);
    }

    default IntStream asStream(RandomGenerator rs) {
        return IntStream.generate(() -> nextInt(rs));
    }

    @FunctionalInterface
    interface Int2IntMapFunction {
        int applyAsInt(RandomGenerator rs, int value);
    }

    @FunctionalInterface
    interface Int2LongMapFunction {
        long applyAsLong(RandomGenerator rs, int value);
    }

    @FunctionalInterface
    interface Int2ObjMapFunction<B> {
        B apply(RandomGenerator rs, int value);
    }
}
