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

import java.util.HashSet;
import java.util.Set;
import java.util.function.LongFunction;
import java.util.function.LongPredicate;
import java.util.function.LongSupplier;
import java.util.function.LongToIntFunction;
import java.util.function.LongUnaryOperator;
import java.util.stream.LongStream;

/**
 * A primitive {@code long} generator interface that produces values using a {@link RandomSource}
 * without boxing overhead. Mirrors the {@link Gen} API and can be converted to {@code Gen<Long>}
 * via {@link #boxed()}.
 */
@FunctionalInterface
public interface LongGen {
    /**
     * For cases where method handles aren't able to detect the proper type, this method acts as a cast
     * to inform the compiler of the desired type.
     */
    static LongGen of(LongGen fn) {
        return fn;
    }

    long nextLong(RandomSource random);

    default Gen<Long> boxed() {
        return this::nextLong;
    }

    default LongGen map(LongUnaryOperator fn) {
        return r -> fn.applyAsLong(this.nextLong(r));
    }

    default LongGen map(Long2LongMapFunction fn) {
        return r -> fn.applyAsLong(r, this.nextLong(r));
    }

    default IntGen mapToInt(LongToIntFunction fn) {
        return r -> fn.applyAsInt(this.nextLong(r));
    }

    default IntGen mapToInt(Long2IntMapFunction fn) {
        return r -> fn.applyAsInt(r, this.nextLong(r));
    }

    default <B> Gen<B> mapToObj(LongFunction<? extends B> fn) {
        return r -> fn.apply(this.nextLong(r));
    }

    default <B> Gen<B> mapToObj(Long2ObjMapFunction<? extends B> fn) {
        return r -> fn.apply(r, this.nextLong(r));
    }

    default LongGen flatMap(LongFunction<LongGen> mapper) {
        return rs -> mapper.apply(this.nextLong(rs)).nextLong(rs);
    }

    default LongGen flatMap(Long2ObjMapFunction<LongGen> mapper) {
        return rs -> mapper.apply(rs, this.nextLong(rs)).nextLong(rs);
    }

    default <B> Gen<B> flatMapToObj(LongFunction<Gen<? extends B>> mapper) {
        return rs -> mapper.apply(this.nextLong(rs)).next(rs);
    }

    default <B> Gen<B> flatMapToObj(Long2ObjMapFunction<Gen<? extends B>> mapper) {
        return rs -> mapper.apply(rs, this.nextLong(rs)).next(rs);
    }

    /**
     * Creates a new generator that only produces values matching the provided predicate.
     * <p>
     * <strong>Warning:</strong> This method is unbounded and will loop indefinitely if the predicate
     * never returns true for any generated value. Use with caution, especially with rare conditions.
     * <p>
     * For a bounded alternative that will stop after a specified number of attempts,
     * see {@link #filter(int, long, LongPredicate)}.
     */
    default LongGen filter(LongPredicate fn) {
        LongGen self = this;
        return rs -> {
            long value;
            do {
                value = self.nextLong(rs);
            } while (!fn.test(value));
            return value;
        };
    }

    /**
     * Creates a new bounded generator that only produces values matching the provided predicate.
     * <p>
     * Unlike the unbounded {@link #filter(LongPredicate)}, this method will make at most {@code maxAttempts}
     * attempts to generate a value that satisfies the predicate. If no matching value is found within
     * the specified number of attempts, it returns the provided {@code defaultValue} instead.
     */
    default LongGen filter(int maxAttempts, long defaultValue, LongPredicate fn) {
        if (maxAttempts <= 0)
            throw new IllegalArgumentException(String.format("Max attempts must be positive; given %d", maxAttempts));
        LongGen self = this;
        return rs -> {
            for (int i = 0; i < maxAttempts; i++) {
                long v = self.nextLong(rs);
                if (fn.test(v)) return v;
            }
            return defaultValue;
        };
    }

    /**
     * Creates a new bounded generator that only produces values matching the provided predicate,
     * throwing {@link IllegalStateException} if no matching value is found within {@code maxAttempts}.
     */
    default LongGen filter(int maxAttempts, LongPredicate fn) {
        if (maxAttempts <= 0)
            throw new IllegalArgumentException(String.format("Max attempts must be positive; given %d", maxAttempts));
        LongGen self = this;
        return rs -> {
            for (int i = 0; i < maxAttempts; i++) {
                long v = self.nextLong(rs);
                if (fn.test(v)) return v;
            }
            throw new IllegalStateException(
                    "Unable to generate a value matching predicate after " + maxAttempts + " attempts");
        };
    }

    /**
     * Creates a stateful generator that only produces values not previously emitted by this generator.
     */
    default LongGen unique() {
        Set<Long> seen = new HashSet<>();
        return filter(seen::add);
    }

    /**
     * Creates a stateful generator that only produces values not previously emitted by this generator,
     * throwing {@link IllegalStateException} if no unique value is found within {@code maxAttempts}.
     */
    default LongGen unique(int maxAttempts) {
        Set<Long> seen = new HashSet<>();
        return filter(maxAttempts, seen::add);
    }

    /**
     * Memoizes the first value produced by this generator and returns it on all subsequent calls.
     */
    default LongGen cached() {
        LongGen self = this;
        return new LongGen() {
            private boolean initialized;
            private long value;

            @Override
            public long nextLong(RandomSource random) {
                if (!initialized) {
                    value = self.nextLong(random);
                    initialized = true;
                }
                return value;
            }
        };
    }

    default LongSupplier asSupplier(RandomSource rs) {
        return () -> nextLong(rs);
    }

    default LongStream asStream(RandomSource rs) {
        return LongStream.generate(() -> nextLong(rs));
    }

    @FunctionalInterface
    interface Long2LongMapFunction {
        long applyAsLong(RandomSource rs, long value);
    }

    @FunctionalInterface
    interface Long2IntMapFunction {
        int applyAsInt(RandomSource rs, long value);
    }

    @FunctionalInterface
    interface Long2ObjMapFunction<B> {
        B apply(RandomSource rs, long value);
    }
}
