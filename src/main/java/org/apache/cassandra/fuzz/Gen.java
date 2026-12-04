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
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;
import java.util.function.ToLongFunction;
import java.util.stream.Stream;

/**
 * A generator (gen for short) interface that produces values using a {@link RandomSource}.
 * <p>
 * This interface provides a way to generate random values of type {@code A} and transform them
 * using various functional operators like {@link #map(Function)}, {@link #filter(Predicate)}, and {@link #flatMap(Function)}.
 * <p>
 * Specialized versions exist for primitive types ({@link IntGen}, {@link LongGen}) to avoid boxing/unboxing overhead.
 *
 * @param <A> The type of values this generator produces
 */
@FunctionalInterface
public interface Gen<A> {
    /**
     * For cases where method handles isn't able to detect the proper type, this method acts as a cast
     * to inform the compiler of the desired type.
     */
    static <A> Gen<A> of(Gen<A> fn) {
        return fn;
    }

    /**
     * Core method of the {@link Gen} interface that produces a value of type {@code A} using the provided {@link RandomSource}.
     * <p>
     * The semantics of this method are implementation-specific. Some important considerations:
     * <ul>
     * <li>Some implementations may return null values</li>
     * <li>Implementations may return duplicate or identical values across calls</li>
     * <li>Values may contain or be backed by shared mutable state</li>
     * </ul>
     * <p>
     * Due to these implementation-specific behaviors, callers should avoid storing references to returned
     * values for extended periods unless the specific generator's safety guarantees are known.
     *
     * @param random The random source to use for generating values
     * @return A generated value of type {@code A}
     */
    A next(RandomSource random);

    default <B> Gen<B> map(Function<? super A, ? extends B> fn) {
        return r -> fn.apply(this.next(r));
    }

    default <B> Gen<B> map(BiFunction<RandomSource, ? super A, ? extends B> fn) {
        return r -> fn.apply(r, this.next(r));
    }

    default IntGen mapToInt(ToIntFunction<A> fn) {
        return r -> fn.applyAsInt(next(r));
    }

    default LongGen mapToLong(ToLongFunction<A> fn) {
        return r -> fn.applyAsLong(next(r));
    }

    default <B> Gen<B> flatMap(Function<? super A, Gen<? extends B>> mapper) {
        return rs -> mapper.apply(this.next(rs)).next(rs);
    }

    default <B> Gen<B> flatMap(BiFunction<RandomSource, ? super A, Gen<? extends B>> mapper) {
        return rs -> mapper.apply(rs, this.next(rs)).next(rs);
    }

    /**
     * Creates a new generator that only produces values matching the provided predicate.
     * <p>
     * <strong>Warning:</strong> This method is unbounded and will loop indefinitely if the predicate
     * never returns true for any generated value. Use with caution, especially with rare conditions.
     * <p>
     * For a bounded alternative that will stop after a specified number of attempts,
     * see {@link #filter(int, Object, Predicate)}.
     *
     * @param fn the predicate function that values must satisfy
     * @return a new generator that only produces values matching the predicate
     */
    default Gen<A> filter(Predicate<A> fn) {
        Gen<A> self = this;
        return r -> {
            A value;
            do {
                value = self.next(r);
            } while (!fn.test(value));
            return value;
        };
    }

    /**
     * Creates a new bounded generator that only produces values matching the provided predicate.
     * <p>
     * Unlike the unbounded {@link #filter(Predicate)}, this method will make at most {@code maxAttempts}
     * attempts to generate a value that satisfies the predicate. If no matching value is found within
     * the specified number of attempts, it returns the provided {@code defaultValue} instead.
     *
     * @param maxAttempts the maximum number of generation attempts before falling back to the default value
     * @param defaultValue the value to return if no matching value is found within maxAttempts
     * @param fn the predicate function that values must satisfy
     * @return a new bounded generator that produces values matching the predicate or the default value
     * @throws IllegalArgumentException if maxAttempts is not positive
     */
    default Gen<A> filter(int maxAttempts, A defaultValue, Predicate<A> fn) {
        if (maxAttempts <= 0)
            throw new IllegalArgumentException(String.format("Max attempts must be positive; given %d", maxAttempts));
        Gen<A> self = this;
        return r -> {
            for (int i = 0; i < maxAttempts; i++) {
                A v = self.next(r);
                if (fn.test(v)) return v;
            }
            return defaultValue;
        };
    }

    /**
     * Creates a new bounded generator that only produces values matching the provided predicate,
     * throwing {@link IllegalStateException} if no matching value is found within {@code maxAttempts}.
     */
    default Gen<A> filter(int maxAttempts, Predicate<A> fn) {
        if (maxAttempts <= 0)
            throw new IllegalArgumentException(String.format("Max attempts must be positive; given %d", maxAttempts));
        Gen<A> self = this;
        return r -> {
            for (int i = 0; i < maxAttempts; i++) {
                A v = self.next(r);
                if (fn.test(v)) return v;
            }
            throw new IllegalStateException(
                    "Unable to generate a value matching predicate after " + maxAttempts + " attempts");
        };
    }

    /**
     * Creates a stateful generator that only produces values not previously emitted by this generator.
     */
    default Gen<A> unique() {
        Set<A> seen = new HashSet<>();
        return filter(seen::add);
    }

    /**
     * Creates a stateful generator that only produces values not previously emitted by this generator,
     * throwing {@link IllegalStateException} if no unique value is found within {@code maxAttempts}.
     */
    default Gen<A> unique(int maxAttempts) {
        Set<A> seen = new HashSet<>();
        return filter(maxAttempts, seen::add);
    }

    /**
     * Memoizes the first value produced by this generator and returns it on all subsequent calls.
     */
    default Gen<A> cached() {
        Gen<A> self = this;
        return new Gen<>() {
            private boolean initialized;
            private A value;

            @Override
            public A next(RandomSource random) {
                if (!initialized) {
                    value = self.next(random);
                    initialized = true;
                }
                return value;
            }
        };
    }

    default Supplier<A> asSupplier(RandomSource rs) {
        return () -> next(rs);
    }

    default Stream<A> asStream(RandomSource rs) {
        return Stream.generate(() -> next(rs));
    }
}
