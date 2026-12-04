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

import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.stream.Collectors;

public class Property {
    public abstract static class Common<T extends Common<T>> {
        private static final StackTraceElement[] STACK_TRACE = new StackTraceElement[0];

        protected long seed = RandomSource.nextSeed();
        protected int examples = 1000;

        protected boolean pure = true;

        protected Duration timeout = null;

        protected Common() {}

        protected Common(Common<?> other) {
            this.seed = other.seed;
            this.examples = other.examples;
            this.pure = other.pure;
            this.timeout = other.timeout;
        }

        @SuppressWarnings("unchecked")
        public T withSeed(long seed) {
            this.seed = seed;
            return (T) this;
        }

        public T withOnlySeed(long seed) {
            return withSeed(seed).withExamples(1);
        }

        @SuppressWarnings("unchecked")
        public T withExamples(int examples) {
            if (examples <= 0) throw new IllegalArgumentException("Examples must be positive");
            this.examples = examples;
            return (T) this;
        }

        @SuppressWarnings("unchecked")
        public T withPure(boolean pure) {
            this.pure = pure;
            return (T) this;
        }

        @SuppressWarnings("unchecked")
        public T withTimeout(Duration timeout) {
            this.timeout = timeout;
            this.pure = false;
            return (T) this;
        }

        protected void checkWithTimeout(Runnable fn) {
            Objects.requireNonNull(timeout);
            try {
                runBlocking(timeout, "property with timeout", fn::run);
            } catch (ExecutionException e) {
                if (e.getCause() instanceof PropertyError pe) throw pe;
                throw new PropertyError(propertyError(this, e.getCause()), e.getCause());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new PropertyError(propertyError(this, e), e);
            } catch (TimeoutException e) {
                TimeoutException override =
                        new TimeoutException("property test did not complete within " + this.timeout);
                override.setStackTrace(STACK_TRACE);
                throw new PropertyError(propertyError(this, override), override);
            }
        }

        @FunctionalInterface
        interface Example {
            void run(RandomSource random) throws Throwable;
        }

        final void runExamples(Example example) {
            if (timeout != null) {
                checkWithTimeout(() -> runExamplesLoop(example));
                return;
            }
            runExamplesLoop(example);
        }

        private void runExamplesLoop(Example example) {
            RandomSource random = RandomSource.create(seed);
            for (int i = 0; i < examples; i++) {
                try {
                    checkInterrupted();
                    example.run(random);
                } catch (PropertyError e) {
                    throw e;
                } catch (Throwable t) {
                    throw new PropertyError(propertyError(this, t), t);
                }
                if (pure) {
                    seed = random.nextLong();
                    random = RandomSource.create(seed);
                }
            }
        }

        final PropertyError fail(Throwable cause, Object... values) {
            return new PropertyError(propertyError(this, cause, values), cause);
        }

        final PropertyError failWithDetails(Throwable cause, Consumer<StringBuilder> appendDetails) {
            StringBuilder sb = propertyErrorCommon(this, cause);
            appendDetails.accept(sb);
            return new PropertyError(sb.toString(), cause);
        }
    }

    public static class ForBuilder extends Common<ForBuilder> {
        public void check(FailingConsumer<RandomSource> fn) {
            forAll(Gens.random()).check(fn);
        }

        public <T> SingleBuilder<T> forAll(Gen<T> gen) {
            return new SingleBuilder<>(gen, this);
        }

        public SingleBuilder<Integer> forAll(IntGen gen) {
            return forAll(gen.boxed());
        }

        public SingleBuilder<Long> forAll(LongGen gen) {
            return forAll(gen.boxed());
        }

        public <A, B> DoubleBuilder<A, B> forAll(Gen<A> a, Gen<B> b) {
            return new DoubleBuilder<>(a, b, this);
        }

        public <B> DoubleBuilder<Integer, B> forAll(IntGen a, Gen<B> b) {
            return forAll(a.boxed(), b);
        }

        public <A> DoubleBuilder<A, Integer> forAll(Gen<A> a, IntGen b) {
            return forAll(a, b.boxed());
        }

        public DoubleBuilder<Integer, Integer> forAll(IntGen a, IntGen b) {
            return forAll(a.boxed(), b.boxed());
        }

        public <B> DoubleBuilder<Long, B> forAll(LongGen a, Gen<B> b) {
            return forAll(a.boxed(), b);
        }

        public <A> DoubleBuilder<A, Long> forAll(Gen<A> a, LongGen b) {
            return forAll(a, b.boxed());
        }

        public DoubleBuilder<Long, Long> forAll(LongGen a, LongGen b) {
            return forAll(a.boxed(), b.boxed());
        }

        public DoubleBuilder<Integer, Long> forAll(IntGen a, LongGen b) {
            return forAll(a.boxed(), b.boxed());
        }

        public DoubleBuilder<Long, Integer> forAll(LongGen a, IntGen b) {
            return forAll(a.boxed(), b.boxed());
        }

        public <A, B, C> TrippleBuilder<A, B, C> forAll(Gen<A> a, Gen<B> b, Gen<C> c) {
            return new TrippleBuilder<>(a, b, c, this);
        }
    }

    private static Object normalizeValue(Object value) {
        if (value == null) return null;
        // one day java arrays will have a useful toString... one day...
        if (value.getClass().isArray()) {
            Class<?> subType = value.getClass().getComponentType();
            if (!subType.isPrimitive()) return Arrays.asList((Object[]) value);
            if (Byte.TYPE == subType) return Arrays.toString((byte[]) value);
            if (Character.TYPE == subType) return Arrays.toString((char[]) value);
            if (Short.TYPE == subType) return Arrays.toString((short[]) value);
            if (Integer.TYPE == subType) return Arrays.toString((int[]) value);
            if (Long.TYPE == subType) return Arrays.toString((long[]) value);
            if (Float.TYPE == subType) return Arrays.toString((float[]) value);
            if (Double.TYPE == subType) return Arrays.toString((double[]) value);
        }
        try {
            String result = value.toString();
            if (result != null && result.length() > 100 && value instanceof Collection)
                result = ((Collection<?>) value)
                        .stream().map(o -> "\n\t     " + o).collect(Collectors.joining(",", "[", "]"));
            return result;
        } catch (Throwable t) {
            return "Object.toString failed: " + t.getClass().getCanonicalName() + ": " + t.getMessage();
        }
    }

    static StringBuilder propertyErrorCommon(Common<?> input, Throwable cause) {
        StringBuilder sb = new StringBuilder();
        // return "Seed=" + seed + "\nExamples=" + examples;
        sb.append("Property error detected:\nSeed = ").append(input.seed).append('\n');
        sb.append("Examples = ").append(input.examples).append('\n');
        sb.append("Pure = ").append(input.pure).append('\n');
        if (cause != null) {
            String msg = cause.getMessage();
            sb.append("Error: ");
            // to improve readability, if a newline is detected move the error msg to the next line
            if (msg != null && msg.contains("\n")) msg = "\n\t" + msg.replace("\n", "\n\t");
            if (msg == null) msg = cause.getClass().getCanonicalName();
            sb.append(msg).append('\n');
        }
        return sb;
    }

    private static String propertyError(Common<?> input, Throwable cause, Object... values) {
        StringBuilder sb = propertyErrorCommon(input, cause);
        if (values != null && values.length > 0) {
            sb.append("Values:\n");
            for (int i = 0; i < values.length; i++)
                sb.append('\t')
                        .append(i)
                        .append(" = ")
                        .append(normalizeValue(values[i]))
                        .append(": ")
                        .append(
                                values[i] == null
                                        ? "unknown type"
                                        : values[i].getClass().getCanonicalName())
                        .append('\n');
        }
        return sb.toString();
    }

    public interface FailingConsumer<A> {
        void accept(A value) throws Exception;
    }

    public static class SingleBuilder<T> extends Common<SingleBuilder<T>> {
        private final Gen<T> gen;

        private SingleBuilder(Gen<T> gen, Common<?> other) {
            super(other);
            this.gen = Objects.requireNonNull(gen);
        }

        public void check(FailingConsumer<T> fn) {
            runExamples(random -> {
                T value = null;
                try {
                    fn.accept(value = gen.next(random));
                } catch (Throwable t) {
                    throw fail(t, value);
                }
            });
        }
    }

    public interface FailingBiConsumer<A, B> {
        void accept(A a, B b) throws Exception;
    }

    public static class DoubleBuilder<A, B> extends Common<DoubleBuilder<A, B>> {
        private final Gen<A> aGen;
        private final Gen<B> bGen;

        private DoubleBuilder(Gen<A> aGen, Gen<B> bGen, Common<?> other) {
            super(other);
            this.aGen = Objects.requireNonNull(aGen);
            this.bGen = Objects.requireNonNull(bGen);
        }

        public void check(FailingBiConsumer<A, B> fn) {
            runExamples(random -> {
                A a = null;
                B b = null;
                try {
                    fn.accept(a = aGen.next(random), b = bGen.next(random));
                } catch (Throwable t) {
                    throw fail(t, a, b);
                }
            });
        }
    }

    public interface FailingTriConsumer<A, B, C> {
        void accept(A a, B b, C c) throws Exception;
    }

    public static class TrippleBuilder<A, B, C> extends Common<TrippleBuilder<A, B, C>> {
        private final Gen<A> as;
        private final Gen<B> bs;
        private final Gen<C> cs;

        public TrippleBuilder(Gen<A> as, Gen<B> bs, Gen<C> cs, Common<?> other) {
            super(other);
            this.as = as;
            this.bs = bs;
            this.cs = cs;
        }

        public void check(FailingTriConsumer<A, B, C> fn) {
            runExamples(random -> {
                A a = null;
                B b = null;
                C c = null;
                try {
                    fn.accept(a = as.next(random), b = bs.next(random), c = cs.next(random));
                } catch (Throwable t) {
                    throw fail(t, a, b, c);
                }
            });
        }
    }

    static void checkInterrupted() throws InterruptedException {
        if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
    }

    interface FailingRunnable {
        void run() throws Throwable;
    }

    static void runBlocking(Duration timeout, String threadName, FailingRunnable fn)
            throws ExecutionException, InterruptedException, TimeoutException {
        CompletableFuture<Void> promise = new CompletableFuture<>();
        Thread t = new Thread(
                () -> {
                    try {
                        fn.run();
                        promise.complete(null);
                    } catch (Throwable e) {
                        promise.completeExceptionally(e);
                    }
                },
                threadName);
        t.setDaemon(true);
        t.start();
        try {
            promise.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            t.interrupt();
            throw e;
        } catch (TimeoutException e) {
            t.interrupt();
            TimeoutException e2 = new TimeoutException(threadName);
            e2.setStackTrace(e.getStackTrace());
            throw e2;
        }
    }

    public static class PropertyError extends AssertionError {
        public PropertyError(String message, Throwable cause) {
            super(message, cause);
        }

        public PropertyError(String message) {
            super(message);
        }
    }

    /**
     * QuickCheck style testing framework for property based testing.
     * <p>
     * Simple property test using {@link RandomSource}:
     * {@snippet class="org.apache.cassandra.fuzz.examples.PropertyExamplesTest" region="property-random"}
     * <p>
     * Property tests with generators:
     * {@snippet class="org.apache.cassandra.fuzz.examples.PropertyExamplesTest" region="property-for-all"}
     */
    public static ForBuilder qt() {
        return new ForBuilder();
    }
}
