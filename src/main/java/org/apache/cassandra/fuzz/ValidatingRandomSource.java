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

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.random.RandomGenerator;

/**
 * Determinism-debugging wrapper around {@link RandomSource} that records every RNG draw
 * (including {@link #fork()} stream IDs and optional caller stack traces) during one run
 * and asserts exact replay parity on a second run, pinpointing the exact call where
 * non-determinism first diverged.
 */
public abstract class ValidatingRandomSource implements RandomSource {
    final RandomSource delegate;
    final int streamId;
    final AtomicInteger nextStreamId;
    final boolean recordStackTrace;
    long counter;
    private final RandomGenerator jdkAdapter = new ValidatingJdkRandom();

    ValidatingRandomSource(RandomSource delegate, int streamId, AtomicInteger nextStreamId, boolean recordStackTrace) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.streamId = streamId;
        this.nextStreamId = nextStreamId;
        this.recordStackTrace = recordStackTrace;
    }

    public static ValidatingRandomSource recording(DataOutputStream out, RandomSource delegate) {
        return recording(out, delegate, false);
    }

    public static ValidatingRandomSource recording(
            DataOutputStream out, RandomSource delegate, boolean recordStackTrace) {
        Objects.requireNonNull(out, "out");
        return new Recording(out, delegate, 0, new AtomicInteger(1), recordStackTrace);
    }

    public static ValidatingRandomSource replaying(DataInputStream in, RandomSource delegate) {
        return replaying(in, delegate, false);
    }

    public static ValidatingRandomSource replaying(
            DataInputStream in, RandomSource delegate, boolean recordStackTrace) {
        Objects.requireNonNull(in, "in");
        return new Replaying(in, delegate, 0, new AtomicInteger(1), recordStackTrace);
    }

    abstract void recordOrValidate(String op, String result);

    abstract ValidatingRandomSource wrapFork(RandomSource forked, int childStreamId);

    @Override
    public RandomGenerator asJdkRandom() {
        return jdkAdapter;
    }

    @Override
    public RandomSource fork() {
        int childStreamId = nextStreamId.getAndIncrement();
        recordOrValidate("fork", Integer.toString(childStreamId));
        return wrapFork(delegate.fork(), childStreamId);
    }

    @Override
    public void nextBytes(byte[] bytes) {
        delegate.nextBytes(bytes);
        recordOrValidate("nextBytes:" + bytes.length, Arrays.toString(bytes));
    }

    @Override
    public boolean nextBoolean() {
        boolean v = delegate.nextBoolean();
        recordOrValidate("nextBoolean", Boolean.toString(v));
        return v;
    }

    @Override
    public int nextInt() {
        int v = delegate.nextInt();
        recordOrValidate("nextInt", Integer.toString(v));
        return v;
    }

    @Override
    public int nextInt(int bound) {
        int v = delegate.nextInt(bound);
        recordOrValidate("nextInt(" + bound + ")", Integer.toString(v));
        return v;
    }

    @Override
    public int nextInt(int origin, int bound) {
        int v = delegate.nextInt(origin, bound);
        recordOrValidate("nextInt(" + origin + "," + bound + ")", Integer.toString(v));
        return v;
    }

    @Override
    public long nextLong() {
        long v = delegate.nextLong();
        recordOrValidate("nextLong", Long.toString(v));
        return v;
    }

    @Override
    public long nextLong(long bound) {
        long v = delegate.nextLong(bound);
        recordOrValidate("nextLong(" + bound + ")", Long.toString(v));
        return v;
    }

    @Override
    public long nextLong(long origin, long bound) {
        long v = delegate.nextLong(origin, bound);
        recordOrValidate("nextLong(" + origin + "," + bound + ")", Long.toString(v));
        return v;
    }

    @Override
    public float nextFloat() {
        float v = delegate.nextFloat();
        recordOrValidate("nextFloat", Float.toString(v));
        return v;
    }

    @Override
    public float nextFloat(float bound) {
        float v = delegate.nextFloat(bound);
        recordOrValidate("nextFloat(" + bound + ")", Float.toString(v));
        return v;
    }

    @Override
    public float nextFloat(float origin, float bound) {
        float v = delegate.nextFloat(origin, bound);
        recordOrValidate("nextFloat(" + origin + "," + bound + ")", Float.toString(v));
        return v;
    }

    @Override
    public double nextDouble() {
        double v = delegate.nextDouble();
        recordOrValidate("nextDouble", Double.toString(v));
        return v;
    }

    @Override
    public double nextDouble(double bound) {
        double v = delegate.nextDouble(bound);
        recordOrValidate("nextDouble(" + bound + ")", Double.toString(v));
        return v;
    }

    @Override
    public double nextDouble(double origin, double bound) {
        double v = delegate.nextDouble(origin, bound);
        recordOrValidate("nextDouble(" + origin + "," + bound + ")", Double.toString(v));
        return v;
    }

    @Override
    public double nextGaussian() {
        double v = delegate.nextGaussian();
        recordOrValidate("nextGaussian", Double.toString(v));
        return v;
    }

    @Override
    public double nextGaussian(double mean, double stddev) {
        double v = delegate.nextGaussian(mean, stddev);
        recordOrValidate("nextGaussian(" + mean + "," + stddev + ")", Double.toString(v));
        return v;
    }

    private static String captureStackTrace() {
        StackTraceElement[] frames = Thread.currentThread().getStackTrace();
        StringBuilder sb = new StringBuilder();
        for (int i = 3; i < frames.length; i++) {
            String cls = frames[i].getClassName();
            if (cls.startsWith(ValidatingRandomSource.class.getName())) continue;
            if (!sb.isEmpty()) sb.append(" <- ");
            sb.append(frames[i]);
        }
        return sb.toString();
    }

    private static final class Recording extends ValidatingRandomSource {
        private final DataOutputStream out;

        private Recording(
                DataOutputStream out,
                RandomSource delegate,
                int streamId,
                AtomicInteger nextStreamId,
                boolean recordStackTrace) {
            super(delegate, streamId, nextStreamId, recordStackTrace);
            this.out = out;
        }

        @Override
        void recordOrValidate(String op, String result) {
            synchronized (out) {
                try {
                    out.writeInt(streamId);
                    out.writeLong(counter++);
                    out.writeUTF(op);
                    out.writeUTF(result);
                    if (recordStackTrace) {
                        out.writeUTF(captureStackTrace());
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }

        @Override
        ValidatingRandomSource wrapFork(RandomSource forked, int childStreamId) {
            return new Recording(out, forked, childStreamId, nextStreamId, recordStackTrace);
        }
    }

    private static final class Replaying extends ValidatingRandomSource {
        private final DataInputStream in;

        private Replaying(
                DataInputStream in,
                RandomSource delegate,
                int streamId,
                AtomicInteger nextStreamId,
                boolean recordStackTrace) {
            super(delegate, streamId, nextStreamId, recordStackTrace);
            this.in = in;
        }

        @Override
        void recordOrValidate(String op, String result) {
            synchronized (in) {
                try {
                    int expectedStreamId = in.readInt();
                    long expectedCounter = in.readLong();
                    String expectedOp = in.readUTF();
                    String expectedResult = in.readUTF();
                    String expectedStack = recordStackTrace ? in.readUTF() : null;
                    long actualCounter = counter++;
                    if (expectedStreamId != streamId
                            || expectedCounter != actualCounter
                            || !expectedOp.equals(op)
                            || !expectedResult.equals(result)) {
                        StringBuilder msg = new StringBuilder("Non-deterministic RNG divergence:\n");
                        msg.append("  Expected: stream=")
                                .append(expectedStreamId)
                                .append(", counter=")
                                .append(expectedCounter)
                                .append(", op=")
                                .append(expectedOp)
                                .append(", result=")
                                .append(expectedResult);
                        if (expectedStack != null) {
                            msg.append("\n  Expected stack: ").append(expectedStack);
                        }
                        msg.append("\n  Actual:   stream=")
                                .append(streamId)
                                .append(", counter=")
                                .append(actualCounter)
                                .append(", op=")
                                .append(op)
                                .append(", result=")
                                .append(result);
                        if (recordStackTrace) {
                            msg.append("\n  Actual stack:   ").append(captureStackTrace());
                        }
                        throw new AssertionError(msg.toString());
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }

        @Override
        ValidatingRandomSource wrapFork(RandomSource forked, int childStreamId) {
            return new Replaying(in, forked, childStreamId, nextStreamId, recordStackTrace);
        }
    }

    private final class ValidatingJdkRandom implements RandomGenerator {
        @Override
        public void nextBytes(byte[] bytes) {
            ValidatingRandomSource.this.nextBytes(bytes);
        }

        @Override
        public boolean nextBoolean() {
            return ValidatingRandomSource.this.nextBoolean();
        }

        @Override
        public int nextInt() {
            return ValidatingRandomSource.this.nextInt();
        }

        @Override
        public int nextInt(int bound) {
            return ValidatingRandomSource.this.nextInt(bound);
        }

        @Override
        public int nextInt(int origin, int bound) {
            return ValidatingRandomSource.this.nextInt(origin, bound);
        }

        @Override
        public long nextLong() {
            return ValidatingRandomSource.this.nextLong();
        }

        @Override
        public long nextLong(long bound) {
            return ValidatingRandomSource.this.nextLong(bound);
        }

        @Override
        public long nextLong(long origin, long bound) {
            return ValidatingRandomSource.this.nextLong(origin, bound);
        }

        @Override
        public float nextFloat() {
            return ValidatingRandomSource.this.nextFloat();
        }

        @Override
        public float nextFloat(float bound) {
            return ValidatingRandomSource.this.nextFloat(bound);
        }

        @Override
        public float nextFloat(float origin, float bound) {
            return ValidatingRandomSource.this.nextFloat(origin, bound);
        }

        @Override
        public double nextDouble() {
            return ValidatingRandomSource.this.nextDouble();
        }

        @Override
        public double nextDouble(double bound) {
            return ValidatingRandomSource.this.nextDouble(bound);
        }

        @Override
        public double nextDouble(double origin, double bound) {
            return ValidatingRandomSource.this.nextDouble(origin, bound);
        }

        @Override
        public double nextGaussian() {
            return ValidatingRandomSource.this.nextGaussian();
        }

        @Override
        public double nextGaussian(double mean, double stddev) {
            return ValidatingRandomSource.this.nextGaussian(mean, stddev);
        }
    }
}
