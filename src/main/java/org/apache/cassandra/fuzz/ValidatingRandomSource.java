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

/**
 * Determinism-debugging wrapper around {@link RandomSource} that records every RNG draw
 * (including {@link #fork()} stream IDs and optional caller stack traces) during one run
 * and asserts exact replay parity on a second run, pinpointing the exact call where
 * non-determinism first diverged.
 */
public final class ValidatingRandomSource implements RandomSource {
    private static final int HEADER_MAGIC = 0x43465652; // "CFVR"
    private static final byte HEADER_VERSION = 1;

    private final RandomSource delegate;
    private final int streamId;
    private final AtomicInteger nextStreamId;
    private final Handler handler;
    private long counter;

    private ValidatingRandomSource(RandomSource delegate, int streamId, AtomicInteger nextStreamId, Handler handler) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.streamId = streamId;
        this.nextStreamId = nextStreamId;
        this.handler = handler;
    }

    public static ValidatingRandomSource recording(DataOutputStream out, RandomSource delegate) {
        return recording(out, delegate, false);
    }

    public static ValidatingRandomSource recording(
            DataOutputStream out, RandomSource delegate, boolean recordStackTrace) {
        Objects.requireNonNull(out, "out");
        Objects.requireNonNull(delegate, "delegate");
        try {
            out.writeInt(HEADER_MAGIC);
            out.writeByte(HEADER_VERSION);
            out.writeBoolean(recordStackTrace);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write ValidatingRandomSource header", e);
        }
        return new ValidatingRandomSource(
                delegate, 0, new AtomicInteger(1), new RecordingHandler(out, recordStackTrace));
    }

    public static ValidatingRandomSource replaying(DataInputStream in, RandomSource delegate) {
        Objects.requireNonNull(in, "in");
        Objects.requireNonNull(delegate, "delegate");
        boolean recordStackTrace;
        try {
            int magic = in.readInt();
            if (magic != HEADER_MAGIC) {
                throw new IllegalArgumentException(String.format(
                        "Invalid ValidatingRandomSource stream header magic: expected 0x%08X, got 0x%08X",
                        HEADER_MAGIC, magic));
            }
            byte version = in.readByte();
            if (version != HEADER_VERSION) {
                throw new IllegalArgumentException("Unsupported ValidatingRandomSource stream version: expected "
                        + HEADER_VERSION + ", got " + version);
            }
            recordStackTrace = in.readBoolean();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read ValidatingRandomSource header", e);
        }
        return new ValidatingRandomSource(
                delegate, 0, new AtomicInteger(1), new ReplayingHandler(in, recordStackTrace));
    }

    @Override
    public RandomSource fork() {
        int childStreamId = nextStreamId.getAndIncrement();
        handler.recordOrValidate(this, "fork", Integer.toString(childStreamId));
        return new ValidatingRandomSource(delegate.fork(), childStreamId, nextStreamId, handler);
    }

    @Override
    public void nextBytes(byte[] bytes) {
        delegate.nextBytes(bytes);
        handler.recordOrValidate(this, "nextBytes:" + bytes.length, Arrays.toString(bytes));
    }

    @Override
    public boolean nextBoolean() {
        boolean v = delegate.nextBoolean();
        handler.recordOrValidate(this, "nextBoolean", Boolean.toString(v));
        return v;
    }

    @Override
    public int nextInt() {
        int v = delegate.nextInt();
        handler.recordOrValidate(this, "nextInt", Integer.toString(v));
        return v;
    }

    @Override
    public int nextInt(int bound) {
        int v = delegate.nextInt(bound);
        handler.recordOrValidate(this, "nextInt(" + bound + ")", Integer.toString(v));
        return v;
    }

    @Override
    public int nextInt(int origin, int bound) {
        int v = delegate.nextInt(origin, bound);
        handler.recordOrValidate(this, "nextInt(" + origin + "," + bound + ")", Integer.toString(v));
        return v;
    }

    @Override
    public long nextLong() {
        long v = delegate.nextLong();
        handler.recordOrValidate(this, "nextLong", Long.toString(v));
        return v;
    }

    @Override
    public long nextLong(long bound) {
        long v = delegate.nextLong(bound);
        handler.recordOrValidate(this, "nextLong(" + bound + ")", Long.toString(v));
        return v;
    }

    @Override
    public long nextLong(long origin, long bound) {
        long v = delegate.nextLong(origin, bound);
        handler.recordOrValidate(this, "nextLong(" + origin + "," + bound + ")", Long.toString(v));
        return v;
    }

    @Override
    public float nextFloat() {
        float v = delegate.nextFloat();
        handler.recordOrValidate(this, "nextFloat", Float.toString(v));
        return v;
    }

    @Override
    public float nextFloat(float bound) {
        float v = delegate.nextFloat(bound);
        handler.recordOrValidate(this, "nextFloat(" + bound + ")", Float.toString(v));
        return v;
    }

    @Override
    public float nextFloat(float origin, float bound) {
        float v = delegate.nextFloat(origin, bound);
        handler.recordOrValidate(this, "nextFloat(" + origin + "," + bound + ")", Float.toString(v));
        return v;
    }

    @Override
    public double nextDouble() {
        double v = delegate.nextDouble();
        handler.recordOrValidate(this, "nextDouble", Double.toString(v));
        return v;
    }

    @Override
    public double nextDouble(double bound) {
        double v = delegate.nextDouble(bound);
        handler.recordOrValidate(this, "nextDouble(" + bound + ")", Double.toString(v));
        return v;
    }

    @Override
    public double nextDouble(double origin, double bound) {
        double v = delegate.nextDouble(origin, bound);
        handler.recordOrValidate(this, "nextDouble(" + origin + "," + bound + ")", Double.toString(v));
        return v;
    }

    @Override
    public double nextGaussian() {
        double v = delegate.nextGaussian();
        handler.recordOrValidate(this, "nextGaussian", Double.toString(v));
        return v;
    }

    @Override
    public double nextGaussian(double mean, double stddev) {
        double v = delegate.nextGaussian(mean, stddev);
        handler.recordOrValidate(this, "nextGaussian(" + mean + "," + stddev + ")", Double.toString(v));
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

    private interface Handler {
        void recordOrValidate(ValidatingRandomSource source, String op, String result);
    }

    private static final class RecordingHandler implements Handler {
        private final DataOutputStream out;
        private final boolean recordStackTrace;

        private RecordingHandler(DataOutputStream out, boolean recordStackTrace) {
            this.out = out;
            this.recordStackTrace = recordStackTrace;
        }

        @Override
        public void recordOrValidate(ValidatingRandomSource source, String op, String result) {
            synchronized (out) {
                try {
                    out.writeInt(source.streamId);
                    out.writeLong(source.counter++);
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
    }

    private static final class ReplayingHandler implements Handler {
        private final DataInputStream in;
        private final boolean recordStackTrace;

        private ReplayingHandler(DataInputStream in, boolean recordStackTrace) {
            this.in = in;
            this.recordStackTrace = recordStackTrace;
        }

        @Override
        public void recordOrValidate(ValidatingRandomSource source, String op, String result) {
            synchronized (in) {
                try {
                    int expectedStreamId = in.readInt();
                    long expectedCounter = in.readLong();
                    String expectedOp = in.readUTF();
                    String expectedResult = in.readUTF();
                    String expectedStack = recordStackTrace ? in.readUTF() : null;
                    long actualCounter = source.counter++;
                    if (expectedStreamId != source.streamId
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
                                .append(source.streamId)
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
    }
}
