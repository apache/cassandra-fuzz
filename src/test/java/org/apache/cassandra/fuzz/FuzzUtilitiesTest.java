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

import static org.apache.cassandra.fuzz.Property.qt;
import static org.apache.cassandra.fuzz.Stateful.commands;
import static org.apache.cassandra.fuzz.Stateful.stateful;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.Test;

class FuzzUtilitiesTest {

    @Test
    void genCombinatorsFilterUniqueCached() {
        RandomSource rs = RandomSource.create(1L);

        Gen<Integer> bounded = Gens.ints().between(0, 10).boxed().filter(50, v -> v >= 5);
        for (int i = 0; i < 20; i++) {
            assertThat(bounded.next(rs)).isBetween(5, 10);
        }
        assertThatThrownBy(() -> Gens.constant(1).filter(5, v -> v == 2).next(rs))
                .isInstanceOf(IllegalStateException.class);

        IntGen boundedInt = Gens.ints().between(0, 10).filter(50, v -> v % 2 == 0);
        for (int i = 0; i < 20; i++) {
            assertThat(boundedInt.nextInt(rs) % 2).isZero();
        }
        assertThatThrownBy(() -> Gens.ints().of(1).filter(3, v -> v == 2).nextInt(rs))
                .isInstanceOf(IllegalStateException.class);

        LongGen boundedLong = Gens.longs().between(0, 10).filter(50, v -> v % 2 == 0);
        for (int i = 0; i < 20; i++) {
            assertThat(boundedLong.nextLong(rs) % 2).isZero();
        }
        assertThatThrownBy(() -> Gens.longs().of(1).filter(3, v -> v == 2).nextLong(rs))
                .isInstanceOf(IllegalStateException.class);

        Gen<Integer> unique = Gens.ints().between(1, 5).boxed().unique(100);
        Set<Integer> seen = new HashSet<>();
        for (int i = 0; i < 5; i++) {
            assertThat(seen.add(unique.next(rs))).isTrue();
        }
        assertThatThrownBy(() -> unique.next(rs)).isInstanceOf(IllegalStateException.class);

        IntGen uniqueInt = Gens.ints().between(1, 4).unique(100);
        Set<Integer> seenInts = new HashSet<>();
        for (int i = 0; i < 4; i++) {
            assertThat(seenInts.add(uniqueInt.nextInt(rs))).isTrue();
        }
        assertThatThrownBy(() -> uniqueInt.nextInt(rs)).isInstanceOf(IllegalStateException.class);

        LongGen uniqueLong = Gens.longs().between(1, 4).unique(100);
        Set<Long> seenLongs = new HashSet<>();
        for (int i = 0; i < 4; i++) {
            assertThat(seenLongs.add(uniqueLong.nextLong(rs))).isTrue();
        }
        assertThatThrownBy(() -> uniqueLong.nextLong(rs)).isInstanceOf(IllegalStateException.class);

        AtomicInteger calls = new AtomicInteger();
        Gen<Integer> cached = ((Gen<Integer>) r -> calls.incrementAndGet()).cached();
        assertThat(cached.next(rs)).isEqualTo(1);
        assertThat(cached.next(rs)).isEqualTo(1);
        assertThat(calls.get()).isEqualTo(1);

        IntGen cachedInt = Gens.ints().all().cached();
        int firstInt = cachedInt.nextInt(rs);
        assertThat(cachedInt.nextInt(rs)).isEqualTo(firstInt);

        LongGen cachedLong = Gens.longs().all().cached();
        long firstLong = cachedLong.nextLong(rs);
        assertThat(cachedLong.nextLong(rs)).isEqualTo(firstLong);
    }

    @Test
    void singleElementPickAndRandomWeights() {
        RandomSource rs = RandomSource.create(2L);
        assertThat(Gens.pick(List.of("only")).next(rs)).isEqualTo("only");
        assertThat(Gens.pickInt(42).nextInt(rs)).isEqualTo(42);
        assertThat(Gens.randomWeights(new int[] {7}).next(rs).nextInt(rs)).isEqualTo(7);
        assertThat(Gens.randomWeights(new long[] {9L}).next(rs).nextLong(rs)).isEqualTo(9L);
        assertThat(Gens.randomWeights(new String[] {"a"}).next(rs).next(rs)).isEqualTo("a");
        assertThat(Gens.randomWeights(List.of("b")).next(rs).next(rs)).isEqualTo("b");
    }

    @Test
    void byteArraysByteBuffersMapsAndSubsets() {
        RandomSource rs = RandomSource.create(3L);

        Gen<byte[]> byteGen = Gens.bytes().ofLengthBetween(4, 16);
        for (int i = 0; i < 20; i++) {
            assertThat(byteGen.next(rs).length).isBetween(4, 16);
        }
        assertThat(Gens.bytes().ofLength(8).next(rs)).hasSize(8);
        assertThat(Gens.bytes().ofLength(Gens.ints().between(2, 6)).next(rs).length)
                .isBetween(2, 6);

        ByteBuffer heap = Gens.byteBuffers().heap(4, 8).next(rs);
        assertThat(heap.isDirect()).isFalse();
        assertThat(heap.isReadOnly()).isFalse();
        assertThat(heap.remaining()).isBetween(4, 8);

        ByteBuffer roHeap = Gens.byteBuffers().readOnlyHeap(4, 8).next(rs);
        assertThat(roHeap.isDirect()).isFalse();
        assertThat(roHeap.isReadOnly()).isTrue();

        ByteBuffer direct = Gens.byteBuffers().direct(4, 8).next(rs);
        assertThat(direct.isDirect()).isTrue();
        assertThat(direct.isReadOnly()).isFalse();

        ByteBuffer roDirect = Gens.byteBuffers().readOnlyDirect(4, 8).next(rs);
        assertThat(roDirect.isDirect()).isTrue();
        assertThat(roDirect.isReadOnly()).isTrue();

        Gen<ByteBuffer> anyBuf = Gens.byteBuffers().anyType(1, 10);
        for (int i = 0; i < 40; i++) {
            assertThat(anyBuf.next(rs).remaining()).isBetween(1, 10);
        }

        Gen<Map<Integer, String>> mapGen = Gens.maps(
                        Gens.ints().between(0, 100).boxed(),
                        Gens.strings().asciiVisible().ofLength(4))
                .ofSizeBetween(2, 6);
        for (int i = 0; i < 20; i++) {
            Map<Integer, String> m = mapGen.next(rs);
            assertThat(m.size()).isBetween(2, 6);
        }
        Gen<Map<Integer, String>> mapByIntGen = Gens.maps(
                        Gens.ints().between(0, 100).boxed(), Gens.constant("v"))
                .ofSize(Gens.ints().between(1, 4));
        for (int i = 0; i < 10; i++) {
            assertThat(mapByIntGen.next(rs).size()).isBetween(1, 4);
        }
        Gen<Map<Integer, String>> impossibleMap =
                Gens.maps(Gens.ints().between(0, 1).boxed(), Gens.constant("v")).ofSize(5);
        assertThatThrownBy(() -> impossibleMap.next(rs)).isInstanceOf(IllegalStateException.class);

        List<String> source = new ArrayList<>(List.of("a", "b", "c", "d", "e"));
        Gen<List<String>> subsetGen = Gens.subsets(source).ofLengthBetween(1, 4);
        source.clear();
        List<String> expectedSource = List.of("a", "b", "c", "d", "e");
        for (int i = 0; i < 20; i++) {
            List<String> sub = subsetGen.next(rs);
            assertThat(sub.size()).isBetween(1, 4);
            assertThat(new HashSet<>(sub)).hasSize(sub.size());
            assertThat(expectedSource).containsAll(sub);
        }
        assertThat(Gens.subsets(expectedSource).ofLength(0).next(rs)).isEmpty();
        assertThat(Gens.subsets(expectedSource).ofLength(5).next(rs))
                .containsExactlyInAnyOrderElementsOf(expectedSource);
        assertThat(Gens.subsets(expectedSource)
                        .ofLength(Gens.ints().between(2, 3))
                        .next(rs)
                        .size())
                .isBetween(2, 3);
        assertThatThrownBy(() -> Gens.subsets(expectedSource).ofLength(-1).next(rs))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.subsets(expectedSource).ofLength(6).next(rs))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(Gens.subsets(List.of()).ofLength(0).next(rs)).isEmpty();
        assertThatThrownBy(() -> Gens.subsets(List.of()).ofLength(1).next(rs))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.subsets(List.of()).ofLength(-1).next(rs))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void stringsUuidsInetBigNumbersInstantsDurations() {
        RandomSource rs = RandomSource.create(4L);

        String asciiVis = Gens.strings().asciiVisible().ofLengthBetween(5, 10).next(rs);
        assertThat(asciiVis.length()).isBetween(5, 10);
        assertThat(asciiVis.chars()).allMatch(c -> c >= 33 && c <= 126);

        String utf8 = Gens.strings().utf8().ofLengthBetween(5, 20).next(rs);
        assertThat(utf8.length()).isBetween(5, 20);
        for (int i = 0; i < utf8.length(); i++) {
            char c = utf8.charAt(i);
            assertThat(Character.isSurrogate(c)).isFalse();
        }

        String id = Gens.strings().identifier().ofLengthBetween(3, 12).next(rs);
        assertThat(id).matches("[a-zA-Z0-9_]{3,12}");

        String sym = Gens.strings().symbol().ofLengthBetween(3, 12).next(rs);
        assertThat(sym).matches("[a-zA-Z][a-zA-Z0-9_]{2,11}");

        for (int i = 0; i < 20; i++) {
            String dns = Gens.strings().dnsDomainName().next(rs);
            assertThat(dns.length()).isBetween(1, 253);
            for (String label : dns.split("\\.", -1)) {
                assertThat(label.length()).isBetween(1, 63);
                assertThat(label).doesNotStartWith("-").doesNotEndWith("-");
            }
        }

        UUID v4 = Gens.uuids().random().next(rs);
        assertThat(v4.version()).isEqualTo(4);
        assertThat(v4.variant()).isEqualTo(2);

        UUID v1 = Gens.uuids().timeBased().next(rs);
        assertThat(v1.version()).isEqualTo(1);
        assertThat(v1.variant()).isEqualTo(2);

        assertThat(Gens.inetAddresses().ipv4().next(rs)).isInstanceOf(Inet4Address.class);
        assertThat(Gens.inetAddresses().ipv6().next(rs)).isInstanceOf(Inet6Address.class);
        InetAddress anyIp = Gens.inetAddresses().all().next(rs);
        assertThat(anyIp).isNotNull();

        BigInteger bi = Gens.bigIntegers().ofBitsBetween(0, 64).next(rs);
        assertThat(bi.bitLength()).isLessThanOrEqualTo(64);
        BigDecimal bd = Gens.bigDecimals().all().next(rs);
        assertThat(bd).isNotNull();

        Instant minInst = Instant.parse("2020-01-01T00:00:00Z");
        Instant maxInst = Instant.parse("2025-01-01T00:00:00Z");
        Instant inst = Gens.instants().between(minInst, maxInst).next(rs);
        assertThat(inst).isBetween(minInst, maxInst);
        assertThat(Gens.instants().all().next(rs)).isNotNull();

        Duration dur = Gens.durations().between(10, 100, TimeUnit.MILLISECONDS).next(rs);
        assertThat(dur).isBetween(Duration.ofMillis(10), Duration.ofMillis(100));
    }

    @Test
    void distributionsWalkChoicesAndRandomSourceHelpers() {
        RandomSource rs = RandomSource.create(5L);

        IntGen pow2 = Gens.ints().powersOfTwo(10, 16);
        for (int i = 0; i < 30; i++) {
            int v = pow2.nextInt(rs);
            assertThat(v).isBetween(1024, 65536);
            assertThat(Integer.bitCount(v)).isEqualTo(1);
        }

        IntGen log2Int = Gens.ints().log2Uniform(1, 10_000);
        LongGen log2Long = Gens.longs().log2Uniform(1, 100_000L);
        for (int i = 0; i < 30; i++) {
            assertThat(log2Int.nextInt(rs)).isBetween(1, 10_000);
            assertThat(log2Long.nextLong(rs)).isBetween(1L, 100_000L);
            assertThat(rs.nextQuantizedLog2UniformLong(1, 1024, 5)).isBetween(1L, 1024L);
            assertThat(rs.nextQuantizedLog2UniformFloat(5)).isGreaterThan(0f).isLessThanOrEqualTo(1f);
        }

        Optional<Integer> evenPick = rs.pick(List.of(1, 2, 3, 4, 5), x -> x % 2 == 0);
        assertThat(evenPick).isPresent().get().isIn(2, 4);
        assertThat(rs.pick(List.of(1, 3, 5), x -> x % 2 == 0)).isEmpty();

        LongGen walk = Gens.randomWalk(10, 1000).next(rs);
        for (int i = 0; i < 50; i++) {
            assertThat(walk.nextLong(rs)).isBetween(10L, 1000L);
        }

        Choices<String> choices = Gens.choices().weighted(new String[] {"a", "b", "c"}, new float[] {1f, 2f, 3f});
        assertThat(choices.size()).isEqualTo(3);
        Choices<String> withoutB = choices.without("b");
        assertThat(withoutB.size()).isEqualTo(2);
        for (int i = 0; i < 30; i++) {
            assertThat(withoutB.next(rs)).isIn("a", "c");
        }
        Choices<String> randomChoicesMeta =
                Gens.choices().random(new String[] {"x", "y"}).next(rs);
        assertThat(randomChoicesMeta.next(rs)).isIn("x", "y");
        Choices<String> biasedChoicesMeta = Gens.choices()
                .random(new String[] {"x", "y"}, new float[] {1f, 4f})
                .next(rs);
        assertThat(biasedChoicesMeta.next(rs)).isIn("x", "y");
        assertThat(Gens.choices().uniform("only").next(rs)).isEqualTo("only");
        assertThatThrownBy(() -> Gens.choices().random(new String[0])).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.choices().random(new String[] {"a"}, new float[] {1f, 2f}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void propertyForAllPrimitiveOverloadsAndLoggingCommand() {
        qt().withExamples(10).forAll(Gens.ints().between(1, 5)).check(i -> assertThat(i)
                .isBetween(1, 5));
        qt().withExamples(10).forAll(Gens.longs().between(1, 5)).check(l -> assertThat(l)
                .isBetween(1L, 5L));
        qt().withExamples(10)
                .forAll(Gens.ints().between(1, 3), Gens.longs().between(10, 20))
                .check((i, l) -> {
                    assertThat(i).isBetween(1, 3);
                    assertThat(l).isBetween(10L, 20L);
                });

        List<String> logs = new ArrayList<>();
        stateful()
                .withExamples(2)
                .withSteps(5)
                .check(commands(() -> ignore -> new AtomicInteger())
                        .add((rs, state) -> new Stateful.SimpleCommand<>("inc", AtomicInteger::incrementAndGet))
                        .commandsTransformer(Stateful.LoggingCommand.factory(logs::add))
                        .build());
        assertThat(logs).anyMatch(s -> s.startsWith("Starting command: inc"));
        assertThat(logs).anyMatch(s -> s.startsWith("Completed command in "));
    }

    @Test
    void validatingRandomSourceRecordsReplaysAndDetectsDivergence() {
        for (boolean recordStackTrace : new boolean[] {false, true}) {
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            RandomSource rec = ValidatingRandomSource.recording(
                    new DataOutputStream(buf), RandomSource.create(99L), recordStackTrace);
            int a1 = rec.nextInt(100);
            RandomSource recFork = rec.fork();
            long b1 = recFork.nextLong();
            RandomSource recNestedFork = recFork.fork();
            int n1 = recNestedFork.nextInt();
            boolean c1 = rec.nextBoolean();

            // Exact replay succeeds without passing recordStackTrace (self-describing header)
            RandomSource rep = ValidatingRandomSource.replaying(
                    new DataInputStream(new ByteArrayInputStream(buf.toByteArray())), RandomSource.create(99L));
            assertThat(rep.nextInt(100)).isEqualTo(a1);
            RandomSource repFork = rep.fork();
            assertThat(repFork.nextLong()).isEqualTo(b1);
            RandomSource repNestedFork = repFork.fork();
            assertThat(repNestedFork.nextInt()).isEqualTo(n1);
            assertThat(rep.nextBoolean()).isEqualTo(c1);

            // Divergent replay fails with diagnostic message (including stack traces iff recorded)
            RandomSource bad = ValidatingRandomSource.replaying(
                    new DataInputStream(new ByteArrayInputStream(buf.toByteArray())), RandomSource.create(99L));
            assertThat(bad.nextInt(100)).isEqualTo(a1);
            var assertion = assertThatThrownBy(bad::nextBoolean)
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("Non-deterministic RNG divergence");
            if (recordStackTrace) {
                assertion.hasMessageContaining("Expected stack:").hasMessageContaining("Actual stack:");
            } else {
                assertion.hasMessageNotContaining("Expected stack:");
            }
        }
    }

    @Test
    void validatingRandomSourceRejectsInvalidHeader() throws Exception {
        // Empty / truncated stream
        assertThatThrownBy(() -> ValidatingRandomSource.replaying(
                        new DataInputStream(new ByteArrayInputStream(new byte[0])), RandomSource.create(1L)))
                .isInstanceOf(UncheckedIOException.class)
                .hasMessageContaining("header");

        // Truncated mid-header (magic only, missing version & flag)
        ByteArrayOutputStream truncated = new ByteArrayOutputStream();
        new DataOutputStream(truncated).writeInt(0x43465652);
        assertThatThrownBy(() -> ValidatingRandomSource.replaying(
                        new DataInputStream(new ByteArrayInputStream(truncated.toByteArray())),
                        RandomSource.create(1L)))
                .isInstanceOf(UncheckedIOException.class)
                .hasMessageContaining("header");

        // Invalid magic
        ByteArrayOutputStream badMagic = new ByteArrayOutputStream();
        DataOutputStream badMagicOut = new DataOutputStream(badMagic);
        badMagicOut.writeInt(0xDEADBEEF);
        badMagicOut.writeByte(1);
        badMagicOut.writeBoolean(false);
        assertThatThrownBy(() -> ValidatingRandomSource.replaying(
                        new DataInputStream(new ByteArrayInputStream(badMagic.toByteArray())), RandomSource.create(1L)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("magic");

        // Unsupported version
        ByteArrayOutputStream badVersion = new ByteArrayOutputStream();
        DataOutputStream badVersionOut = new DataOutputStream(badVersion);
        badVersionOut.writeInt(0x43465652);
        badVersionOut.writeByte(99);
        badVersionOut.writeBoolean(false);
        assertThatThrownBy(() -> ValidatingRandomSource.replaying(
                        new DataInputStream(new ByteArrayInputStream(badVersion.toByteArray())),
                        RandomSource.create(1L)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version");
    }

    @Test
    void validatingRandomSourceAsJdkRandomCrossesValidationSeam() {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        RandomSource rec = ValidatingRandomSource.recording(new DataOutputStream(buf), RandomSource.create(77L));
        List<Integer> recList = new ArrayList<>(List.of(1, 2, 3, 4, 5));
        java.util.Collections.shuffle(recList, rec.asJdkRandom());
        double d1 = rec.asJdkRandom().nextDouble();

        // Exact replay through asJdkRandom() succeeds and matches
        RandomSource rep = ValidatingRandomSource.replaying(
                new DataInputStream(new ByteArrayInputStream(buf.toByteArray())), RandomSource.create(77L));
        List<Integer> repList = new ArrayList<>(List.of(1, 2, 3, 4, 5));
        java.util.Collections.shuffle(repList, rep.asJdkRandom());
        assertThat(repList).isEqualTo(recList);
        assertThat(rep.asJdkRandom().nextDouble()).isEqualTo(d1);

        // Divergent call through asJdkRandom() is detected instead of silently bypassed
        RandomSource bad = ValidatingRandomSource.replaying(
                new DataInputStream(new ByteArrayInputStream(buf.toByteArray())), RandomSource.create(77L));
        assertThatThrownBy(() -> bad.asJdkRandom().nextLong())
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("Non-deterministic RNG divergence");
    }

    @Test
    void defaultAsJdkRandomDelegatesAllMethodsToCustomRandomSource() {
        List<String> calls = new ArrayList<>();
        RandomSource delegate = RandomSource.create(123L);
        RandomSource custom = new RandomSource() {
            @Override
            public void nextBytes(byte[] bytes) {
                calls.add("nextBytes");
                delegate.nextBytes(bytes);
            }

            @Override
            public boolean nextBoolean() {
                calls.add("nextBoolean");
                return delegate.nextBoolean();
            }

            @Override
            public int nextInt() {
                calls.add("nextInt");
                return delegate.nextInt();
            }

            @Override
            public int nextInt(int bound) {
                calls.add("nextInt(bound)");
                return delegate.nextInt(bound);
            }

            @Override
            public int nextInt(int origin, int bound) {
                calls.add("nextInt(origin,bound)");
                return delegate.nextInt(origin, bound);
            }

            @Override
            public long nextLong() {
                calls.add("nextLong");
                return delegate.nextLong();
            }

            @Override
            public long nextLong(long bound) {
                calls.add("nextLong(bound)");
                return delegate.nextLong(bound);
            }

            @Override
            public long nextLong(long origin, long bound) {
                calls.add("nextLong(origin,bound)");
                return delegate.nextLong(origin, bound);
            }

            @Override
            public float nextFloat() {
                calls.add("nextFloat");
                return delegate.nextFloat();
            }

            @Override
            public float nextFloat(float bound) {
                calls.add("nextFloat(bound)");
                return delegate.nextFloat(bound);
            }

            @Override
            public float nextFloat(float origin, float bound) {
                calls.add("nextFloat(origin,bound)");
                return delegate.nextFloat(origin, bound);
            }

            @Override
            public double nextDouble() {
                calls.add("nextDouble");
                return delegate.nextDouble();
            }

            @Override
            public double nextDouble(double bound) {
                calls.add("nextDouble(bound)");
                return delegate.nextDouble(bound);
            }

            @Override
            public double nextDouble(double origin, double bound) {
                calls.add("nextDouble(origin,bound)");
                return delegate.nextDouble(origin, bound);
            }

            @Override
            public double nextGaussian() {
                calls.add("nextGaussian");
                return delegate.nextGaussian();
            }

            @Override
            public double nextGaussian(double mean, double stddev) {
                calls.add("nextGaussian(mean,stddev)");
                return delegate.nextGaussian(mean, stddev);
            }
        };

        RandomGenerator jdk = custom.asJdkRandom();
        jdk.nextBytes(new byte[4]);
        jdk.nextBoolean();
        jdk.nextInt();
        jdk.nextInt(10);
        jdk.nextInt(1, 10);
        jdk.nextLong();
        jdk.nextLong(10L);
        jdk.nextLong(1L, 10L);
        jdk.nextFloat();
        jdk.nextFloat(1.0f);
        jdk.nextFloat(0.5f, 1.0f);
        jdk.nextDouble();
        jdk.nextDouble(1.0);
        jdk.nextDouble(0.5, 1.0);
        jdk.nextGaussian();
        jdk.nextGaussian(0.0, 1.0);

        assertThat(calls)
                .containsExactly(
                        "nextBytes",
                        "nextBoolean",
                        "nextInt",
                        "nextInt(bound)",
                        "nextInt(origin,bound)",
                        "nextLong",
                        "nextLong(bound)",
                        "nextLong(origin,bound)",
                        "nextFloat",
                        "nextFloat(bound)",
                        "nextFloat(origin,bound)",
                        "nextDouble",
                        "nextDouble(bound)",
                        "nextDouble(origin,bound)",
                        "nextGaussian",
                        "nextGaussian(mean,stddev)");
    }
}
