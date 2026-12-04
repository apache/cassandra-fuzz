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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class DistributionsTest {
    @Test
    void pickMapRespectsWeightsAndValidatesInputs() {
        LinkedHashMap<String, Integer> weights = new LinkedHashMap<>();
        weights.put("heavy", 10);
        weights.put("light", 1);
        weights.put("never", 0);

        Gen<String> gen = Gens.pick(weights);
        RandomSource rs = RandomSource.create(12345L);
        int heavy = 0;
        int light = 0;
        int never = 0;
        for (int i = 0; i < 11_000; i++) {
            String value = gen.next(rs);
            switch (value) {
                case "heavy" -> heavy++;
                case "light" -> light++;
                case "never" -> never++;
                default -> throw new AssertionError("Unexpected value: " + value);
            }
        }
        assertThat(never).isZero();
        assertThat(heavy).isGreaterThan(light * 5);
        assertThat(light).isGreaterThan(500);

        LinkedHashMap<String, Integer> single = new LinkedHashMap<>();
        single.put("only", 3);
        assertThat(Gens.pick(single).next(rs)).isEqualTo("only");

        LinkedHashMap<String, Integer> singleNullKey = new LinkedHashMap<>();
        singleNullKey.put(null, 3);
        assertThat(Gens.pick(singleNullKey).next(rs)).isNull();

        LinkedHashMap<String, Integer> multiNullKey = new LinkedHashMap<>();
        multiNullKey.put(null, 3);
        multiNullKey.put("never", 0);
        assertThat(Gens.pick(multiNullKey).next(rs)).isNull();

        LinkedHashMap<String, Integer> allZero = new LinkedHashMap<>();
        allZero.put("a", 0);
        allZero.put("b", 0);
        assertThatThrownBy(() -> Gens.pick(allZero)).isInstanceOf(IllegalArgumentException.class);

        LinkedHashMap<String, Integer> singleZero = new LinkedHashMap<>();
        singleZero.put("a", 0);
        assertThatThrownBy(() -> Gens.pick(singleZero)).isInstanceOf(IllegalArgumentException.class);

        LinkedHashMap<String, Integer> negative = new LinkedHashMap<>();
        negative.put("a", 5);
        negative.put("b", -1);
        assertThatThrownBy(() -> Gens.pick(negative)).isInstanceOf(IllegalArgumentException.class);

        Map<String, Integer> unordered = new HashMap<>();
        unordered.put("a", 1);
        assertThatThrownBy(() -> Gens.pick(unordered)).isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> Gens.pick((Map<String, Integer>) null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.pick(new LinkedHashMap<String, Integer>()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void pickZipfFavorsEarlyElementsAcrossAllOverloads() {
        RandomSource rs = RandomSource.create(42L);

        // List overload
        List<String> list = List.of("first", "second", "third", "fourth", "fifth");
        Gen<String> listGen = Gens.pickZipf(list);
        int[] listCounts = new int[list.size()];
        for (int i = 0; i < 20_000; i++) {
            listCounts[list.indexOf(listGen.next(rs))]++;
        }
        assertStrictlyDecreasingAndPositive(listCounts);

        // int[] overload
        int[] ints = {10, 20, 30, 40, 50};
        IntGen intGen = Gens.pickZipf(ints);
        int[] intCounts = new int[ints.length];
        for (int i = 0; i < 20_000; i++) {
            int val = intGen.nextInt(rs);
            intCounts[(val / 10) - 1]++;
        }
        assertStrictlyDecreasingAndPositive(intCounts);

        // long[] overload
        long[] longs = {100L, 200L, 300L, 400L, 500L};
        LongGen longGen = Gens.pickZipf(longs);
        int[] longCounts = new int[longs.length];
        for (int i = 0; i < 20_000; i++) {
            long val = longGen.nextLong(rs);
            longCounts[(int) (val / 100L) - 1]++;
        }
        assertStrictlyDecreasingAndPositive(longCounts);

        // Large array (> 1024 elements, where Math.pow(2, n) would overflow)
        int[] large = new int[2048];
        for (int i = 0; i < large.length; i++) large[i] = i;
        IntGen largeGen = Gens.pickZipf(large);
        for (int i = 0; i < 1000; i++) {
            assertThat(largeGen.nextInt(rs)).isBetween(0, large.length - 1);
        }

        // Single-element and empty edge cases
        assertThat(Gens.pickZipf(List.of("solo")).next(rs)).isEqualTo("solo");
        assertThat(Gens.pickZipf(new int[] {7}).nextInt(rs)).isEqualTo(7);
        assertThat(Gens.pickZipf(new long[] {9L}).nextLong(rs)).isEqualTo(9L);

        assertThatThrownBy(() -> Gens.pickZipf((List<String>) null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.pickZipf(List.<String>of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.pickZipf((int[]) null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.pickZipf(new int[0])).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.pickZipf((long[]) null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.pickZipf(new long[0])).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void mixedDistributionDoesNotCaptureOuterRandomSource() {
        List<String> list = List.of("a", "b", "c", "d", "e");
        int[] intArray = {1, 2, 3, 4, 5};

        Gen<Gen<String>> listDistro = Gens.mixedDistribution(list);
        Gen<IntGen> intArrayDistro = Gens.mixedDistribution(intArray);
        Gen<IntGen> smallIntRange = Gens.mixedDistribution(10, 20);
        Gen<IntGen> largeIntRange = Gens.mixedDistribution(0, 10_000);
        Gen<IntGen> bucketedIntRange = Gens.mixedDistribution(0, 1000, 5);
        Gen<LongGen> smallLongRange = Gens.mixedDistribution(100L, 110L);
        Gen<LongGen> largeLongRange = Gens.mixedDistribution(0L, 10_000L);

        for (long seed = 1; seed <= 40; seed++) {
            assertNoCapturedOuterRs(listDistro, seed);
            assertNoCapturedOuterRsInt(intArrayDistro, seed);
            assertNoCapturedOuterRsInt(smallIntRange, seed);
            assertNoCapturedOuterRsInt(largeIntRange, seed);
            assertNoCapturedOuterRsInt(bucketedIntRange, seed);
            assertNoCapturedOuterRsLong(smallLongRange, seed);
            assertNoCapturedOuterRsLong(largeLongRange, seed);
        }
    }

    @Test
    void mixedDistributionHalfOpenRangeBounds() {
        // Small int ranges including edge sizes 1, 2, 200, 201
        assertIntRangeBounds(Gens.mixedDistribution(0, 1), 0, 1);
        assertIntRangeBounds(Gens.mixedDistribution(0, 2), 0, 2);
        assertIntRangeBounds(Gens.mixedDistribution(10, 12), 10, 12);
        assertIntRangeBounds(Gens.mixedDistribution(-5, -3), -5, -3);
        assertIntRangeBounds(Gens.mixedDistribution(0, 200), 0, 200);
        assertIntRangeBounds(Gens.mixedDistribution(0, 201), 0, 201);
        assertIntRangeBounds(Gens.mixedDistribution(0, Integer.MAX_VALUE), 0, Integer.MAX_VALUE);
        assertIntRangeBounds(
                Gens.mixedDistribution(Integer.MIN_VALUE, Integer.MAX_VALUE), Integer.MIN_VALUE, Integer.MAX_VALUE);

        // Bucketed int ranges
        assertIntRangeBounds(Gens.mixedDistribution(0, 1, 1), 0, 1);
        assertIntRangeBounds(Gens.mixedDistribution(0, 2, 1), 0, 2);
        assertIntRangeBounds(Gens.mixedDistribution(0, 2, 2), 0, 2);
        assertIntRangeBounds(Gens.mixedDistribution(10, 12, 2), 10, 12);
        assertIntRangeBounds(Gens.mixedDistribution(0, 1000, 10), 0, 1000);
        assertIntRangeBounds(
                Gens.mixedDistribution(Integer.MIN_VALUE, Integer.MAX_VALUE, 4), Integer.MIN_VALUE, Integer.MAX_VALUE);

        // IntDSL / LongDSL mixedDistribution entry points
        assertIntRangeBounds(Gens.ints().mixedDistribution(0, 100), 0, 100);
        assertIntRangeBounds(Gens.ints().mixedDistribution(0, 100, 4), 0, 100);
        assertLongRangeBounds(Gens.longs().mixedDistribution(0L, 100L), 0L, 100L);

        // Long ranges including edge sizes 1, 2, 200, 201, Long.MAX_VALUE
        assertLongRangeBounds(Gens.mixedDistribution(0L, 1L), 0L, 1L);
        assertLongRangeBounds(Gens.mixedDistribution(0L, 2L), 0L, 2L);
        assertLongRangeBounds(Gens.mixedDistribution(10L, 12L), 10L, 12L);
        assertLongRangeBounds(Gens.mixedDistribution(0L, 200L), 0L, 200L);
        assertLongRangeBounds(Gens.mixedDistribution(0L, 201L), 0L, 201L);
        assertLongRangeBounds(Gens.mixedDistribution(0L, Long.MAX_VALUE), 0L, Long.MAX_VALUE);

        // Invalid range validation
        assertThatThrownBy(() -> Gens.mixedDistribution(5, 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.mixedDistribution(6, 5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.mixedDistribution(5L, 5L)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.mixedDistribution(6L, 5L)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.mixedDistribution(Long.MIN_VALUE, Long.MAX_VALUE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.mixedDistribution(0, 10, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.mixedDistribution(0, 10, 11)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.mixedDistribution(5, 5, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.mixedDistribution(new int[0])).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void choicesOneOfAndRandomWeights() {
        RandomSource rs = RandomSource.create(99L);

        // Choices weighted with zero-weight option never picked
        Choices<String> weighted = Gens.choices().weighted(new String[] {"a", "zero", "b"}, new float[] {1f, 0f, 3f});
        int countA = 0;
        int countZero = 0;
        int countB = 0;
        for (int i = 0; i < 4000; i++) {
            switch (weighted.next(rs)) {
                case "a" -> countA++;
                case "zero" -> countZero++;
                case "b" -> countB++;
                default -> throw new AssertionError();
            }
        }
        assertThat(countZero).isZero();
        assertThat(countB).isGreaterThan(countA * 2);

        // Choices.without renormalizes and preserves remaining options
        Choices<String> withoutB = weighted.without("b");
        assertThat(withoutB.size()).isEqualTo(2);
        for (int i = 0; i < 200; i++) {
            assertThat(withoutB.next(rs)).isEqualTo("a");
        }
        assertThat(withoutB.without("missing")).isSameAs(withoutB);
        assertThatThrownBy(() -> Gens.choices().uniform("only").without("only"))
                .isInstanceOf(IllegalStateException.class);

        // Choices.random & bias
        Choices<String> random = Gens.choices().random(rs, new String[] {"x", "y", "z"});
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < 500; i++) seen.add(random.next(rs));
        assertThat(seen).contains("x", "y", "z");

        Choices<String> biased = Gens.choices().random(rs, new String[] {"x", "y"}, new float[] {0f, 1f});
        for (int i = 0; i < 100; i++) {
            assertThat(biased.next(rs)).isEqualTo("y");
        }

        // Choices.zipf (forward & reversed)
        Choices<String> zipf = Gens.choices().zipf("first", "second", "third", "fourth");
        int firstCount = 0;
        int fourthCount = 0;
        for (int i = 0; i < 4000; i++) {
            String pick = zipf.next(rs);
            if ("first".equals(pick)) firstCount++;
            else if ("fourth".equals(pick)) fourthCount++;
        }
        assertThat(firstCount).isGreaterThan(fourthCount * 2);

        Choices<String> reversedZipf = Gens.choices().zipfReversed("first", "second", "third", "fourth");
        int revFirst = 0;
        int revFourth = 0;
        for (int i = 0; i < 4000; i++) {
            String pick = reversedZipf.next(rs);
            if ("first".equals(pick)) revFirst++;
            else if ("fourth".equals(pick)) revFourth++;
        }
        assertThat(revFourth).isGreaterThan(revFirst * 2);
        Choices<String> zipfWithoutFirst = zipf.without("first");
        assertThat(zipfWithoutFirst.size()).isEqualTo(3);
        for (int i = 0; i < 200; i++) {
            assertThat(zipfWithoutFirst.next(rs)).isIn("second", "third", "fourth");
        }

        // Choices.medianBiased (median == 0 and 0 < median < size)
        Choices<Integer> medianZero = Gens.choices().medianBiased(0, 0, 1, 2, 3);
        int zeroHits = 0;
        for (int i = 0; i < 4000; i++) {
            if (medianZero.next(rs) == 0) zeroHits++;
        }
        // Expected probability for index 0 is 0.5 + 0.5/4 = 0.625
        assertThat(zeroHits).isBetween(2300, 2700);

        Choices<Integer> medianOne = Gens.choices().medianBiased(1, 0, 1, 2, 3);
        int lowHits = 0;
        for (int i = 0; i < 4000; i++) {
            if (medianOne.next(rs) == 0) lowHits++;
        }
        // Expected probability for index 0 (the sole element in [0, 1)) is 0.5
        assertThat(lowHits).isBetween(1800, 2200);
        assertThatThrownBy(() -> Gens.choices().medianBiased(-1, "a", "b"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Gens.choices().medianBiased(2, "a", "b")).isInstanceOf(IllegalArgumentException.class);

        // Choices.mixedDistribution
        Gen<Choices<String>> mixedChoices = Gens.choices().mixedDistribution("a", "b", "c", "d");
        for (int i = 0; i < 40; i++) {
            Choices<String> instance = mixedChoices.next(rs);
            assertThat(instance.size()).isEqualTo(4);
            assertThat(instance.next(rs)).isIn("a", "b", "c", "d");
            Choices<String> reduced = instance.without("a");
            assertThat(reduced.size()).isEqualTo(3);
            assertThat(reduced.next(rs)).isIn("b", "c", "d");
        }
        assertThat(Gens.choices().mixedDistribution("only").next(rs).next(rs)).isEqualTo("only");
        assertThatThrownBy(() -> Gens.choices().mixedDistribution()).isInstanceOf(IllegalArgumentException.class);

        // Gens.oneOf() builder
        Gen<String> oneOf = Gens.<String>oneOf()
                .add(10, Gens.constant("common"))
                .add(1, Gens.constant("rare"))
                .build();
        int common = 0;
        for (int i = 0; i < 1100; i++) {
            if ("common".equals(oneOf.next(rs))) common++;
        }
        assertThat(common).isGreaterThan(800);

        // Gens.randomWeights
        Gen<IntGen> rwInt = Gens.randomWeights(new int[] {1, 2, 3});
        IntGen innerRwInt = rwInt.next(rs);
        for (int i = 0; i < 200; i++) {
            assertThat(innerRwInt.nextInt(rs)).isIn(1, 2, 3);
        }
    }

    private static void assertStrictlyDecreasingAndPositive(int[] counts) {
        for (int i = 0; i < counts.length; i++) {
            assertThat(counts[i]).isPositive();
            if (i > 0) {
                assertThat(counts[i - 1]).isGreaterThan(counts[i]);
            }
        }
    }

    private static <T> void assertNoCapturedOuterRs(Gen<Gen<T>> outer, long seed) {
        RandomSource rs1 = RandomSource.create(seed);
        RandomSource rs1Ref = RandomSource.create(seed);
        Gen<T> inner = outer.next(rs1);
        outer.next(rs1Ref);

        RandomSource rs2a = RandomSource.create(seed + 10_000);
        RandomSource rs2b = RandomSource.create(seed + 10_000);
        List<T> drawA = new ArrayList<>();
        List<T> drawB = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            drawA.add(inner.next(rs2a));
            drawB.add(inner.next(rs2b));
        }
        assertThat(drawA).isEqualTo(drawB);
        assertThat(rs1.nextLong()).isEqualTo(rs1Ref.nextLong());
    }

    private static void assertNoCapturedOuterRsInt(Gen<IntGen> outer, long seed) {
        RandomSource rs1 = RandomSource.create(seed);
        RandomSource rs1Ref = RandomSource.create(seed);
        IntGen inner = outer.next(rs1);
        outer.next(rs1Ref);

        RandomSource rs2a = RandomSource.create(seed + 10_000);
        RandomSource rs2b = RandomSource.create(seed + 10_000);
        List<Integer> drawA = new ArrayList<>();
        List<Integer> drawB = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            drawA.add(inner.nextInt(rs2a));
            drawB.add(inner.nextInt(rs2b));
        }
        assertThat(drawA).isEqualTo(drawB);
        assertThat(rs1.nextLong()).isEqualTo(rs1Ref.nextLong());
    }

    private static void assertNoCapturedOuterRsLong(Gen<LongGen> outer, long seed) {
        RandomSource rs1 = RandomSource.create(seed);
        RandomSource rs1Ref = RandomSource.create(seed);
        LongGen inner = outer.next(rs1);
        outer.next(rs1Ref);

        RandomSource rs2a = RandomSource.create(seed + 10_000);
        RandomSource rs2b = RandomSource.create(seed + 10_000);
        List<Long> drawA = new ArrayList<>();
        List<Long> drawB = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            drawA.add(inner.nextLong(rs2a));
            drawB.add(inner.nextLong(rs2b));
        }
        assertThat(drawA).isEqualTo(drawB);
        assertThat(rs1.nextLong()).isEqualTo(rs1Ref.nextLong());
    }

    private static void assertIntRangeBounds(Gen<IntGen> distro, int minInclusive, int maxExclusive) {
        for (long seed = 1; seed <= 30; seed++) {
            RandomSource rs = RandomSource.create(seed);
            IntGen gen = distro.next(rs);
            for (int i = 0; i < 100; i++) {
                int v = gen.nextInt(rs);
                assertThat(v).isGreaterThanOrEqualTo(minInclusive).isLessThan(maxExclusive);
            }
        }
    }

    @Test
    void nextBiasedDoesNotOverflowNearExtremeBounds() {
        RandomSource rs = RandomSource.create(99L);

        // Near Integer.MAX_VALUE: previously wrapped next += median negative, skewing upper half to ~0.001
        int intMin = Integer.MAX_VALUE - 1000;
        int intMedian = Integer.MAX_VALUE - 1;
        int intMax = Integer.MAX_VALUE;
        int upperInt = 0;
        int draws = 20_000;
        for (int i = 0; i < draws; i++) {
            int v = rs.nextBiasedInt(intMin, intMedian, intMax);
            assertThat(v).isGreaterThanOrEqualTo(intMin).isLessThan(intMax);
            if (v >= intMedian) upperInt++;
        }
        assertThat(upperInt).isBetween((int) (draws * 0.45), (int) (draws * 0.55));

        // Near Integer.MIN_VALUE
        int lowMin = Integer.MIN_VALUE;
        int lowMedian = Integer.MIN_VALUE + 1;
        int lowMax = Integer.MIN_VALUE + 1000;
        int lowerInt = 0;
        for (int i = 0; i < draws; i++) {
            int v = rs.nextBiasedInt(lowMin, lowMedian, lowMax);
            assertThat(v).isGreaterThanOrEqualTo(lowMin).isLessThan(lowMax);
            if (v < lowMedian) lowerInt++;
        }
        assertThat(lowerInt).isBetween((int) (draws * 0.45), (int) (draws * 0.55));

        // Full int range and minInclusive == median
        int minEqMedianCount = 0;
        for (int i = 0; i < draws; i++) {
            int v = rs.nextBiasedInt(Integer.MIN_VALUE, Integer.MIN_VALUE, Integer.MAX_VALUE);
            assertThat(v).isGreaterThanOrEqualTo(Integer.MIN_VALUE).isLessThan(Integer.MAX_VALUE);
            if (v == Integer.MIN_VALUE) minEqMedianCount++;
        }
        assertThat(minEqMedianCount).isBetween((int) (draws * 0.45), (int) (draws * 0.55));

        // Near Long.MAX_VALUE
        long longMin = Long.MAX_VALUE - 1000L;
        long longMedian = Long.MAX_VALUE - 1L;
        long longMax = Long.MAX_VALUE;
        int upperLong = 0;
        for (int i = 0; i < draws; i++) {
            long v = rs.nextBiasedLong(longMin, longMedian, longMax);
            assertThat(v).isGreaterThanOrEqualTo(longMin).isLessThan(longMax);
            if (v >= longMedian) upperLong++;
        }
        assertThat(upperLong).isBetween((int) (draws * 0.45), (int) (draws * 0.55));

        // Near Long.MIN_VALUE
        long lowLongMin = Long.MIN_VALUE;
        long lowLongMedian = Long.MIN_VALUE + 1L;
        long lowLongMax = Long.MIN_VALUE + 1000L;
        int lowerLong = 0;
        for (int i = 0; i < draws; i++) {
            long v = rs.nextBiasedLong(lowLongMin, lowLongMedian, lowLongMax);
            assertThat(v).isGreaterThanOrEqualTo(lowLongMin).isLessThan(lowLongMax);
            if (v < lowLongMedian) lowerLong++;
        }
        assertThat(lowerLong).isBetween((int) (draws * 0.45), (int) (draws * 0.55));

        // Full long range with minInclusive == median
        int longMinEqMedianCount = 0;
        for (int i = 0; i < draws; i++) {
            long v = rs.nextBiasedLong(0L, 0L, Long.MAX_VALUE);
            assertThat(v).isGreaterThanOrEqualTo(0L).isLessThan(Long.MAX_VALUE);
            if (v == 0L) longMinEqMedianCount++;
        }
        assertThat(longMinEqMedianCount).isBetween((int) (draws * 0.45), (int) (draws * 0.55));

        // Extreme ranges via public mixedDistribution interface
        assertIntRangeBounds(
                Gens.mixedDistribution(Integer.MAX_VALUE - 1000, Integer.MAX_VALUE),
                Integer.MAX_VALUE - 1000,
                Integer.MAX_VALUE);
        assertIntRangeBounds(
                Gens.mixedDistribution(Integer.MIN_VALUE, Integer.MIN_VALUE + 1000),
                Integer.MIN_VALUE,
                Integer.MIN_VALUE + 1000);
        assertLongRangeBounds(
                Gens.mixedDistribution(Long.MAX_VALUE - 1000L, Long.MAX_VALUE), Long.MAX_VALUE - 1000L, Long.MAX_VALUE);
        assertLongRangeBounds(
                Gens.mixedDistribution(Long.MIN_VALUE, Long.MIN_VALUE + 1000L), Long.MIN_VALUE, Long.MIN_VALUE + 1000L);
    }

    private static void assertLongRangeBounds(Gen<LongGen> distro, long minInclusive, long maxExclusive) {
        for (long seed = 1; seed <= 30; seed++) {
            RandomSource rs = RandomSource.create(seed);
            LongGen gen = distro.next(rs);
            for (int i = 0; i < 100; i++) {
                long v = gen.nextLong(rs);
                assertThat(v).isGreaterThanOrEqualTo(minInclusive).isLessThan(maxExclusive);
            }
        }
    }
}
