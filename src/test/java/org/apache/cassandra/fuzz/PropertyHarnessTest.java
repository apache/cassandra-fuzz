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

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.cassandra.fuzz.Property.PropertyError;
import org.junit.jupiter.api.Test;

class PropertyHarnessTest {
    private static final Pattern SEED_PATTERN = Pattern.compile("Seed = (-?\\d+)");

    private static long extractSeed(String message) {
        Matcher matcher = SEED_PATTERN.matcher(message);
        assertThat(matcher.find()).as("Expected seed in: %s", message).isTrue();
        return Long.parseLong(matcher.group(1));
    }

    @Test
    void statefulWithTimeoutEnforcesOverallTimeout() throws InterruptedException {
        CountDownLatch interrupted = new CountDownLatch(1);
        var cmds = commands(() -> ignore -> new AtomicInteger())
                .add((rs, state) -> new Stateful.SimpleCommand<>("slow", s -> {
                    try {
                        Thread.sleep(5_000);
                    } catch (InterruptedException e) {
                        interrupted.countDown();
                        Thread.currentThread().interrupt();
                    }
                }))
                .build();

        assertThatThrownBy(() -> stateful()
                        .withSeed(42L)
                        .withExamples(10)
                        .withSteps(10)
                        .withTimeout(Duration.ofMillis(50))
                        .check(cmds))
                .isInstanceOf(PropertyError.class)
                .hasCauseInstanceOf(TimeoutException.class)
                .hasMessageContaining("Seed = 42")
                .hasMessageContaining("Pure = false")
                .hasMessageContaining("property test did not complete within PT0.05S");

        assertThat(interrupted.await(2, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void statefulWithTimeoutPassesWhenFast() {
        AtomicInteger stepsRun = new AtomicInteger();
        var cmds = commands(() -> ignore -> new AtomicInteger())
                .add((rs, state) -> new Stateful.SimpleCommand<>("inc", s -> {
                    s.incrementAndGet();
                    stepsRun.incrementAndGet();
                }))
                .build();

        stateful()
                .withSeed(7L)
                .withExamples(3)
                .withSteps(5)
                .withTimeout(Duration.ofSeconds(5))
                .check(cmds);

        assertThat(stepsRun.get()).isEqualTo(15);
    }

    @Test
    void singleDoubleTrippleTimeoutPassingAndFailing() {
        // Passing with timeout
        qt().withSeed(1L)
                .withExamples(5)
                .withTimeout(Duration.ofSeconds(5))
                .forAll(Gens.ints().between(1, 10))
                .check(a -> assertThat(a).isBetween(1, 10));

        qt().withSeed(1L)
                .withExamples(5)
                .withTimeout(Duration.ofSeconds(5))
                .forAll(Gens.ints().between(1, 10), Gens.longs().between(1, 10))
                .check((a, b) -> {
                    assertThat(a).isBetween(1, 10);
                    assertThat(b).isBetween(1L, 10L);
                });

        qt().withSeed(1L)
                .withExamples(5)
                .withTimeout(Duration.ofSeconds(5))
                .forAll(
                        Gens.ints().between(1, 10).boxed(),
                        Gens.longs().between(1, 10).boxed(),
                        Gens.constant("ok"))
                .check((a, b, c) -> {
                    assertThat(a).isBetween(1, 10);
                    assertThat(b).isBetween(1L, 10L);
                    assertThat(c).isEqualTo("ok");
                });

        // Timing out on SingleBuilder, DoubleBuilder, TrippleBuilder
        assertThatThrownBy(() -> qt().withSeed(11L)
                        .withExamples(5)
                        .withTimeout(Duration.ofMillis(40))
                        .forAll(Gens.constant(1))
                        .check(a -> Thread.sleep(5_000)))
                .isInstanceOf(PropertyError.class)
                .hasCauseInstanceOf(TimeoutException.class)
                .hasMessageContaining("Seed = 11")
                .hasMessageContaining("property test did not complete within PT0.04S");

        assertThatThrownBy(() -> qt().withSeed(12L)
                        .withExamples(5)
                        .withTimeout(Duration.ofMillis(40))
                        .forAll(Gens.constant(1), Gens.constant(2))
                        .check((a, b) -> Thread.sleep(5_000)))
                .isInstanceOf(PropertyError.class)
                .hasCauseInstanceOf(TimeoutException.class)
                .hasMessageContaining("Seed = 12")
                .hasMessageContaining("property test did not complete within PT0.04S");

        assertThatThrownBy(() -> qt().withSeed(13L)
                        .withExamples(5)
                        .withTimeout(Duration.ofMillis(40))
                        .forAll(Gens.constant(1), Gens.constant(2), Gens.constant(3))
                        .check((a, b, c) -> Thread.sleep(5_000)))
                .isInstanceOf(PropertyError.class)
                .hasCauseInstanceOf(TimeoutException.class)
                .hasMessageContaining("Seed = 13")
                .hasMessageContaining("property test did not complete within PT0.04S");
    }

    @Test
    void failureInsideTimeoutPreservesInnerPropertyErrorWithoutDoubleWrapping() {
        IllegalStateException boom = new IllegalStateException("kaboom");
        assertThatThrownBy(() -> qt().withSeed(99L)
                        .withExamples(5)
                        .withTimeout(Duration.ofSeconds(5))
                        .forAll(Gens.constant("val"))
                        .check(v -> {
                            throw boom;
                        }))
                .isInstanceOf(PropertyError.class)
                .hasCause(boom)
                .hasMessageContaining("Values:")
                .hasMessageContaining("0 = val: java.lang.String")
                .hasMessageContaining("Error: kaboom");
    }

    @Test
    void pureTrueVsPureFalseSeedProgression() {
        long initialSeed = 12345L;
        Gen<Integer> gen = Gens.ints().all().boxed();

        // Pure = true: each example derives a new seed; failing on example 3 reports a seed
        // that reproduces the exact same value on the first example with withOnlySeed.
        List<Integer> pureValues = new ArrayList<>();
        PropertyError pureError = null;
        try {
            qt().withSeed(initialSeed)
                    .withPure(true)
                    .withExamples(10)
                    .forAll(gen)
                    .check(v -> {
                        pureValues.add(v);
                        if (pureValues.size() == 3) {
                            throw new AssertionError("fail on 3rd");
                        }
                    });
        } catch (PropertyError e) {
            pureError = e;
        }
        assertThat(pureError).isNotNull();
        assertThat(pureError.getMessage()).contains("Pure = true");
        long failingSeed = extractSeed(pureError.getMessage());
        assertThat(failingSeed).isNotEqualTo(initialSeed);

        AtomicInteger replayed = new AtomicInteger();
        qt().withOnlySeed(failingSeed).forAll(gen).check(replayed::set);
        assertThat(replayed.get()).isEqualTo(pureValues.get(2));

        // Pure = false: seed stays constant and the same RandomSource continues across examples.
        List<Integer> impureValues = new ArrayList<>();
        PropertyError impureError = null;
        try {
            qt().withSeed(initialSeed)
                    .withPure(false)
                    .withExamples(10)
                    .forAll(gen)
                    .check(v -> {
                        impureValues.add(v);
                        if (impureValues.size() == 3) {
                            throw new AssertionError("fail on 3rd");
                        }
                    });
        } catch (PropertyError e) {
            impureError = e;
        }
        assertThat(impureError).isNotNull();
        assertThat(impureError.getMessage()).contains("Pure = false");
        assertThat(extractSeed(impureError.getMessage())).isEqualTo(initialSeed);
        assertThat(impureValues).isNotEqualTo(pureValues);

        List<Integer> replayedImpure = new ArrayList<>();
        qt().withSeed(initialSeed).withPure(false).withExamples(3).forAll(gen).check(replayedImpure::add);
        assertThat(replayedImpure).isEqualTo(impureValues);
    }

    @Test
    void propertyErrorFormattingForSingleDoubleTripple() {
        assertThatThrownBy(() -> qt().withOnlySeed(1L)
                        .forAll(Gens.constant(new int[] {1, 2, 3}))
                        .check(arr -> {
                            throw new AssertionError("single failure");
                        }))
                .isInstanceOf(PropertyError.class)
                .hasMessageContaining("Seed = 1")
                .hasMessageContaining("Examples = 1")
                .hasMessageContaining("Error: single failure")
                .hasMessageContaining("0 = [1, 2, 3]: int[]");

        assertThatThrownBy(() -> qt().withOnlySeed(2L)
                        .forAll(Gens.constant("hello"), Gens.constant(null))
                        .check((a, b) -> {
                            throw new AssertionError("double failure");
                        }))
                .isInstanceOf(PropertyError.class)
                .hasMessageContaining("Seed = 2")
                .hasMessageContaining("0 = hello: java.lang.String")
                .hasMessageContaining("1 = null: unknown type");

        assertThatThrownBy(() -> qt().withOnlySeed(3L)
                        .forAll(Gens.constant("a"), Gens.constant(42), Gens.constant(true))
                        .check((a, b, c) -> {
                            throw new AssertionError("triple failure");
                        }))
                .isInstanceOf(PropertyError.class)
                .hasMessageContaining("Seed = 3")
                .hasMessageContaining("0 = a: java.lang.String")
                .hasMessageContaining("1 = 42: java.lang.Integer")
                .hasMessageContaining("2 = true: java.lang.Boolean");
    }

    @Test
    void statefulStepTimeoutAndFailureHooks() {
        AtomicBoolean onFailureCalled = new AtomicBoolean();
        AtomicBoolean destroySutCalled = new AtomicBoolean();
        AtomicBoolean destroyStateCalled = new AtomicBoolean();
        AtomicReference<List<String>> failureHistory = new AtomicReference<>();

        var timeoutCmds = commands(() -> ignore -> "state-obj", state -> "sut-obj")
                .add((rs, state) -> new Stateful.UnitCommand<>() {
                    @Override
                    public void applyUnit(String s) throws Throwable {
                        Thread.sleep(5_000);
                    }

                    @Override
                    public void runUnit(String sut) {}

                    @Override
                    public String detailed(String s) {
                        return "slow-step";
                    }
                })
                .onFailure((state, sut, history, cause) -> {
                    onFailureCalled.set(true);
                    failureHistory.set(history);
                    throw new IllegalStateException("onFailure-suppressed");
                })
                .destroySut((sut, cause) -> {
                    destroySutCalled.set(true);
                    assertThat(cause).isInstanceOf(TimeoutException.class);
                    throw new IllegalStateException("destroySut-suppressed");
                })
                .destroyState((state, cause) -> {
                    destroyStateCalled.set(true);
                    assertThat(cause).isInstanceOf(TimeoutException.class);
                    throw new IllegalStateException("destroyState-suppressed");
                })
                .build();

        assertThatThrownBy(() -> stateful()
                        .withOnlySeed(55L)
                        .withSteps(5)
                        .withStepTimeout(Duration.ofMillis(40))
                        .check(timeoutCmds))
                .isInstanceOf(PropertyError.class)
                .hasCauseInstanceOf(TimeoutException.class)
                .hasMessageContaining("Seed = 55")
                .hasMessageContaining("Steps: 5")
                .hasMessageContaining("Failing Step: 1")
                .hasMessageContaining("State: state-obj: java.lang.String")
                .hasMessageContaining("slow-step;\tDuration ")
                .satisfies(err -> assertThat(err.getCause().getSuppressed())
                        .extracting(Throwable::getMessage)
                        .containsExactly("onFailure-suppressed", "destroySut-suppressed", "destroyState-suppressed"));

        assertThat(onFailureCalled).isTrue();
        assertThat(destroySutCalled).isTrue();
        assertThat(destroyStateCalled).isTrue();
        assertThat(failureHistory.get()).hasSize(1);
        assertThat(failureHistory.get().get(0)).startsWith("slow-step;\tDuration ");
    }

    @Test
    void statefulSuccessHooksAndStepTimeoutPassing() {
        AtomicInteger onSuccessCount = new AtomicInteger();
        AtomicInteger destroySutCount = new AtomicInteger();
        AtomicInteger destroyStateCount = new AtomicInteger();

        var fastCmds = commands(() -> ignore -> new AtomicInteger(), AtomicInteger::toString)
                .add((rs, state) -> new Stateful.UnitCommand<>() {
                    @Override
                    public void applyUnit(AtomicInteger s) {
                        s.incrementAndGet();
                    }

                    @Override
                    public void runUnit(String sut) {}

                    @Override
                    public String detailed(AtomicInteger s) {
                        return "fast-step";
                    }
                })
                .onSuccess((state, sut, history) -> {
                    onSuccessCount.incrementAndGet();
                    assertThat(history).hasSize(3).allMatch(h -> h.startsWith("fast-step;\tDuration "));
                })
                .destroySut((sut, cause) -> {
                    assertThat(cause).isNull();
                    destroySutCount.incrementAndGet();
                })
                .destroyState((state, cause) -> {
                    assertThat(cause).isNull();
                    destroyStateCount.incrementAndGet();
                })
                .build();

        stateful()
                .withSeed(77L)
                .withExamples(2)
                .withSteps(3)
                .withStepTimeout(Duration.ofSeconds(5))
                .check(fastCmds);

        assertThat(onSuccessCount.get()).isEqualTo(2);
        assertThat(destroySutCount.get()).isEqualTo(2);
        assertThat(destroyStateCount.get()).isEqualTo(2);
    }

    private static Stateful.Command<AtomicInteger, String, ?> incCommand() {
        return new Stateful.UnitCommand<>() {
            @Override
            public void applyUnit(AtomicInteger s) {
                s.incrementAndGet();
            }

            @Override
            public void runUnit(String sut) {}

            @Override
            public String detailed(AtomicInteger s) {
                return "inc";
            }
        };
    }

    @Test
    void statefulDestroySutFailureCleansUpStateOnceWithoutCallingOnFailureOrOnSuccess() {
        List<Throwable> destroySutCauses = new ArrayList<>();
        List<Throwable> destroyStateCauses = new ArrayList<>();
        AtomicInteger onFailureCount = new AtomicInteger();
        AtomicInteger onSuccessCount = new AtomicInteger();
        RuntimeException boom = new IllegalStateException("destroySut-boom");

        var cmds = commands(() -> ignore -> new AtomicInteger(), AtomicInteger::toString)
                .add((rs, state) -> incCommand())
                .destroySut((sut, cause) -> {
                    destroySutCauses.add(cause);
                    throw boom;
                })
                .destroyState((state, cause) -> destroyStateCauses.add(cause))
                .onFailure((state, sut, history, cause) -> onFailureCount.incrementAndGet())
                .onSuccess((state, sut, history) -> onSuccessCount.incrementAndGet())
                .build();

        assertThatThrownBy(() -> stateful().withOnlySeed(101L).withSteps(2).check(cmds))
                .isInstanceOf(PropertyError.class)
                .hasCause(boom)
                .hasMessageContaining("Seed = 101")
                .hasMessageContaining("Steps: 2");

        assertThat(destroySutCauses).containsExactly((Throwable) null);
        assertThat(destroyStateCauses).containsExactly(boom);
        assertThat(onFailureCount.get()).isZero();
        assertThat(onSuccessCount.get()).isZero();
    }

    @Test
    void statefulDestroyStateFailureDoesNotReinvokeTeardownOrCallbacks() {
        List<Throwable> destroySutCauses = new ArrayList<>();
        List<Throwable> destroyStateCauses = new ArrayList<>();
        AtomicInteger onFailureCount = new AtomicInteger();
        AtomicInteger onSuccessCount = new AtomicInteger();
        RuntimeException boom = new IllegalStateException("destroyState-boom");

        var cmds = commands(() -> ignore -> new AtomicInteger(), AtomicInteger::toString)
                .add((rs, state) -> incCommand())
                .destroySut((sut, cause) -> destroySutCauses.add(cause))
                .destroyState((state, cause) -> {
                    destroyStateCauses.add(cause);
                    throw boom;
                })
                .onFailure((state, sut, history, cause) -> onFailureCount.incrementAndGet())
                .onSuccess((state, sut, history) -> onSuccessCount.incrementAndGet())
                .build();

        assertThatThrownBy(() -> stateful().withOnlySeed(102L).withSteps(2).check(cmds))
                .isInstanceOf(PropertyError.class)
                .hasCause(boom)
                .hasMessageContaining("Seed = 102")
                .hasMessageContaining("Steps: 2");

        assertThat(destroySutCauses).containsExactly((Throwable) null);
        assertThat(destroyStateCauses).containsExactly((Throwable) null);
        assertThat(onFailureCount.get()).isZero();
        assertThat(onSuccessCount.get()).isZero();
    }

    @Test
    void statefulOnSuccessFailureDoesNotReinvokeTeardownOrOnFailure() {
        List<Throwable> destroySutCauses = new ArrayList<>();
        List<Throwable> destroyStateCauses = new ArrayList<>();
        AtomicInteger onFailureCount = new AtomicInteger();
        AtomicInteger onSuccessCount = new AtomicInteger();
        RuntimeException boom = new IllegalStateException("onSuccess-boom");

        var cmds = commands(() -> ignore -> new AtomicInteger(), AtomicInteger::toString)
                .add((rs, state) -> incCommand())
                .destroySut((sut, cause) -> destroySutCauses.add(cause))
                .destroyState((state, cause) -> destroyStateCauses.add(cause))
                .onFailure((state, sut, history, cause) -> onFailureCount.incrementAndGet())
                .onSuccess((state, sut, history) -> {
                    onSuccessCount.incrementAndGet();
                    throw boom;
                })
                .build();

        assertThatThrownBy(() -> stateful().withOnlySeed(103L).withSteps(2).check(cmds))
                .isInstanceOf(PropertyError.class)
                .hasCause(boom)
                .hasMessageContaining("Seed = 103")
                .hasMessageContaining("Steps: 2");

        assertThat(destroySutCauses).containsExactly((Throwable) null);
        assertThat(destroyStateCauses).containsExactly((Throwable) null);
        assertThat(onSuccessCount.get()).isEqualTo(1);
        assertThat(onFailureCount.get()).isZero();
    }

    @Test
    void statefulCreateSutFailureDestroysStateOnceAndPreservesSuppressed() {
        AtomicInteger createdState = new AtomicInteger(42);
        List<AtomicInteger> destroyedStates = new ArrayList<>();
        List<Throwable> destroyStateCauses = new ArrayList<>();
        AtomicInteger destroySutCount = new AtomicInteger();
        AtomicInteger onFailureCount = new AtomicInteger();
        AtomicInteger onSuccessCount = new AtomicInteger();
        RuntimeException boom = new IllegalStateException("createSut-boom");
        RuntimeException destroyBoom = new IllegalStateException("destroyState-suppressed");

        var cmds = Stateful.<AtomicInteger, String>commands(() -> ignore -> createdState, state -> {
                    throw boom;
                })
                .add((rs, state) -> incCommand())
                .destroySut((sut, cause) -> destroySutCount.incrementAndGet())
                .destroyState((state, cause) -> {
                    destroyedStates.add(state);
                    destroyStateCauses.add(cause);
                    throw destroyBoom;
                })
                .onFailure((state, sut, history, cause) -> onFailureCount.incrementAndGet())
                .onSuccess((state, sut, history) -> onSuccessCount.incrementAndGet())
                .build();

        assertThatThrownBy(() -> stateful().withOnlySeed(104L).withSteps(2).check(cmds))
                .isInstanceOf(PropertyError.class)
                .hasCause(boom)
                .hasMessageContaining("Seed = 104")
                .hasMessageContaining("Steps: 2")
                .satisfies(err -> assertThat(err.getCause().getSuppressed()).containsExactly(destroyBoom));

        assertThat(destroyedStates).containsExactly(createdState);
        assertThat(destroyStateCauses).containsExactly(boom);
        assertThat(destroySutCount.get()).isZero();
        assertThat(onFailureCount.get()).isZero();
        assertThat(onSuccessCount.get()).isZero();
    }

    @Test
    void statefulGenInitialStateFailureDoesNotCallDestroyState() {
        AtomicInteger destroyStateCount = new AtomicInteger();
        AtomicInteger destroySutCount = new AtomicInteger();
        AtomicInteger onFailureCount = new AtomicInteger();
        AtomicInteger onSuccessCount = new AtomicInteger();
        RuntimeException boom = new IllegalStateException("genInitialState-boom");

        var cmds = commands(
                        () -> ignore -> {
                            throw boom;
                        },
                        AtomicInteger::toString)
                .add((rs, state) -> incCommand())
                .destroySut((sut, cause) -> destroySutCount.incrementAndGet())
                .destroyState((state, cause) -> destroyStateCount.incrementAndGet())
                .onFailure((state, sut, history, cause) -> onFailureCount.incrementAndGet())
                .onSuccess((state, sut, history) -> onSuccessCount.incrementAndGet())
                .build();

        assertThatThrownBy(() -> stateful().withOnlySeed(105L).withSteps(2).check(cmds))
                .isInstanceOf(PropertyError.class)
                .hasCause(boom)
                .hasMessageContaining("Seed = 105")
                .hasMessageContaining("Steps: 2");

        assertThat(destroyStateCount.get()).isZero();
        assertThat(destroySutCount.get()).isZero();
        assertThat(onFailureCount.get()).isZero();
        assertThat(onSuccessCount.get()).isZero();
    }

    @Test
    void multistepCommandExpandsUniformlyAcrossRunnersAndWrappers() throws Throwable {
        List<String> executed = new ArrayList<>();
        Stateful.Command<List<String>, Void, Void> step1 = new Stateful.SimpleCommand<>("step1", s -> s.add("step1"));
        Stateful.Command<List<String>, Void, Void> step2 = new Stateful.SimpleCommand<>("step2", s -> s.add("step2"));
        Stateful.Command<List<String>, Void, Void> step3 = new Stateful.SimpleCommand<>("step3", s -> s.add("step3"));

        // Nested multistep flattens via Command.steps()
        Stateful.MultistepCommand<List<String>, Void> nested =
                Stateful.multistep(step1, Stateful.multistep(step2, step3));
        assertThat(nested.steps()).containsExactly(step1, step2, step3);
        assertThat(nested.detailed(executed)).isEqualTo("step1; step2; step3");

        // Direct process() on MultistepCommand and ForwardingCommand works without UnsupportedOperationException
        nested.process(executed, null);
        assertThat(executed).containsExactly("step1", "step2", "step3");

        List<String> forwarded = new ArrayList<>();
        new Stateful.ForwardingCommand<>(nested).process(forwarded, null);
        assertThat(forwarded).containsExactly("step1", "step2", "step3");

        // Preconditions propagate Ignore from any inner step (including ignoreCommand)
        Stateful.MultistepCommand<List<String>, Void> withIgnored = Stateful.multistep(step1, Stateful.ignoreCommand());
        assertThat(withIgnored.checkPreconditions(executed)).isEqualTo(Stateful.PreCheckResult.Ignore);

        // Stateful runner + LoggingCommand.factory expand and log each leaf step cleanly
        List<String> logs = new ArrayList<>();
        AtomicReference<List<String>> recordedHistory = new AtomicReference<>();
        stateful()
                .withOnlySeed(12L)
                .withSteps(2)
                .check(commands(() -> ignore -> new ArrayList<String>())
                        .add((rs, state) -> Stateful.multistep(
                                new Stateful.SimpleCommand<>("a", s -> s.add("a")),
                                Stateful.multistep(
                                        new Stateful.SimpleCommand<>("b", s -> s.add("b")),
                                        new Stateful.SimpleCommand<>("c", s -> s.add("c")))))
                        .commandsTransformer(Stateful.LoggingCommand.factory(logs::add))
                        .onSuccess((state, sut, history) -> {
                            assertThat(state).containsExactly("a", "b", "c", "a", "b", "c");
                            recordedHistory.set(history);
                        })
                        .build());

        assertThat(recordedHistory.get()).containsExactly("a", "b", "c", "a", "b", "c");
        assertThat(logs.stream().filter(s -> s.startsWith("Starting command:")).toList())
                .containsExactly(
                        "Starting command: a",
                        "Starting command: b",
                        "Starting command: c",
                        "Starting command: a",
                        "Starting command: b",
                        "Starting command: c");
    }

    @Test
    void statefulStateToStringThrowingPreservesOriginalFailure() {
        Object badState = new Object() {
            @Override
            public String toString() {
                throw new IllegalStateException("state-closed");
            }
        };
        RuntimeException stepBoom = new IllegalArgumentException("step-failed");

        var cmds = commands(() -> ignore -> badState)
                .add((rs, state) -> new Stateful.SimpleCommand<>("boom-step", s -> {
                    throw stepBoom;
                }))
                .build();

        assertThatThrownBy(() -> stateful().withOnlySeed(201L).withSteps(3).check(cmds))
                .isInstanceOf(PropertyError.class)
                .hasCause(stepBoom)
                .hasMessageContaining("Seed = 201")
                .hasMessageContaining("Error: step-failed")
                .hasMessageContaining("Failing Step: 1")
                .hasMessageContaining("Object.toString failed: java.lang.IllegalStateException: state-closed")
                .hasMessageContaining("1: boom-step");
    }

    @Test
    void statefulStateToStringReturningNullPreservesOriginalFailure() {
        Object nullToStringState = new Object() {
            @Override
            @SuppressWarnings("ToStringReturnsNull")
            @SuppressFBWarnings("NP_TOSTRING_COULD_RETURN_NULL")
            public String toString() {
                return null;
            }
        };
        RuntimeException stepBoom = new IllegalArgumentException("step-failed-null-tostring");

        var cmds = commands(() -> ignore -> nullToStringState)
                .add((rs, state) -> new Stateful.SimpleCommand<>("boom-step", s -> {
                    throw stepBoom;
                }))
                .build();

        assertThatThrownBy(() -> stateful().withOnlySeed(202L).withSteps(3).check(cmds))
                .isInstanceOf(PropertyError.class)
                .hasCause(stepBoom)
                .hasMessageContaining("Seed = 202")
                .hasMessageContaining("Error: step-failed-null-tostring")
                .hasMessageContaining("Failing Step: 1")
                .hasMessageContaining("\tState: null: ")
                .hasMessageContaining("1: boom-step");
    }

    @Test
    void propertyErrorFormatsBooleanArrayValues() {
        assertThatThrownBy(() -> qt().withOnlySeed(301L)
                        .forAll(Gens.constant(new boolean[] {true, false}))
                        .check(arr -> {
                            throw new AssertionError("bool array failure");
                        }))
                .isInstanceOf(PropertyError.class)
                .hasMessageContaining("Seed = 301")
                .hasMessageContaining("Error: bool array failure")
                .hasMessageContaining("0 = [true, false]: boolean[]");
    }

    @Test
    void propertyErrorFormatsNestedArrayValues() {
        assertThatThrownBy(() -> qt().withOnlySeed(302L)
                        .forAll(
                                Gens.constant(new int[][] {{1, 2}, {3, 4}}),
                                Gens.constant(new String[][] {{"a", "b"}, {"c"}}))
                        .check((ints, strings) -> {
                            throw new AssertionError("nested array failure");
                        }))
                .isInstanceOf(PropertyError.class)
                .hasMessageContaining("Seed = 302")
                .hasMessageContaining("Error: nested array failure")
                .hasMessageContaining("0 = [[1, 2], [3, 4]]: int[][]")
                .hasMessageContaining("1 = [[a, b], [c]]: java.lang.String[][]");
    }

    @Test
    void propertyErrorCatchesThrowingElementToStringInObjectArray() {
        Object badElement = new Object() {
            @Override
            public String toString() {
                throw new IllegalStateException("element-tostring-boom");
            }
        };
        RuntimeException originalFailure = new IllegalArgumentException("original-failure");

        assertThatThrownBy(() -> qt().withOnlySeed(303L)
                        .forAll(Gens.constant(new Object[] {"ok", badElement}))
                        .check(arr -> {
                            throw originalFailure;
                        }))
                .isInstanceOf(PropertyError.class)
                .hasCause(originalFailure)
                .hasMessageContaining("Seed = 303")
                .hasMessageContaining("Error: original-failure")
                .hasMessageContaining(
                        "0 = Object.toString failed: java.lang.IllegalStateException: element-tostring-boom: java.lang.Object[]");
    }
}
