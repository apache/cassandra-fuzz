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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

public class Stateful {
    /**
     * QuickCheck style testing framework for stateful property testing.
     * <p>
     * Example using a merged state and SUT with {@link SimpleCommand}:
     * {@snippet class="org.apache.cassandra.fuzz.examples.StatefulExamplesTest" region="stateful-merged"}
     */
    public static StatefulBuilder stateful() {
        return new StatefulBuilder();
    }

    public static class StatefulBuilder extends Property.Common<StatefulBuilder> {
        protected int steps = 1000;

        protected Duration stepTimeout = null;

        public StatefulBuilder() {
            examples = 500;
        }

        public StatefulBuilder withSteps(int steps) {
            this.steps = steps;
            return this;
        }

        public StatefulBuilder withStepTimeout(Duration duration) {
            stepTimeout = duration;
            return this;
        }

        public <State, SystemUnderTest> void check(Commands<State, SystemUnderTest> commands) {
            runExamples(rs -> checkExample(rs, commands));
        }

        private <State, SystemUnderTest> void checkExample(RandomSource rs, Commands<State, SystemUnderTest> commands) {
            State state = null;
            List<String> history = new ArrayList<>(steps);
            int seenCommands = 0;
            List<Long> historyTiming = stepTimeout == null ? null : new ArrayList<>();
            try {
                state = commands.genInitialState().next(rs);
                SystemUnderTest sut;
                try {
                    sut = commands.createSut(state);
                } catch (Throwable t) {
                    State finalState = state;
                    safeHandle(t, () -> commands.destroyState(finalState, t));
                    throw t;
                }

                try {
                    for (int j = 0; j < steps; j++) {
                        Property.checkInterrupted();
                        Gen<Command<State, SystemUnderTest, ?>> cmdGen = commands.commands(state);
                        Command<State, SystemUnderTest, ?> cmd = cmdGen.next(rs);
                        for (int a = 0; cmd.checkPreconditions(state) != PreCheckResult.Ok && a < 42; a++) {
                            if (a == 41) throw new IllegalArgumentException("Unable to find next command");
                            cmd = cmdGen.next(rs);
                        }
                        for (Command<State, SystemUnderTest, ?> step : cmd.steps()) {
                            Property.checkInterrupted();
                            seenCommands++;
                            history.add(step.detailed(state));
                            process(step, state, sut, seenCommands, historyTiming);
                        }
                    }
                } catch (Throwable t) {
                    State finalState = state;
                    safeHandle(
                            t,
                            () -> commands.onFailure(finalState, sut, maybeRewriteHistory(history, historyTiming), t));
                    safeHandle(t, () -> commands.destroySut(sut, t));
                    safeHandle(t, () -> commands.destroyState(finalState, t));
                    throw t;
                }
                try {
                    commands.destroySut(sut, null);
                } catch (Throwable t) {
                    State finalState = state;
                    safeHandle(t, () -> commands.destroyState(finalState, t));
                    throw t;
                }
                commands.destroyState(state, null);
                commands.onSuccess(state, sut, maybeRewriteHistory(history, historyTiming));
            } catch (Throwable t) {
                State finalState = state;
                int failingStep = seenCommands;
                List<String> finalHistory = maybeRewriteHistory(history, historyTiming);
                throw failWithDetails(t, sb -> appendStatefulDetails(sb, this, finalState, failingStep, finalHistory));
            }
        }

        private static void safeHandle(Throwable t, FailingRunnable fn) {
            try {
                fn.run();
            } catch (Throwable t2) {
                t.addSuppressed(t2);
            }
        }

        private static List<String> maybeRewriteHistory(List<String> history, List<Long> historyTiming) {
            if (historyTiming == null) return history;
            List<String> newHistory = new ArrayList<>(history.size());
            for (int i = 0; i < history.size(); i++) {
                String step = history.get(i);
                long timeNanos = historyTiming.get(i);
                newHistory.add(step + ";\tDuration " + Duration.ofNanos(timeNanos));
            }
            return newHistory;
        }

        private <State, SystemUnderTest> void process(
                Command<State, SystemUnderTest, ?> cmd, State state, SystemUnderTest sut, int id, List<Long> stepTiming)
                throws Throwable {
            if (stepTimeout == null) {
                cmd.process(state, sut);
                return;
            }
            long startNanos = System.nanoTime();
            try {
                Property.runBlocking(
                        stepTimeout, "Stateful Step " + id + ": " + cmd.detailed(state), () -> cmd.process(state, sut));
            } finally {
                if (stepTiming != null) stepTiming.add(System.nanoTime() - startNanos);
            }
        }
    }

    private static void appendStatefulDetails(
            StringBuilder sb, StatefulBuilder input, Object state, int failingStep, List<String> history) {
        sb.append("Steps: ").append(input.steps).append('\n');
        sb.append("Failing Step: ").append(failingStep).append('\n');
        sb.append("Values:\n");
        String stateStr = null;
        if (state != null) {
            try {
                stateStr = state.toString();
            } catch (Throwable t) {
                stateStr = "Object.toString failed: " + t.getClass().getCanonicalName() + ": " + t.getMessage();
            }
            if (stateStr != null) stateStr = stateStr.replace("\n", "\n\t\t");
        }
        sb.append("\tState: ")
                .append(stateStr)
                .append(": ")
                .append(state == null ? "unknown type" : state.getClass().getCanonicalName())
                .append('\n');
        sb.append("\tHistory:").append('\n');
        addList(sb, "\t\t", history);
    }

    private static void addList(StringBuilder sb, String prefix, List<String> list) {
        int idx = 0;
        for (var event : list)
            sb.append(prefix).append(++idx).append(": ").append(event).append('\n');
    }

    public static String formatList(String prefix, List<String> list) {
        StringBuilder sb = new StringBuilder();
        addList(sb, prefix, list);
        return sb.toString();
    }

    public enum PreCheckResult {
        Ok,
        Ignore
    }

    public interface Command<State, SystemUnderTest, Result> {
        default PreCheckResult checkPreconditions(State state) {
            return PreCheckResult.Ok;
        }

        Result apply(State state) throws Throwable;

        Result run(SystemUnderTest sut) throws Throwable;

        default void checkPostconditions(State state, Result expected, SystemUnderTest sut, Result actual)
                throws Throwable {}

        default String detailed(State state) {
            return this.toString();
        }

        default void process(State state, SystemUnderTest sut) throws Throwable {
            Result apply = apply(state);
            Result run = run(sut);
            checkPostconditions(
                    state, apply,
                    sut, run);
        }

        /**
         * Expands this command into the leaf steps to execute in order.
         * Single-step commands return themselves; composite commands (such as {@link MultistepCommand})
         * return their flattened leaf steps.
         */
        default List<Command<State, SystemUnderTest, ?>> steps() {
            return List.of(this);
        }
    }

    public static class ForwardingCommand<State, SystemUnderTest, Result>
            implements Command<State, SystemUnderTest, Result> {
        private final Command<State, SystemUnderTest, Result> delegate;

        public ForwardingCommand(Command<State, SystemUnderTest, Result> delegate) {
            this.delegate = delegate;
        }

        protected Command<State, SystemUnderTest, Result> delegate() {
            return delegate;
        }

        @Override
        public PreCheckResult checkPreconditions(State state) {
            return delegate().checkPreconditions(state);
        }

        @Override
        public Result apply(State state) throws Throwable {
            return delegate().apply(state);
        }

        @Override
        public Result run(SystemUnderTest sut) throws Throwable {
            return delegate().run(sut);
        }

        @Override
        public void checkPostconditions(State state, Result expected, SystemUnderTest sut, Result actual)
                throws Throwable {
            delegate().checkPostconditions(state, expected, sut, actual);
        }

        @Override
        public String detailed(State state) {
            return delegate().detailed(state);
        }

        @Override
        public void process(State state, SystemUnderTest sut) throws Throwable {
            Command<State, SystemUnderTest, Result> delegate = delegate();
            List<Command<State, SystemUnderTest, ?>> steps = delegate.steps();
            if (steps.size() != 1 || steps.get(0) != delegate) {
                delegate.process(state, sut);
                return;
            }
            // don't call delegate here else the process function calls the delegate and not this class
            Command.super.process(state, sut);
        }
    }

    /**
     * Wraps a {@link Command} to log start, elapsed duration on success, and error details on failure
     * to a caller-supplied {@link Consumer}. Recursively wraps steps inside a {@link MultistepCommand}.
     */
    public static class LoggingCommand<State, SystemUnderTest, Result>
            extends ForwardingCommand<State, SystemUnderTest, Result> {
        private final Consumer<String> logger;

        public LoggingCommand(Command<State, SystemUnderTest, Result> delegate, Consumer<String> logger) {
            super(delegate);
            this.logger = Objects.requireNonNull(logger, "logger");
        }

        public static <State, SystemUnderTest> Command<State, SystemUnderTest, ?> wrap(
                Command<State, SystemUnderTest, ?> command, Consumer<String> logger) {
            List<Command<State, SystemUnderTest, ?>> steps = command.steps();
            if (steps.size() == 1 && steps.get(0) == command) {
                return new LoggingCommand<>(command, logger);
            }
            List<Command<State, SystemUnderTest, ?>> wrapped = new ArrayList<>(steps.size());
            for (Command<State, SystemUnderTest, ?> step : steps) {
                wrapped.add(new LoggingCommand<>(step, logger));
            }
            return multistep(wrapped);
        }

        /**
         * Returns a {@link CommandsBuilder#commandsTransformer(BiFunction)} that wraps every generated
         * command with {@link LoggingCommand}.
         */
        public static <State, SystemUnderTest>
                BiFunction<State, Gen<Command<State, SystemUnderTest, ?>>, Gen<Command<State, SystemUnderTest, ?>>>
                        factory(Consumer<String> logger) {
            Objects.requireNonNull(logger, "logger");
            return (state, gen) -> gen.map(cmd -> wrap(cmd, logger));
        }

        @Override
        public void process(State state, SystemUnderTest sut) throws Throwable {
            String description = detailed(state);
            logger.accept("Starting command: " + description);
            long startNanos = System.nanoTime();
            try {
                super.process(state, sut);
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                logger.accept("Completed command in " + elapsedMs + "ms: " + description);
            } catch (Throwable t) {
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                logger.accept("Failed command after " + elapsedMs + "ms: " + description + " -> " + t);
                throw t;
            }
        }
    }

    @SafeVarargs
    public static <State, SystemUnderTest> MultistepCommand<State, SystemUnderTest> multistep(
            Command<State, SystemUnderTest, ?>... cmds) {
        return multistep(Arrays.asList(cmds));
    }

    public static <State, SystemUnderTest> MultistepCommand<State, SystemUnderTest> multistep(
            List<Command<State, SystemUnderTest, ?>> cmds) {
        List<Command<State, SystemUnderTest, ?>> result = new ArrayList<>(cmds.size());
        for (Command<State, SystemUnderTest, ?> c : cmds) {
            result.addAll(c.steps());
        }
        return result::iterator;
    }

    @SuppressWarnings("RedundantThrows")
    public interface MultistepCommand<State, SystemUnderTest>
            extends Command<State, SystemUnderTest, Object>, Iterable<Command<State, SystemUnderTest, ?>> {
        @Override
        default PreCheckResult checkPreconditions(State state) {
            for (Command<State, SystemUnderTest, ?> cmd : this) {
                PreCheckResult result = cmd.checkPreconditions(state);
                if (result != PreCheckResult.Ok) return result;
            }
            return PreCheckResult.Ok;
        }

        @Override
        default Object apply(State state) throws Throwable {
            throw new UnsupportedOperationException();
        }

        @Override
        default Object run(SystemUnderTest sut) throws Throwable {
            throw new UnsupportedOperationException();
        }

        @Override
        default void checkPostconditions(State state, Object expected, SystemUnderTest sut, Object actual)
                throws Throwable {
            throw new UnsupportedOperationException();
        }

        @Override
        default String detailed(State state) {
            List<String> parts = new ArrayList<>();
            for (Command<State, SystemUnderTest, ?> cmd : steps()) {
                parts.add(cmd.detailed(state));
            }
            return String.join("; ", parts);
        }

        @Override
        default void process(State state, SystemUnderTest sut) throws Throwable {
            for (Command<State, SystemUnderTest, ?> cmd : steps()) {
                cmd.process(state, sut);
            }
        }

        @Override
        default List<Command<State, SystemUnderTest, ?>> steps() {
            List<Command<State, SystemUnderTest, ?>> result = new ArrayList<>();
            for (Command<State, SystemUnderTest, ?> cmd : this) {
                result.addAll(cmd.steps());
            }
            return result;
        }
    }

    @SuppressWarnings("RedundantThrows")
    public static <State, SystemUnderTest, Result> Command<State, SystemUnderTest, Result> ignoreCommand() {
        return new Command<>() {
            @Override
            public PreCheckResult checkPreconditions(State state) {
                return PreCheckResult.Ignore;
            }

            @Override
            public Result apply(State state) throws Throwable {
                throw new UnsupportedOperationException();
            }

            @Override
            public Result run(SystemUnderTest sut) throws Throwable {
                throw new UnsupportedOperationException();
            }

            @Override
            public String detailed(State state) {
                throw new UnsupportedOperationException();
            }
        };
    }

    @SuppressWarnings("RedundantThrows")
    public interface UnitCommand<State, SystemUnderTest> extends Command<State, SystemUnderTest, Void> {
        void applyUnit(State state) throws Throwable;

        void runUnit(SystemUnderTest sut) throws Throwable;

        @Override
        default Void apply(State state) throws Throwable {
            applyUnit(state);
            return null;
        }

        @Override
        default Void run(SystemUnderTest sut) throws Throwable {
            runUnit(sut);
            return null;
        }

        default void checkPostconditions(State state, SystemUnderTest sut) throws Throwable {}

        @Override
        default void checkPostconditions(State state, Void expected, SystemUnderTest sut, Void actual)
                throws Throwable {
            checkPostconditions(state, sut);
        }
    }

    @SuppressWarnings("RedundantThrows")
    public interface StateOnlyCommand<State> extends UnitCommand<State, Void> {
        @Override
        default void runUnit(Void sut) throws Throwable {}
    }

    public static class SimpleCommand<State> implements StateOnlyCommand<State> {
        private final Function<State, String> name;
        private final Consumer<State> fn;

        public SimpleCommand(String name, Consumer<State> fn) {
            this.name = ignore -> name;
            this.fn = fn;
        }

        public SimpleCommand(Function<State, String> name, Consumer<State> fn) {
            this.name = name;
            this.fn = fn;
        }

        @Override
        public String detailed(State state) {
            return name.apply(state);
        }

        @Override
        public void applyUnit(State state) {
            fn.accept(state);
        }
    }

    public interface Commands<State, SystemUnderTest>
            extends StatefulSuccess<State, SystemUnderTest>, StatefulFailure<State, SystemUnderTest> {
        Gen<State> genInitialState() throws Throwable;

        SystemUnderTest createSut(State state) throws Throwable;

        @Override
        default void onSuccess(State state, SystemUnderTest sut, List<String> history) throws Throwable {}

        @Override
        default void onFailure(State state, SystemUnderTest sut, List<String> history, Throwable cause)
                throws Throwable {}

        default void destroyState(State state, Throwable cause) throws Throwable {}

        default void destroySut(SystemUnderTest sut, Throwable cause) throws Throwable {}

        Gen<Command<State, SystemUnderTest, ?>> commands(State state) throws Throwable;
    }

    private record Pair<L, R>(L left, R right) {
        static <L, R> Pair<L, R> create(L left, R right) {
            return new Pair<>(left, right);
        }
    }

    public static <State, SystemUnderTest> CommandsBuilder<State, SystemUnderTest> commands(
            Supplier<Gen<State>> stateGen, Function<State, SystemUnderTest> sutFactory) {
        return new CommandsBuilder<>(stateGen, sutFactory);
    }

    public static <State> CommandsBuilder<State, Void> commands(Supplier<Gen<State>> stateGen) {
        return new CommandsBuilder<>(stateGen, ignore -> null);
    }

    public interface StatefulSuccess<State, SystemUnderTest> {
        void onSuccess(State state, SystemUnderTest sut, List<String> history) throws Throwable;
    }

    public interface StatefulFailure<State, SystemUnderTest> {
        void onFailure(State state, SystemUnderTest sut, List<String> history, Throwable cause) throws Throwable;
    }

    public static class CommandsBuilder<State, SystemUnderTest> {
        public interface Setup<State, SystemUnderTest> {
            Command<State, SystemUnderTest, ?> setup(RandomSource rs, State state);
        }

        private final Supplier<Gen<State>> stateGen;
        private final Function<State, SystemUnderTest> sutFactory;
        private final Map<Setup<State, SystemUnderTest>, Integer> knownWeights = new LinkedHashMap<>();

        private Set<Setup<State, SystemUnderTest>> unknownWeights = null;

        private Map<Predicate<State>, List<Setup<State, SystemUnderTest>>> conditionalCommands = null;

        private Map<Predicate<State>, List<Pair<Setup<State, SystemUnderTest>, Integer>>>
                conditionalCommandsKnownWeights = null;

        private IntGen unknownWeightGen = Gens.ints().between(1, 10);

        private FailingConsumer<State> preCommands = null;

        private FailingBiConsumer<State, Throwable> destroyState = null;

        private FailingBiConsumer<SystemUnderTest, Throwable> destroySut = null;

        private BiFunction<State, Gen<Command<State, SystemUnderTest, ?>>, Gen<Command<State, SystemUnderTest, ?>>>
                commandsTransformer = null;

        private final List<StatefulSuccess<State, SystemUnderTest>> onSuccess = new ArrayList<>();
        private final List<StatefulFailure<State, SystemUnderTest>> onFailures = new ArrayList<>();

        public CommandsBuilder(Supplier<Gen<State>> stateGen, Function<State, SystemUnderTest> sutFactory) {
            this.stateGen = stateGen;
            this.sutFactory = sutFactory;
        }

        public CommandsBuilder<State, SystemUnderTest> preCommands(FailingConsumer<State> preCommands) {
            this.preCommands = preCommands;
            return this;
        }

        public CommandsBuilder<State, SystemUnderTest> destroyState(FailingConsumer<State> destroyState) {
            return destroyState((success, failure) -> {
                if (failure == null) destroyState.accept(success);
            });
        }

        public CommandsBuilder<State, SystemUnderTest> destroyState(FailingBiConsumer<State, Throwable> destroyState) {
            this.destroyState = destroyState;
            return this;
        }

        public CommandsBuilder<State, SystemUnderTest> destroySut(FailingConsumer<SystemUnderTest> destroySut) {
            return destroySut((success, failure) -> {
                if (failure == null) destroySut.accept(success);
            });
        }

        public CommandsBuilder<State, SystemUnderTest> destroySut(
                FailingBiConsumer<SystemUnderTest, Throwable> destroySut) {
            this.destroySut = destroySut;
            return this;
        }

        public CommandsBuilder<State, SystemUnderTest> add(int weight, Command<State, SystemUnderTest, ?> cmd) {
            return add(weight, (i1, i2) -> cmd);
        }

        public CommandsBuilder<State, SystemUnderTest> add(int weight, Gen<Command<State, SystemUnderTest, ?>> cmd) {
            return add(weight, (rs, state) -> cmd.next(rs));
        }

        public CommandsBuilder<State, SystemUnderTest> add(int weight, Setup<State, SystemUnderTest> cmd) {
            knownWeights.put(cmd, weight);
            return this;
        }

        public CommandsBuilder<State, SystemUnderTest> add(Command<State, SystemUnderTest, ?> cmd) {
            return add((i1, i2) -> cmd);
        }

        public CommandsBuilder<State, SystemUnderTest> add(Gen<Command<State, SystemUnderTest, ?>> cmd) {
            return add((rs, state) -> cmd.next(rs));
        }

        public CommandsBuilder<State, SystemUnderTest> add(Setup<State, SystemUnderTest> cmd) {
            if (unknownWeights == null) unknownWeights = new LinkedHashSet<>();
            unknownWeights.add(cmd);
            return this;
        }

        public CommandsBuilder<State, SystemUnderTest> addIf(
                Predicate<State> predicate, Gen<Command<State, SystemUnderTest, ?>> cmd) {
            return addIf(predicate, (rs, state) -> cmd.next(rs));
        }

        public CommandsBuilder<State, SystemUnderTest> addIf(
                Predicate<State> predicate, Command<State, SystemUnderTest, ?> cmd) {
            return addIf(predicate, (rs, state) -> cmd);
        }

        public CommandsBuilder<State, SystemUnderTest> addIf(
                Predicate<State> predicate, Setup<State, SystemUnderTest> cmd) {
            if (conditionalCommands == null) conditionalCommands = new LinkedHashMap<>();
            conditionalCommands
                    .computeIfAbsent(predicate, i -> new ArrayList<>())
                    .add(cmd);
            return this;
        }

        public CommandsBuilder<State, SystemUnderTest> addIf(
                Predicate<State> predicate, int weight, Command<State, SystemUnderTest, ?> cmd) {
            return addIf(predicate, weight, (i1, i2) -> cmd);
        }

        public CommandsBuilder<State, SystemUnderTest> addIf(
                Predicate<State> predicate, int weight, Gen<Command<State, SystemUnderTest, ?>> cmd) {
            return addIf(predicate, weight, (rs, state) -> cmd.next(rs));
        }

        public CommandsBuilder<State, SystemUnderTest> addIf(
                Predicate<State> predicate, int weight, Setup<State, SystemUnderTest> cmd) {
            if (conditionalCommandsKnownWeights == null) conditionalCommandsKnownWeights = new LinkedHashMap<>();
            conditionalCommandsKnownWeights
                    .computeIfAbsent(predicate, i -> new ArrayList<>())
                    .add(Pair.create(cmd, weight));
            return this;
        }

        @SafeVarargs
        public final CommandsBuilder<State, SystemUnderTest> addAllIf(
                Predicate<State> predicate,
                Setup<State, SystemUnderTest> first,
                Setup<State, SystemUnderTest> second,
                Setup<State, SystemUnderTest>... rest) {
            addIf(predicate, first);
            addIf(predicate, second);
            for (var s : rest) addIf(predicate, s);
            return this;
        }

        public CommandsBuilder<State, SystemUnderTest> addAllIf(
                Predicate<State> predicate, Consumer<IfBuilder<State, SystemUnderTest>> sub) {
            sub.accept(new IfBuilder<>() {
                @Override
                public IfBuilder<State, SystemUnderTest> add(int weight, Setup<State, SystemUnderTest> cmd) {
                    CommandsBuilder.this.addIf(predicate, weight, cmd);
                    return this;
                }

                @Override
                public IfBuilder<State, SystemUnderTest> add(Setup<State, SystemUnderTest> cmd) {
                    CommandsBuilder.this.addIf(predicate, cmd);
                    return this;
                }

                @Override
                public IfBuilder<State, SystemUnderTest> addIf(
                        Predicate<State> nextPredicate, Setup<State, SystemUnderTest> cmd) {
                    CommandsBuilder.this.addIf(predicate.and(nextPredicate), cmd);
                    return this;
                }
            });
            return this;
        }

        public interface IfBuilder<State, SystemUnderTest> {
            default IfBuilder<State, SystemUnderTest> add(int weight, Command<State, SystemUnderTest, ?> cmd) {
                return add(weight, (i1, i2) -> cmd);
            }

            default IfBuilder<State, SystemUnderTest> add(int weight, Gen<Command<State, SystemUnderTest, ?>> cmd) {
                return add(weight, (rs, state) -> cmd.next(rs));
            }

            IfBuilder<State, SystemUnderTest> add(int weight, Setup<State, SystemUnderTest> cmd);

            default IfBuilder<State, SystemUnderTest> add(Command<State, SystemUnderTest, ?> cmd) {
                return add((i1, i2) -> cmd);
            }

            default IfBuilder<State, SystemUnderTest> add(Gen<Command<State, SystemUnderTest, ?>> cmd) {
                return add((rs, state) -> cmd.next(rs));
            }

            IfBuilder<State, SystemUnderTest> add(Setup<State, SystemUnderTest> cmd);

            IfBuilder<State, SystemUnderTest> addIf(Predicate<State> predicate, Setup<State, SystemUnderTest> cmd);
        }

        public CommandsBuilder<State, SystemUnderTest> unknownWeight(IntGen unknownWeightGen) {
            this.unknownWeightGen = Objects.requireNonNull(unknownWeightGen);
            return this;
        }

        public CommandsBuilder<State, SystemUnderTest> commandsTransformer(
                BiFunction<State, Gen<Command<State, SystemUnderTest, ?>>, Gen<Command<State, SystemUnderTest, ?>>>
                        commandsTransformer) {
            this.commandsTransformer = commandsTransformer;
            return this;
        }

        public CommandsBuilder<State, SystemUnderTest> onSuccess(StatefulSuccess<State, SystemUnderTest> fn) {
            onSuccess.add(fn);
            return this;
        }

        public CommandsBuilder<State, SystemUnderTest> onFailure(StatefulFailure<State, SystemUnderTest> fn) {
            onFailures.add(fn);
            return this;
        }

        public Commands<State, SystemUnderTest> build() {
            Gen<Setup<State, SystemUnderTest>> commandsGen;
            Runnable resetCommandsGen;
            if (unknownWeights == null && conditionalCommands == null && conditionalCommandsKnownWeights == null) {
                commandsGen = Gens.pick(new LinkedHashMap<>(knownWeights));
                resetCommandsGen = () -> {};
            } else {
                class DynamicWeightsGen implements Gen<Setup<State, SystemUnderTest>>, Runnable {
                    LinkedHashMap<Setup<State, SystemUnderTest>, Integer> weights;
                    LinkedHashMap<Setup<State, SystemUnderTest>, Integer> conditionalWeights;
                    Gen<Setup<State, SystemUnderTest>> nonConditional;

                    @Override
                    public Setup<State, SystemUnderTest> next(RandomSource rs) {
                        if (weights == null) {
                            // create random weights
                            weights = new LinkedHashMap<>(knownWeights);
                            if (unknownWeights != null) {
                                for (Setup<State, SystemUnderTest> s : unknownWeights)
                                    weights.put(s, unknownWeightGen.nextInt(rs));
                            }
                            nonConditional = weights.isEmpty() ? null : Gens.pick(weights);
                            if (conditionalCommands != null) {
                                conditionalWeights = new LinkedHashMap<>();
                                for (List<Setup<State, SystemUnderTest>> commands : conditionalCommands.values()) {
                                    for (Setup<State, SystemUnderTest> c : commands)
                                        conditionalWeights.put(c, unknownWeightGen.nextInt(rs));
                                }
                            }
                            if (conditionalCommandsKnownWeights != null) {
                                if (conditionalWeights == null) conditionalWeights = new LinkedHashMap<>();
                                for (List<Pair<Setup<State, SystemUnderTest>, Integer>> commands :
                                        conditionalCommandsKnownWeights.values()) {
                                    for (Pair<Setup<State, SystemUnderTest>, Integer> pair : commands)
                                        conditionalWeights.put(pair.left, pair.right);
                                }
                            }
                        }
                        if (conditionalWeights == null) return nonConditional.next(rs);
                        return (r, s) -> {
                            // need to figure out what conditions apply...
                            LinkedHashMap<Setup<State, SystemUnderTest>, Integer> clone = new LinkedHashMap<>(weights);
                            if (conditionalCommands != null) {
                                for (Map.Entry<Predicate<State>, List<Setup<State, SystemUnderTest>>> e :
                                        conditionalCommands.entrySet()) {
                                    if (e.getKey().test(s))
                                        e.getValue().forEach(c -> clone.put(c, conditionalWeights.get(c)));
                                }
                            }
                            if (conditionalCommandsKnownWeights != null) {
                                for (Map.Entry<Predicate<State>, List<Pair<Setup<State, SystemUnderTest>, Integer>>> e :
                                        conditionalCommandsKnownWeights.entrySet()) {
                                    if (e.getKey().test(s)) e.getValue().forEach(p -> clone.put(p.left, p.right));
                                }
                            }
                            Setup<State, SystemUnderTest> select =
                                    Gens.pick(clone).next(r);
                            return select.setup(r, s);
                        };
                    }

                    @Override
                    public void run() {
                        weights = null;
                        nonConditional = null;
                        conditionalWeights = null;
                    }
                }
                DynamicWeightsGen dynamic = new DynamicWeightsGen();
                commandsGen = dynamic;
                resetCommandsGen = dynamic;
            }
            return new Commands<>() {
                @Override
                public Gen<State> genInitialState() {
                    return stateGen.get();
                }

                @Override
                public SystemUnderTest createSut(State state) {
                    return sutFactory.apply(state);
                }

                @Override
                public Gen<Command<State, SystemUnderTest, ?>> commands(State state) throws Throwable {
                    if (preCommands != null) preCommands.accept(state);
                    Gen<Command<State, SystemUnderTest, ?>> map =
                            commandsGen.map((rs, setup) -> setup.setup(rs, state));
                    return commandsTransformer == null ? map : commandsTransformer.apply(state, map);
                }

                @Override
                public void destroyState(State state, Throwable cause) throws Throwable {
                    resetCommandsGen.run();
                    if (destroyState != null) destroyState.accept(state, cause);
                }

                @Override
                public void destroySut(SystemUnderTest sut, Throwable cause) throws Throwable {
                    if (destroySut != null) destroySut.accept(sut, cause);
                }

                @Override
                public void onSuccess(State state, SystemUnderTest sut, List<String> history) throws Throwable {
                    for (var fn : onSuccess) fn.onSuccess(state, sut, history);
                }

                @Override
                public void onFailure(State state, SystemUnderTest sut, List<String> history, Throwable cause)
                        throws Throwable {
                    for (var fn : onFailures) fn.onFailure(state, sut, history, cause);
                }
            };
        }
    }
}
