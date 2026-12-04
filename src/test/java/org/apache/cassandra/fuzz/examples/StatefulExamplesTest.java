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

package org.apache.cassandra.fuzz.examples;

import static org.apache.cassandra.fuzz.Stateful.commands;
import static org.apache.cassandra.fuzz.Stateful.stateful;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import org.apache.cassandra.fuzz.Gen;
import org.apache.cassandra.fuzz.Gens;
import org.apache.cassandra.fuzz.IntGen;
import org.apache.cassandra.fuzz.Stateful.Command;
import org.apache.cassandra.fuzz.Stateful.SimpleCommand;
import org.junit.jupiter.api.Test;

class StatefulExamplesTest {
    // @start region="stateful-merged-state"
    static final class KeyValueState {
        private final Map<String, Integer> model = new HashMap<>();
        private final TreeMap<String, Integer> sut = new TreeMap<>();

        void put(String key, int value) {
            assertThat(sut.put(key, value)).isEqualTo(model.put(key, value));
        }

        void get(String key) {
            assertThat(sut.get(key)).isEqualTo(model.get(key));
        }

        void remove(String key) {
            assertThat(sut.remove(key)).isEqualTo(model.remove(key));
        }

        boolean isEmpty() {
            return model.isEmpty();
        }
    }
    // @end

    @Test
    void mergedStateAndSut() {
        // @start region="stateful-merged"
        Gen<String> keys = Gens.pick("k1", "k2", "k3", "k4");
        IntGen values = Gens.ints().between(0, 100);

        stateful()
                .check(commands(() -> rs -> new KeyValueState())
                        .add((rs, state) -> {
                            String key = keys.next(rs);
                            int value = values.nextInt(rs);
                            return new SimpleCommand<>("put(" + key + ", " + value + ")", s -> s.put(key, value));
                        })
                        .add((rs, state) -> {
                            String key = keys.next(rs);
                            return new SimpleCommand<>("get(" + key + ")", s -> s.get(key));
                        })
                        .addIf(s -> !s.isEmpty(), (rs, state) -> {
                            String key = rs.pickUnorderedSet(state.model.keySet());
                            return new SimpleCommand<>("remove(" + key + ")", s -> s.remove(key));
                        })
                        .build());
        // @end
    }

    // @start region="stateful-model-and-sut"
    static final class Model {
        final Map<String, Integer> expected = new HashMap<>();
    }

    static final class InMemoryStore {
        private final Map<String, Integer> data = new HashMap<>();

        Integer put(String key, int value) {
            return data.put(key, value);
        }

        Integer get(String key) {
            return data.get(key);
        }

        Integer remove(String key) {
            return data.remove(key);
        }
    }
    // @end

    @Test
    void separateModelAndSut() {
        // @start region="stateful-commands"
        Gen<String> keyGen = Gens.pick("k1", "k2", "k3", "k4");
        IntGen valGen = Gens.ints().between(0, 100);

        stateful()
                .check(commands(() -> rs -> new Model(), model -> new InMemoryStore())
                        .add(3, (rs, model) -> {
                            String key = keyGen.next(rs);
                            int value = valGen.nextInt(rs);
                            return new Command<Model, InMemoryStore, Integer>() {
                                @Override
                                public Integer apply(Model m) {
                                    return m.expected.put(key, value);
                                }

                                @Override
                                public Integer run(InMemoryStore sut) {
                                    return sut.put(key, value);
                                }

                                @Override
                                public void checkPostconditions(
                                        Model m, Integer expected, InMemoryStore sut, Integer actual) {
                                    assertThat(actual).isEqualTo(expected);
                                }

                                @Override
                                public String detailed(Model m) {
                                    return "put(" + key + ", " + value + ")";
                                }
                            };
                        })
                        .add(2, (rs, model) -> {
                            String key = keyGen.next(rs);
                            return new Command<Model, InMemoryStore, Integer>() {
                                @Override
                                public Integer apply(Model m) {
                                    return m.expected.get(key);
                                }

                                @Override
                                public Integer run(InMemoryStore sut) {
                                    return sut.get(key);
                                }

                                @Override
                                public void checkPostconditions(
                                        Model m, Integer expected, InMemoryStore sut, Integer actual) {
                                    assertThat(actual).isEqualTo(expected);
                                }

                                @Override
                                public String detailed(Model m) {
                                    return "get(" + key + ")";
                                }
                            };
                        })
                        .addIf(model -> !model.expected.isEmpty(), (rs, model) -> {
                            String key = rs.pickUnorderedSet(model.expected.keySet());
                            return new Command<Model, InMemoryStore, Integer>() {
                                @Override
                                public Integer apply(Model m) {
                                    return m.expected.remove(key);
                                }

                                @Override
                                public Integer run(InMemoryStore sut) {
                                    return sut.remove(key);
                                }

                                @Override
                                public void checkPostconditions(
                                        Model m, Integer expected, InMemoryStore sut, Integer actual) {
                                    assertThat(actual).isEqualTo(expected);
                                }

                                @Override
                                public String detailed(Model m) {
                                    return "remove(" + key + ")";
                                }
                            };
                        })
                        .build());
        // @end
    }
}
