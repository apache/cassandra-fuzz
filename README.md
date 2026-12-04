# Apache Cassandra Fuzz

Property-based testing and fuzzing utilities for Apache Cassandra (JDK 21+ library).

All code examples below are extracted directly from runnable JUnit tests under `src/test/java/org/apache/cassandra/fuzz/examples/` and verified on every `just check`. Run `just lint` to re-sync snippets after editing example tests.

## Generators (`Gen`, `IntGen`, `LongGen`, `Gens`)

`Gen<T>` generates values from a `RandomSource`. `IntGen` and `LongGen` mirror the `Gen` API for primitives without boxing, and expose `.boxed()` to convert to `Gen<Integer>` / `Gen<Long>`.

### Composing Generators

<!-- snippet: gen-compose -->
```java
// Primitive IntGen / LongGen avoid boxing; call boxed() when a Gen<Integer> is needed
IntGen ageGen = Gens.ints().between(18, 100);
LongGen idGen = Gens.longs().between(1, 1_000_000);
Gen<String> nameGen = Gens.strings().ascii().ofLengthBetween(3, 12);

// Compose generators into domain objects
Gen<Person> personGen = r -> new Person(nameGen.next(r), ageGen.nextInt(r));

// Transform and filter
IntGen evenAges = ageGen.filter(age -> age % 2 == 0);
Gen<String> labelGen = idGen.mapToObj(id -> "user-" + id);
```
<!-- end-snippet -->

### Weighted Selection & Meta-Randomness

<!-- snippet: gen-weighted-and-meta -->
```java
// Weighted selection across generators
Gen<String> roleGen = Gens.<String>oneOf()
        .add(5, Gens.constant("reader"))
        .add(2, Gens.constant("writer"))
        .add(1, Gens.constant("admin"))
        .build();

// Meta-randomness: pick a distribution first, then sample from it
Gen<Gen<Level>> levelDistributions = Gens.enums().allMixedDistribution(Level.class);
Gen<Level> levelGen = levelDistributions.next(rs);

// Collections sized by a range
Gen<List<Level>> teamGen = Gens.lists(levelGen).ofSizeBetween(1, 5);
```
<!-- end-snippet -->

## Stateless Property Testing (`Property.qt()`)

`Property.qt()` runs randomized property tests with a reproducible seed and passes a `RandomSource` (with helpers like `fork()`, `decide(...)`, `pick(...)`, and `asJdkRandom()` for `java.util.random.RandomGenerator` interop).

### Using `RandomSource` Directly

<!-- snippet: property-random -->
```java
qt().check(rs -> {
    int value = rs.nextInt(1, 100);
    RandomSource child = rs.fork();
    boolean coin = child.decide(0.5);
    String chosen = rs.pick("a", "b", "c");

    // Interop with JDK APIs expecting java.util.random.RandomGenerator
    List<String> items = new ArrayList<>(List.of("x", "y", "z"));
    Collections.shuffle(items, rs.asJdkRandom());

    assertThat(value).isBetween(1, 99);
    assertThat(chosen).isIn("a", "b", "c");
    assertThat(coin).isIn(true, false);
    assertThat(items).containsExactlyInAnyOrder("x", "y", "z");
});
```
<!-- end-snippet -->

### Using `forAll(...)` with Generators

<!-- snippet: property-for-all -->
```java
// Single generator (IntGen converted via boxed())
qt().forAll(Gens.ints().between(0, 1_000).boxed())
        .check(n -> assertThat(n).isBetween(0, 1_000));

// Multiple generators
qt().forAll(
                Gens.strings().ascii().ofLengthBetween(0, 20),
                Gens.lists(Gens.ints().between(1, 10).boxed()).ofSizeBetween(0, 5))
        .check((str, nums) -> {
            assertThat(str.length()).isBetween(0, 20);
            assertThat(nums).allSatisfy(v -> assertThat(v).isBetween(1, 10));
        });
```
<!-- end-snippet -->

## Stateful Property Testing (`Stateful.stateful()`)

`Stateful.stateful()` generates randomized sequences of commands and validates a system under test (SUT) against a reference model.

### Merged State & SUT (Most Common)

In most stateful tests, a single `State` class holds both the model and the SUT, and commands use `SimpleCommand` with the single-argument `commands(() -> ...)` overload:

<!-- snippet: stateful-merged-state -->
```java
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
```
<!-- end-snippet -->

<!-- snippet: stateful-merged -->
```java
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
```
<!-- end-snippet -->

### Separate Model & SUT

When you want to decouple model transitions from SUT execution and postcondition checks, pass both a state generator and a SUT factory to `commands(stateGen, sutFactory)`:

<!-- snippet: stateful-model-and-sut -->
```java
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
```
<!-- end-snippet -->

### Defining and Running Commands

<!-- snippet: stateful-commands -->
```java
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
```
<!-- end-snippet -->
