# Language coverage

Where thresh uses each part of avin, by spec chapter (`avin/docs/content/spec/`). "Planned" until
the code exists; then the file and declaration. A feature thresh has no natural use for says why.

| Spec chapter | Use |
|---|---|
| types: integers, BigInt | `count` answers a `long`, counted by `countRecords` (`dataset.avin`); `run` computes partition bounds in `long` so `length * index` cannot overflow (`dataset.avin`); wrapping multiplication and a logical shift spread a hash (`HashPartitioner`, `partitioner.avin`) |
| types: BigDecimal | planned: the money-summing example (exact totals per key) |
| types: Rational | planned: exact averages per key (`mean` without rounding) |
| types: Complex, Quaternion | none natural; leave unused unless an example needs it |
| types: string, Unicode | tests: `flatMap splits Unicode text into words`, `fold joins Unicode text in order` (`tests/`); lines of several-byte characters read whole at every split (`tests/files.avin`); planned: tokenizing with normalization, display width in the progress line |
| types: tuples, patterns in lambdas | tests: `datasets of nested tuples` destructures `((name, (n, _))) -> …`; `nextBlock` takes apart `Ok((lines, end))` (`files.avin`); key-value records are `(k, v)`, destructured in the steps and loops of `keyed.avin` and `shuffle.avin` |
| types: function types, placeholder lambdas, partial functions | every step holds a function (`Dataset` variants, `dataset.avin`); a generic function passed as a value, `runPartitions(self, countRecords)` (`Dataset.count`); planned: `collect` with a partial function |
| by-name | the `zero` of `aggregateByKey` is evaluated anew for each key of each map partition (`keyed.avin`); planned: lazy sources and `cache` |
| declarations: data, impl, object, trait | `data Dataset[T]` with an `impl[T]` of the transformations and actions; `trait Executor`, whose `runPartitions` is a default body over `runTasks`; `object Sequential: Executor` (`executor.avin`); `trait Partitioner[K]` and its two classes, a public `val` parameter implementing `partitions` (`partitioner.avin`); `trait ShuffleOutput` with `records` a default body over `blocks` (`shuffle.avin`) |
| declarations: clauses | `partitionCount` (`dataset.avin`) and `finalStage` (`stage.avin`), one clause per step; overloads by parameter types: `textFile`, `textFiles`, `csvFile` with and without a partition count |
| declarations: doc comments, tests | every public declaration; `avin doc --check` clean; `@test(should_trap: …)` for the refused partition counts, an empty `reduce` and a negative `take`; default arguments that read `self`, `partitions: int = partitionCount(self)` (`keyed.avin`) |
| operators and control flow | `match` in `Dataset.reduce`; `defer` closes each file (`files.avin`, `csv.avin`); `loop` in `firstRow`; planned: word operators (`rem`, `mod`, `div`) in partitioning |
| derivation | none natural yet: every step holds functions, which have no `Eq` or `Hash`; planned: record types in examples |
| equality and memory | planned: identity vs equality in `cache`; value types for small records |
| unions | `csvFile` answers `IoError | CsvError`, `?` passing each kind on (`csv.avin`), told apart by type patterns in `tests/csv.avin` |
| refined variants | hidden type parameters: `Mapped[A]`, `FlatMapped[A]`, `PartitionsMapped[A]` hold their input's record type (`Dataset`, `dataset.avin`), taken apart by `finalStage`'s clauses; variants that fix `T`: `ReducedByKey[K, V] -> Dataset[(K, V)]`, `GroupedByKey`, `Cogrouped`; `AggregatedByKey` fixes its key and hides its value type; `SortedByKey[K: Ord, V]` gives its arm the order (`stage.avin`); planned: a task's life as a typed state machine |
| deep pattern matching | `rowsOf` matches `Err(CsvError(problem, _, column))` (`csv.avin`); tests match `Err(IoError(NotFound, _, _))`; tests: `the plan is its steps, taken apart by match` matches `Filtered(Mapped(Source(1, _), _), _)`; planned: the optimizer's rewrites (`Mapped(Mapped(src, f), g)` fuses, `Filter` moves below `Map`, a `ReduceByKey` over a hash-partitioned input skips its shuffle), extractors for input lines, sequence patterns in tokenizing |
| generics | `Dataset[T]` and its methods' own parameters (`map[U]`); generic trait methods `Executor.runTasks[R]` and `runPartitions[T, R]`; `impl[T: Display] Dataset[T]` gives `saveAsTextFile` only to records that show as text (`files.avin`); `impl[K, V] Dataset[(K, V)]` gives the key-value steps to pairs alone, and `impl[K: Ord, V]` gives `sortByKey` to keys with an order (`keyed.avin`), both pinned by `tests/joins.avin`; invariance decided in `design.md` and pinned by `tests/variance.avin` (`assertRefused`) |
| contextual parameters | every action takes `using executor: Executor = Sequential` (`Dataset` impl); tests pass one by name (`collect(executor = Backwards)`) and give one in scope (`given runner: Executor = Backwards`); a method's own given reaches a call inside it (`reduce` calls `reduceOption`); `finalStage`'s clauses pass theirs to every stage they run (`stage.avin`) |
| collections | each partition is an `Iterator` transformed lazily (`Stage.through`); `Vector.tabulate` in `Sequential`; `Iterator.unfold` streams a split block by block, `Buffer` gathers a block (`files.avin`); `LinkedMap` totals keys in the order first met, `PriorityQueue` merges sorted runs through `Iterator.unfold`, `search` halves the range bounds, a stable `sortBy`, a `for … yield` over views pairs a join lazily (`shuffle.avin`, `partitioner.avin`, `keyed.avin`) |
| errors | `fail` for `reduce` of an empty dataset; file sources answer a `Result`, `?` throughout; `data BadRow` with `impl Error` (`csv.avin`); planned: a failed task as an error value |
| contracts | `parallelize` requires a positive partition count, `take` a non-negative count, a file a positive partition count (`dataset.avin`, `files.avin`, written as 0.0.80's `require(…)` call until clauses ship), the range partitioner a usable number of ordered bounds (`partitioner.avin`); planned: partitioner output in range; shuffle conservation |
| verification | planned: prove the partitioner's index is in range; prove the hash partitioner total |
| threads | planned: the threaded executor |
| actors | planned: the actor executor; the driver and workers in stage 5 |
| time | planned: stage timing and metrics |
| json, regex, strings and formatting | interpolated messages in the contracts; `f"…%05d"` names part files (`files.avin`); planned: `saveAsJson`; tokenizing; the progress line and `explain()` |
| system library | `avin.fs`: open, seek, read lines, list, glob, create (`files.avin`); tests: `avin.process.residentBytes`, temporary directories |
| packages | depends on avin-lang/csv (`avin.hocon`, `csv.avin`); planned: avin-lang/sift, once it reads SIFT Lines |
| resources | planned: sample datasets for the examples and tests |
| c-bindings, sysl-bindings | none planned; maybe compression for spill files |
| ui | none in the core; the stage-6 dashboard is web |
