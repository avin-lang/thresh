# Language coverage

Where thresh uses each part of avin, by spec chapter (`avin/docs/content/spec/`). "Planned" until
the code exists; then the file and declaration. A feature thresh has no natural use for says why.

| Spec chapter | Planned use |
|---|---|
| types: integers, BigInt | record counts, partition indices, hashing |
| types: BigDecimal | the money-summing example (exact totals per key) |
| types: Rational | exact averages per key (`mean` without rounding) |
| types: Complex, Quaternion | none natural; leave unused unless an example needs it |
| types: string, Unicode | tokenizing text (normalization so "café" counts once), display width in the progress line |
| types: tuples, patterns in lambdas | key-value records `(k, v)`, `((k, v)) -> …` |
| types: function types, placeholder lambdas, partial functions | every transformation; `collect` with a partial function (filter + map) |
| by-name | lazy sources and `cache` (computed on first use) |
| declarations | throughout |
| operators and control flow | throughout; word operators (`rem`, `mod`, `div`) in partitioning |
| derivation | `Eq`, `Hash`, `Debug` for record types in examples and for plan nodes |
| equality and memory | identity vs equality in `cache`; value types for small records |
| unions | the plan as a union of step kinds, run by `match` |
| deep pattern matching | the plan optimizer rewrites nested plan shapes: `Map(Map(src, f), g)` fuses into one step, `Filter` moves below `Map` where it can, a `ReduceByKey` over an already hash-partitioned input skips its shuffle; also extractors for parsing input lines, list/sequence patterns in tokenizing, comparison patterns in the partitioner |
| refined variants | a task's life as a typed state machine (queued → running → done/failed) |
| generics | `Dataset[T]`, `PairDataset[K, V]`, partitioners over `K` |
| contextual parameters | `Hash[K]` and `Ordering[K]` supplied for keys; a default executor in scope |
| collections | the work inside each partition |
| errors | a failed task, a missing file, a malformed CSV row as error values |
| contracts | partition count positive; partitioner output in range; shuffle conservation |
| verification | prove the partitioner's index is in range; prove the hash partitioner total |
| threads | the threaded executor |
| actors | the actor executor; the driver and workers in stage 5 |
| time | stage timing and metrics |
| json, regex, strings and formatting | `saveAsJson`; tokenizing; the progress line and `explain()` |
| system library | files, directories, globbing for `textFiles` |
| packages | depends on avin-lang/csv and avin-lang/sift |
| resources | sample datasets for the examples and tests |
| c-bindings, sysl-bindings | none planned; maybe compression for spill files |
| ui | none in the core; the stage-6 dashboard is web |
