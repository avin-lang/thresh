# thresh — design (draft 1, 2026-12-21)

## What it is

A parallel data-processing engine. A `Dataset[T]` is a **lazy plan**: transformations build a
tree of steps and nothing runs until an action (`collect`, `count`, `reduce`, `save`, …) asks for a
result. The data is split into **partitions**; each step runs on every partition in parallel; steps
that need records grouped by key are separated by a **shuffle**, which sends each record to the
partition that owns its key.

## Two purposes

1. **A real engine** for avin programs that process more data than one loop should.
2. **A stressor for avin.** thresh uses every language feature where the feature fits naturally,
   and `coverage.md` records where each one is used, or why it is not. A feature forced in only to
   tick a box is not a use. A gap or bug in avin found here is reported to the avin session, never
   worked around.

Its single-machine core, polished, is the closing chapter of the book *Abstraction, Versatility,
Intuition, Naturalness: The Avin Language for Working Programmers* (`edadma/tour`). That chapter's
shuffle figure, drawn from a traced run, is the book's cover. So the core's code has to read well
enough to be printed and explained.

## The first milestone: useful in its own right (user, 2026-12-21)

*"I should be able to write a serious program in avin that processes a huge amount of data, and run
the program the normal way and then under thresh, and see a speedup."* thresh is worked on until
this holds; the book waits for it. Concretely:

- **Inputs larger than memory.** A source reads files lazily, a partition at a time, by byte ranges
  split on line boundaries; nothing requires the whole dataset in memory. A shuffle that outgrows
  its memory budget spills to disk.
- **The same program, two ways.** A thresh program runs under the sequential executor (one thread,
  the reference meaning) or the parallel executor, chosen at run time (a flag or environment
  variable), with identical results.
- **A benchmark suite** (`bench/`): several serious workloads (word count over a multi-gigabyte
  text corpus, group-and-aggregate over a large CSV of generated sales records, a join of two large
  tables, a sort), each written **twice**: as an ordinary avin program with loops and collections,
  and with thresh. A generator makes the data at a chosen size (1 GB, 10 GB). `bench/RESULTS.md`
  records plain avin, thresh sequential and thresh parallel, times and peak memory, on this machine
  (18 cores, 64 GB).
- **The bar:** thresh parallel clearly beats the plain program on every workload, scaling with
  cores on CPU-bound work, and handles the size at which the plain in-memory program runs out of
  memory.

## Stages

| # | Stage | Contents |
|---|---|---|
| 1 | Plans and narrow steps (and the optimizer: plan rewrites by deep pattern matching) | `Dataset[T]`; sources (`parallelize`, `textFile(s)`, CSV, SIFT); `map`, `filter`, `flatMap`, `mapPartitions`, `union`, `sample`; actions `collect`, `count`, `reduce`, `fold`, `take`, `foreach`, `save`; a sequential executor that defines the meaning every later executor must match |
| 2 | The shuffle | key-value datasets; a hash partitioner and a range partitioner; `groupByKey`, `reduceByKey`, `aggregateByKey`, `sortByKey`, `distinct`, `join` (inner, left, right, full), `cogroup`; splitting the plan into stages at each shuffle |
| 3 | Parallel execution | executors on lightweight threads and on actors; tasks; a failed task as an error value naming its stage and partition; retries; `cache`; the optional **trace** (each record's partition slot and reducer slot) that draws the shuffle figure |
| 4 | Working with it | a REPL session with thresh ready; a terminal progress line per stage; `explain()` printing the plan; metrics (time, records, shuffle bytes, skew per stage) |
| 5 | Distributed | a driver and workers over the network; the network shuffle; worker loss and recomputation from the plan |
| 6 | Operations | modelled on marshal: a daemon and CLI (`submit`, `ls`, `status`, `tail`, `kill`, `history`, `stats`), `thresh top`, a JSON events stream, a remote API; memory per stage **learned from past runs**, the way marshal learns per owner and kind; a web dashboard on the same API |

The milestone above needs stages 1–3, file sources that stream, spilling, and the benchmark suite.
The book takes stages 1–3 and the REPL from stage 4.

## Work order (items, one agent each)

1. **core**: `Dataset[T]` as a lazy plan; `parallelize`; `map`, `filter`, `flatMap`,
   `mapPartitions`, `union`; actions `collect`, `count`, `reduce`, `fold`, `take`, `foreach`; the
   sequential executor; the laws as property tests.
2. **files**: streaming text sources split by byte ranges on line boundaries; `textFile`,
   `textFiles` (globs); `saveAsTextFile`; CSV and SIFT sources.
3. **shuffle**: key-value datasets, partitioners, `reduceByKey`, `groupByKey`, `aggregateByKey`,
   `distinct`, `sortByKey`, joins; stages split at shuffles; still sequential.
4. **parallel**: the parallel executor on lightweight threads; the executor chosen at run time;
   failed tasks as error values; the laws across executors.
5. **spill**: memory budget for the shuffle; spilling sorted runs to disk and merging them.
6. **bench**: the data generator, the workloads in plain avin and in thresh, `RESULTS.md`.
7. **optimizer**: plan rewrites by deep pattern matching (map fusion, filter pushdown, shuffle
   elision), with tests that the rewritten plan gives the same result.
8. Then whatever the benchmark shows is slow.

## The plan and its executors

`Dataset[T]` (`dev/avinlang/thresh/dataset.avin`) is a `data` type whose variants are the steps:
`Source(partitions, open)`, `Mapped`, `Filtered`, `FlatMapped`, `PartitionsMapped`, `Union`. A step
that changes the record type (`Mapped[A](input: Dataset[A], f: (A) -> T)`) holds its input's type
as a hidden variant parameter, so a plan of any length is one well-typed value and a `match` arm
over it never needs a cast.

- **A partition is a stream.** `openPartition(dataset, i)` answers an `Iterator[T]` built from the
  source's own `open(i)` through each step, reading the source only as far as it is read. Nothing
  holds a partition in memory unless a step or an action asks for it (`collect`, `take`). A file
  source is a `Source` whose `open(i)` reads byte range `i`; nothing else changes.
- **Meaning and scheduling are apart.** `partitionCount` and `openPartition` define what every
  partition holds. An `Executor` only decides when and where each partition runs:
  its one abstract method, `runTasks(count, task)`, runs `task(0)` to `task(count - 1)` and answers the
  results in that order; `runPartitions(dataset, task)`, written on it, applies `task` to every
  partition's stream. A task that needs its partition's number (`saveAsTextFile`) uses `runTasks`. `Sequential` runs them one after another and is the reference. Every action
  is a per-partition task plus a combination of the results in partition order, so the parallel
  executor (work order 4) has nothing to change in the actions.
- **The executor is a contextual parameter** of every action, defaulting to `Sequential`: a program
  picks another with `given executor: Executor = …`, or passes one by name for one action.
- **A shuffle (work order 3) is where this stops being enough**: its output partition `j` depends on
  every input partition. It will be a step whose `openPartition` reads a stage's materialized (later
  spilled) output, and the executor will run the stage before it; the narrow steps stay as they are.

### Files (decided 2026-12-21)

`textFile`, `textFiles` and `saveAsTextFile` are in `files.avin`, `csvFile` in `csv.avin`.

- **A file is split into byte ranges, and a line belongs to the range its first byte is in.** A range
  that does not start the file starts reading one byte early and passes one line, so it begins at the
  first line that starts inside it; it reads its last line past its end. No line is split, so no
  character is. One partition covers 32 MiB unless the program names a count.
- **A split is read 256 KiB at a time, and the file is open only while a block is read.** A stream
  left half read (`take`) holds no file open; with the file open for the life of the stream, `take(1)`
  over 3,000 partitions ran out of descriptors where the process may open 64. Memory is one block and
  its lines for each partition being read, whatever the file's size.
- **Where errors surface.** What the program can act on is the `Err` of the call that makes the
  dataset, which opens every file once to learn its size: a missing file, a directory, a file that may
  not be read, a glob that finds nothing, a CSV header that is not CSV (`IoError | CsvError`).
  `saveAsTextFile` is an action, so its write errors are its own `Err`. A file that stops being readable
  between the two is a trap naming the file: every step's stream would otherwise have to carry a
  `Result`. The parallel executor turns that trap into a failed task's error value.
- **A malformed CSV row is a record**, `Err(BadRow)` in its place, so the program drops, counts or
  refuses bad rows with the ordinary steps. It names the row's byte offset, not its line number, which a
  partition cannot know without reading everything before it.
- **A CSV row is one line.** A byte range cannot tell whether it starts inside a quoted field, so a
  quoted field may not hold a line end. The first and last lines of such a row are `BadRow`s; a line
  wholly inside the field can read as a row of its own.
- **Bytes that are not UTF-8 become U+FFFD**, as in the standard library's own line reader.
- **`saveAsTextFile` makes its directory** and refuses one that exists, so two runs never mix. A failure
  leaves the files already written.
- **SIFT waits for the sift package.** In full SIFT a positional row depends on the directives and
  records before it, so a byte range cannot be read alone. SIFT Lines (sift's `stateless.md`) is made
  for it, but its reader, `SiftReader(stateless = true)`, is not implemented; the full reader accepts
  what the profile refuses, and then a record's meaning would depend on where the splits fall.

### `Dataset[T]` is invariant (decided 2026-12-21)

A `Dataset[Dog]` is not a `Dataset[Animal]`; `dogs.map[Animal](d -> d)` widens one, at the cost of
one step the optimizer can fuse away. Covariance was weighed and refused:

- A refined variant fixes only invariant parameters. The shuffle's steps fix the record type
  (`ReducedByKey[K, V](input: Dataset[(K, V)], f: (V, V) -> V) -> Dataset[(K, V)]`, and a sort's
  `K: Ord` gained in the arm), so a covariant `Dataset` would lose exactly the typing the plan's
  later steps need.
- `Filtered(input: Dataset[T], keep: (T) -> bool)` takes `T` in, which `+T` forbids; the variant
  form that would allow it, `Filtered[A: T](…)`, bounding a variant parameter by the type's own
  parameter, is refused by avin (reported to the avin session).
- Records in a dataset are mostly tuples and small value types, where variance does not apply at
  all, so the widening `map` is rare.

## Laws every executor keeps

Stated as contracts and tested as properties across executors:

- The result of a plan does not depend on the executor, the number of partitions or the scheduling
  order. Where order is not part of the operation, results are compared as multisets.
- A shuffle loses and duplicates no record: the multiset of records after it equals the multiset
  before.
- Every record with a given key lands in exactly one partition, the one the partitioner names.
- `reduceByKey(f)` equals `groupByKey().mapValues(_.reduce(f))` for an associative `f`.
- `reduce(f)` for an associative `f`, and `fold(zero, f)` for a `zero` that is an identity of `f`,
  do not depend on the number of partitions; `foreach` visits each record once, in order within a
  partition, with the order of partitions the executor's.

The laws are checked by `tests/laws.avin` on generated inputs at every partition count from 1 to
12, under `Sequential` and under a test executor that runs the partitions backwards.

## Open questions

- Partitions of records held in memory only at first, or spilling to disk from stage 2?
- The row API: tuples and user records only, or also a schema'd row (SIFT schemas)?
