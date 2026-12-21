# thresh

A parallel data-processing engine for avin. You describe a pipeline over a dataset with
collection-style operations (`map`, `filter`, `flatMap`, `reduceByKey`, `join`, …); thresh
turns it into a plan, splits the data into partitions, runs every step on all partitions at once,
shuffles records between workers by key, and hands back the result.

```
textFiles("books/*.txt")?
  .flatMap(words)
  .map(w -> (w, 1))
  .reduceByKey(_ + _)
  .collect()
```

Status: in design. See `design.md`.

thresh runs on one machine first, with partitions on threads and actors. A distributed version
(a driver, workers on other machines, a network shuffle) follows.
