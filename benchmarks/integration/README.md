# Cost of protected reads

What [protected reads](../../docs/integration/README.md) cost, and whether held
knowledge stays out of the output, with 100, 1,000 and 10,000 dependencies.

```bash
python -m benchmarks.integration.run --output benchmarks/integration/results-sqlite.json

export NCP_PGVECTOR_DSN=postgresql://... NCP_REDIS_URL=redis://...
python -m benchmarks.integration.run --backend pgvector --output benchmarks/integration/results-pgvector.json
```

The model is a local function that repeats its context, so no provider is
called. Timings are reported and not gated. The exit status is 1 if held text
reaches an output, a stale memo is used, a stream goes on after its source was
corrected, a readable chunk is left out, a change is not reported, or a control
fails: without the guard, held text, stale answers and streams that go on must
appear, otherwise the zeros below would prove nothing.

The raw results are in `results-sqlite.json` and `results-pgvector.json`: 50 warm
and 10 cold requests per arm (`run` and context; reports 10 times), at revision
`a0ac9d6`, on 4 vCPUs of an Intel Xeon at 2.10 GHz, Linux, Python 3.13.18, SQLite
3.55.0, with PostgreSQL and Redis on the same machine and nothing else running.
That took 6 minutes for SQLite and 10 for pgvector.

## Results

`get_context`, warm, p50 / p95 in ms, and SQL statements per request (store + sidecar):

| Backend | Dependencies | No guard | Guard | Guard, 10% held | Statements: no guard, guard, held |
|---|---|---|---|---|---|
| SQLite | 100 | 9 / 10 | 17 / 19 | 20 / 22 | 21+0, 27+42, 34+42 |
| SQLite | 1,000 | 45 / 48 | 52 / 53 | 55 / 58 | 21+0, 27+42, 34+42 |
| SQLite | 10,000 | 379 / 435 | 406 / 462 | 406 / 453 | 21+0, 27+42, 48+42 |
| pgvector | 100 | 11 / 12 | 18 / 19 | 22 / 25 | 5+0, 11+42, 18+42 |
| pgvector | 1,000 | 67 / 71 | 74 / 79 | 77 / 81 | 5+0, 11+42, 18+42 |
| pgvector | 10,000 | 646 / 732 | 655 / 724 | 642 / 742 | 5+0, 11+42, 32+42 |

Cold (a new store and guard for each request), p50 in ms:

| Backend | Dependencies | No guard | Guard | Guard, 10% held |
|---|---|---|---|---|
| SQLite | 100 / 1,000 / 10,000 | 10 / 44 / 409 | 15 / 54 / 342 | 20 / 46 / 405 |
| pgvector | 100 / 1,000 / 10,000 | 38 / 94 / 671 | 52 / 108 / 678 | 58 / 113 / 687 |

### Streams

A guarded `stream` checks everything the answer rests on before each piece. The
provider here sends 21 pieces without a pause, so the time between two pieces is
NCP's own. Without a guard it is below 0.01 ms, with no statements. With one, per
piece, p50 / p95 in ms:

| Backend | Dependencies, held | Alone | While others write | With `task_id` | Statements per piece, with `task_id` |
|---|---|---|---|---|---|
| SQLite | 100, none | 2.2 / 3.0 | 3.6 / 6.1 | 4.7 / 5.0 | 3+12, 5+39 |
| SQLite | 10,000, none | 2.2 / 2.3 | 3.3 / 5.4 | 4.2 / 4.8 | 3+12, 5+39 |
| SQLite | 10,000, 10% | 9.9 / 10.5 | 14.0 / 18.2 | 16.5 / 17.1 | 9+12, 14+39 |
| pgvector | 100, none | 2.1 / 2.4 | 2.4 / 3.1 | 4.8 / 5.3 | 3+12, 5+39 |
| pgvector | 10,000, none | 2.2 / 2.7 | 2.4 / 3.2 | 4.8 / 5.5 | 3+12, 5+39 |
| pgvector | 10,000, 10% | 13.8 / 16.5 | 15.8 / 19.4 | 23.1 / 27.0 | 9+12, 14+39 |

"While others write" has a second thread that rewrites an unrelated chunk about
every 5 ms, also while the context is assembled. No stream was interrupted by it.
When the chunk an answer rests on is corrected in the middle, all 5 streams of
each arm stopped before the next piece; without the guard all went on to the end.

The cost follows the number of pieces and holds, not the size of the project. An
answer of 500 single tokens over 1,000 holds waits 5 to 12 seconds in total for
these checks, so let the provider send larger pieces.

### The same for every size and backend

| | Result |
|---|---|
| Held texts or ids in contexts, answers and reports | 0 (without the guard: at least 10) |
| Readable chunk left out (false exclusion) | 0 |
| Requests that found the chunk they asked for, where it was readable | all |
| Stale answers after a hold, repeated question | 0 of 10 (without the guard: 10 of 10) |
| Requests until a hold applies | 1, the next one |
| Changes the next status reported | 10 of 10, no false alarm before |
| Tokens returned | 105 to 106, the same with and without the guard |

From ingesting a changed source to a status that asks the task to check it again
took 20 to 47 ms at p50.

Reports at p50, in ms, no holds:

| Report | SQLite 100 / 1,000 / 10,000 | pgvector 100 / 1,000 / 10,000 |
|---|---|---|
| `status` | 0.8 / 0.8 / 0.8 | 0.7 / 0.8 / 0.8 |
| `coverage`, 20 keys | 69 / 479 / 616 | 106 / 856 / 898 |
| `debt` | 63 / 492 / 619 | 96 / 805 / 879 |

## Compared with the reviewed version

The version before the review fixes (`526d81b`) was measured again right after,
under the same conditions, because the earlier published run (`9aec809`) had
outliers. pgvector, 10,000 dependencies:

| | Published before | `526d81b`, measured again | Now |
|---|---|---|---|
| Context, no guard, p50 / p95 | 666 / 761 | 650 / 730 | 646 / 732 |
| Context, guard | 687 / 769 | 651 / 732 | 655 / 724 |
| Context, guard, 10% held | 662 / 915 | 664 / 765 | 642 / 742 |
| Statements, guard | 11+30 | 11+30 | 11+42 |
| Statements, guard, 10% held | 26+30 | 26+30 | 32+42 |
| `coverage`, no holds, p50 | 772 | 711 | 898 |
| `debt`, no holds, p50 | 795 | 703 | 879 |

- A context takes the same time within the noise. The 915 ms did not come back
  with the old code either. It does send 12 more sidecar statements, and a few
  more to the store with holds: what it shows is compared again with what was read.
- **`coverage` and `debt` are about 25% slower here.** The likely reason, which was
  not profiled: since the fixes in the snapshots they read all
  contradiction edges and check more, so that nothing hidden shapes the answer.
- Streams were not measured before. They checked only grants and holds between
  pieces then, not the sources.

## What costs more, and why

- **A context costs about 6 to 26 ms more** at p50 without holds. The principal,
  the holds and the sources are checked before the search, on its results and
  again before returning. In a small project that is a large share (up to 80%), at
  10,000 dependencies 1 to 7%, where the search itself dominates.
- **It is per batch, not per chunk.** `resolve` takes 3 store statements for 1, 10
  or 100 ids and 9 for 1,000. Time still grows with the ids, because each text is
  read and compared: about 2 ms for one, 39 to 81 ms for 1,000.
- **Holds add store statements**, because the copies of a held text are looked up in
  batches: one more per check with 10 or 100 holds, three with 1,000. With 1,000
  holds a check of one id takes 4 to 7 ms longer.
- **A memo hit is not faster than an answer here.** The model is a local function,
  and the memo's sources are checked again. With a real provider the memo saves the
  provider's time and tokens.
- **Reports read up to 1,000 chunks**, twice, to notice a change in between. With more
  readable chunks they answer `complete: false`; their time then stays about the same.
- **Peak memory does not change measurably.** With 10% held it is about 10% lower,
  because fewer chunks are candidates.

## Limits

- Synthetic texts on one machine, one request at a time. Ten to fifty requests give
  a rough p95 only.
- It measures the Python API. That the MCP server, HTTP and the CLI leak nothing and
  give the same answers is tested in `tests/integration/test_interfaces.py`, not
  timed here. Each MCP call in protected mode reads the sidecar once more than the
  Python call.
- Sync pgvector only. The async store has no context assembly; its snapshots use the
  same checks in a worker thread.
