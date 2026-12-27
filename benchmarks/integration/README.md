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
reaches an output, a stale memo is used, a readable chunk is left out, a change is
not reported, or a control fails: without the guard, held text and stale
answers must appear, otherwise the zeros below would prove nothing.

The raw results are in `results-sqlite.json` and `results-pgvector.json`: 50 warm
and 10 cold requests per arm (`run` and context; reports 10 times), at revision
`9aec809`, on 4 vCPUs of an Intel Xeon at 2.10 GHz, Linux, Python 3.13.18, SQLite
3.55.0, with PostgreSQL and Redis on the same machine. That took 6 minutes for
SQLite and 8.5 for pgvector.

## Results

`get_context`, warm, p50 / p95 in ms, and SQL statements per request (store + sidecar):

| Backend | Dependencies | No guard | Guard | Guard, 10% held | Statements: no guard, guard, held |
|---|---|---|---|---|---|
| SQLite | 100 | 10 / 11 | 16 / 23 | 23 / 30 | 21+0, 27+30, 32+30 |
| SQLite | 1,000 | 48 / 60 | 55 / 83 | 54 / 82 | 21+0, 27+30, 32+30 |
| SQLite | 10,000 | 419 / 524 | 428 / 570 | 393 / 449 | 21+0, 27+30, 42+30 |
| pgvector | 100 | 13 / 17 | 23 / 27 | 25 / 32 | 5+0, 11+30, 16+30 |
| pgvector | 1,000 | 71 / 84 | 85 / 112 | 85 / 119 | 5+0, 11+30, 16+30 |
| pgvector | 10,000 | 666 / 761 | 687 / 769 | 662 / 915 | 5+0, 11+30, 26+30 |

Cold (a new store and guard for each request), p50 in ms:

| Backend | Dependencies | No guard | Guard | Guard, 10% held |
|---|---|---|---|---|
| SQLite | 100 / 1,000 / 10,000 | 11 / 49 / 415 | 19 / 55 / 416 | 22 / 53 / 395 |
| pgvector | 100 / 1,000 / 10,000 | 45 / 100 / 680 | 63 / 124 / 697 | 63 / 116 / 656 |

The same for every size and backend:

| | Result |
|---|---|
| Held texts or ids in contexts, answers and reports | 0 (without the guard: 10 of 10 held answers shown) |
| Readable chunk left out (false exclusion) | 0 |
| Requests that found the chunk they asked for, where it was readable | all |
| Stale answers after a hold, repeated question | 0 of 10 (without the guard: 10 of 10) |
| Requests until a hold applies | 1, the next one |
| Changes the next status reported | 10 of 10, no false alarm before |
| Tokens returned | 105 to 106, the same with and without the guard |

From ingesting a changed source to a status that asks the task to check it again
took 26 to 47 ms at p50.

Reports at p50, in ms, no holds:

| Report | SQLite 100 / 1,000 / 10,000 | pgvector 100 / 1,000 / 10,000 |
|---|---|---|
| `status` | 1.3 / 0.9 / 1.0 | 1.3 / 0.8 / 0.8 |
| `coverage`, 20 keys | 56 / 397 / 558 | 104 / 867 / 772 |
| `debt` | 50 / 405 / 514 | 91 / 771 / 795 |

## What costs more, and why

- **A context costs about 7 to 21 ms more** at p50 without holds. The principal,
  the holds and the sources are checked before the search, on its results and
  again before returning. In a small project that is a large share (up to 70%), at
  10,000 dependencies 2 to 3%, where the search itself dominates.
- **It is per batch, not per chunk.** `resolve` takes 3 store statements for 1, 10
  or 100 ids and 9 for 1,000. Time still grows with the ids, because each text is
  read and compared: 1 to 3 ms for one, 34 to 88 ms for 1,000.
- **Holds add store statements**, because the copies of a held text are looked up in
  batches: one more per check with 10 or 100 holds, three with 1,000. With 1,000
  holds a check of one id takes about 4 ms longer.
- **A memo hit is not faster than an answer here.** The model is a local function,
  and the memo's sources are checked again. With a real provider the memo saves the
  provider's time and tokens.
- **Reports read up to 1,000 chunks**, twice, to notice a change in between. With more
  readable chunks they answer `complete: false`; their time then stays the same.
- **Peak memory does not change measurably.** With 10% held it is about 10% lower,
  because fewer chunks are candidates.
- At 10,000 the arm with 10% held is slightly faster than no guard. Fewer
  candidates may explain part of it, and runs vary by a few percent. It is not a
  gain to count on.

## Limits

- Synthetic texts on one machine, one request at a time. Ten to fifty requests give
  a rough p95 only.
- It measures the Python API. That the MCP server, HTTP and the CLI leak nothing and
  give the same answers is tested in `tests/integration/test_interfaces.py`, not
  timed here. Each MCP call in protected mode reads the sidecar once more than the
  Python call.
- Sync pgvector only. The async store has no context assembly; its snapshots use the
  same checks in a worker thread.
