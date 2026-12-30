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

## Cheaper checks (Phase 4A)

The tables above were made before a check read each fact only once.
`streams.py` compares that change (`669b603`) with main before it (`7a729d3`) on
the same data. Later fixes add work only to a check that stops, and one statement to a
strict check with a task. It runs five times in alternating order, every stream with `task_id`:

```bash
git worktree add /tmp/ncp-main 7a729d3
python -m benchmarks.integration.streams --baseline /tmp/ncp-main --output benchmarks/integration/phase4a/streams-sqlite.json
python -m benchmarks.integration.streams --baseline /tmp/ncp-main --backend pgvector --output benchmarks/integration/phase4a/streams-pgvector.json
```

p95 between two pieces in ms, before → after, median of the five runs. That took
23 minutes for SQLite and 28 for pgvector.

| Backend | Dependencies, held | 21 pieces | 500 pieces | 21, others write | 500, others write | Statements per piece |
|---|---|---|---|---|---|---|
| SQLite | 100, none | 4.8 → 3.1 (−34%) | 4.8 → 2.5 (−48%) | 7.4 → 4.8 (−35%) | 7.7 → 5.0 (−36%) | 5+39 → 3+19 |
| SQLite | 1,000, none | 6.3 → 2.5 (−60%) | 5.1 → 2.5 (−51%) | 8.5 → 4.9 (−42%) | 8.1 → 5.1 (−37%) | 5+39 → 3+19 |
| SQLite | 10,000, none | 6.8 → 2.6 (−62%) | 4.8 → 3.6 (−26%) | 9.0 → 4.5 (−50%) | 8.4 → 4.7 (−44%) | 5+39 → 3+19 |
| SQLite | 100, 10% | 9.4 → 2.6 (−72%) | 6.6 → 2.6 (−61%) | 10.4 → 5.1 (−51%) | 11.4 → 5.1 (−55%) | 8+39 → 3+19 |
| SQLite | 1,000, 10% | 7.3 → 2.9 (−61%) | 7.1 → 2.8 (−60%) | 11.6 → 5.3 (−54%) | 11.1 → 5.1 (−54%) | 8+39 → 3+19 |
| SQLite | 10,000, 10% | 17.2 → 10.0 (**−42%**) | 17.6 → 7.1 (−60%) | 24.9 → 10.3 (−59%) | 24.7 → 10.4 (−58%) | 14+39 → 5+19 |
| pgvector | 100, none | 5.2 → 2.5 (−52%) | 5.0 → 2.4 (−51%) | 6.2 → 3.5 (−44%) | 6.1 → 3.2 (−48%) | 5+39 → 3+19 |
| pgvector | 1,000, none | 5.2 → 2.8 (−46%) | 5.4 → 2.4 (−55%) | 6.6 → 3.7 (−44%) | 6.4 → 3.4 (−48%) | 5+39 → 3+19 |
| pgvector | 10,000, none | 5.4 → 3.2 (−41%) | 5.5 → 2.7 (−50%) | 6.8 → 3.5 (−48%) | 6.7 → 3.5 (−47%) | 5+39 → 3+19 |
| pgvector | 100, 10% | 6.3 → 2.7 (−57%) | 6.1 → 2.5 (−59%) | 7.7 → 3.6 (−53%) | 7.6 → 3.5 (−54%) | 8+39 → 3+19 |
| pgvector | 1,000, 10% | 8.5 → 3.2 (−62%) | 7.9 → 3.0 (−61%) | 9.1 → 4.5 (−51%) | 9.4 → 4.3 (−54%) | 8+39 → 3+19 |
| pgvector | 10,000, 10% | 25.3 → 11.4 (−55%) | 26.8 → 10.5 (−61%) | 31.6 → 13.4 (−57%) | 31.6 → 13.6 (−57%) | 14+39 → 5+19 |

- **One target was missed.** With 10,000 dependencies and 1,000 holds, p95 was to
  fall by at least 50%. SQLite, 21 pieces, alone: 42%. The five runs gave 7.1 to
  11.2 ms, before the change 17.0 to 29.0. p50 fell from 16.4 to 6.8 ms and was the
  same in all five. The machine is the likely reason: in a separate test, 850 of 905
  slow checks came while a fixed CPU loop next to them was slow as well. While the
  loop ran at normal speed, p95 was 8 ms, and 19 ms before the change.
- **Without holds and without `task_id` nothing gets faster.** Such a check sends 3+12
  statements as before and takes the same time within the noise.
- An answer of 500 pieces over 1,000 holds takes 3.9 instead of 8.8 s on SQLite, 5.1
  instead of 11.5 s on pgvector. The first piece comes at about the same time, because
  the search dominates it.
- Peak memory is the same. No stream was interrupted by unrelated writes, and none
  went on after its source was corrected.
- `run.py` gives the same results for both revisions, on both backends. Six more
  runs of each on SQLite, in alternation, with 100 and 1,000 dependencies, show no
  change outside of streams: +0.1% at the median of the guarded p50s. Single values
  vary by a factor of 1.5 in both revisions.

`phase4a/` has all raw results, with every run, p50, p99, the time to the first
piece, totals, memory and a profile of a check. They come from 4 vCPUs of an Intel
Xeon at 2.30 GHz, Linux, Python 3.13.18, SQLite 3.55.0, PostgreSQL 16.16 with
pgvector 0.6.0 and Redis 7.0.15 on the same machine.

## Witness (Phase 4.5)

A check now also reads the restore marks of the sidecar and the project's record
in the store, and compares the two. `streams.py` compares that (`b9d950e`) with
main before it (`103bcfc`) on the same data: 10,000 dependencies, five pairs in
alternating order, every stream with `task_id`. A *legacy* sidecar was never
enrolled; an *enrolled* one has its witness in the store. The baseline ignores it.

```bash
git worktree add /tmp/ncp-main 103bcfc
python -m benchmarks.integration.streams --sizes 10000 --baseline /tmp/ncp-main --output streams-sqlite.json
python -m benchmarks.integration.streams --sizes 10000 --baseline /tmp/ncp-main --enrolled --output streams-sqlite-enrolled.json
# the same twice with --backend pgvector
```

Time between two pieces and time to the first piece in ms, before → after, median
of the five runs. Increases above 10% are bold.

SQLite:

| Sidecar | Held | Pieces | p50 | p95 | p99 | First piece |
|---|---|---|---|---|---|---|
| legacy | none | 21, alone | 2.11 → 2.29 (+8%) | 3.15 → 3.10 (−2%) | 3.41 → 3.47 (+2%) | 446 → 432 |
| legacy | none | 500, alone | 2.06 → 2.25 (+9%) | 2.33 → 2.64 (**+13%**) | 3.00 → 3.35 (**+12%**) | 437 → 433 |
| legacy | none | 21, others write | 3.33 → 3.56 (+7%) | 4.82 → 4.94 (+2%) | 6.28 → 5.44 (−13%) | 463 → 456 |
| legacy | none | 500, others write | 3.24 → 3.73 (**+15%**) | 4.75 → 5.27 (**+11%**) | 5.74 → 5.87 (+2%) | 493 → 471 |
| legacy | 1,000 | 21, alone | 5.96 → 6.19 (+4%) | 7.60 → 9.12 (**+20%**) | 29.14 → 25.98 (−11%) | 411 → 428 |
| legacy | 1,000 | 500, alone | 5.98 → 6.27 (+5%) | 7.53 → 9.15 (**+22%**) | 9.38 → 10.10 (+8%) | 426 → 434 |
| legacy | 1,000 | 21, others write | 8.80 → 9.07 (+3%) | 12.28 → 12.71 (+3%) | 33.84 → 33.45 (−1%) | 483 → 521 |
| legacy | 1,000 | 500, others write | 8.75 → 8.68 (−1%) | 12.19 → 12.14 (+0%) | 17.19 → 15.62 (−9%) | 474 → 477 |
| enrolled | none | 21, alone | 2.09 → 2.29 (+9%) | 2.86 → 3.04 (+7%) | 3.60 → 3.46 (−4%) | 404 → 416 |
| enrolled | none | 500, alone | 2.05 → 2.51 (**+22%**) | 2.38 → 3.27 (**+37%**) | 2.68 → 3.60 (**+34%**) | 404 → 414 |
| enrolled | none | 21, others write | 3.00 → 3.61 (**+20%**) | 4.40 → 4.88 (**+11%**) | 5.11 → 5.88 (**+15%**) | 435 → 450 |
| enrolled | none | 500, others write | 3.16 → 3.63 (**+15%**) | 4.71 → 4.84 (+3%) | 5.42 → 5.77 (+7%) | 445 → 457 |
| enrolled | 1,000 | 21, alone | 5.93 → 6.17 (+4%) | 7.97 → 8.43 (+6%) | 26.67 → 23.95 (−10%) | 413 → 414 |
| enrolled | 1,000 | 500, alone | 5.87 → 6.15 (+5%) | 8.57 → 7.89 (−8%) | 9.31 → 9.61 (+3%) | 415 → 422 |
| enrolled | 1,000 | 21, others write | 8.43 → 8.70 (+3%) | 12.38 → 10.85 (−12%) | 28.49 → 28.70 (+1%) | 463 → 455 |
| enrolled | 1,000 | 500, others write | 8.20 → 8.65 (+5%) | 10.45 → 11.73 (**+12%**) | 15.10 → 14.47 (−4%) | 453 → 447 |

pgvector:

| Sidecar | Held | Pieces | p50 | p95 | p99 | First piece |
|---|---|---|---|---|---|---|
| legacy | none | 21, alone | 2.80 → 2.85 (+2%) | 3.86 → 3.90 (+1%) | 4.46 → 4.63 (+4%) | 759 → 748 |
| legacy | none | 500, alone | 2.60 → 2.78 (+7%) | 3.37 → 3.61 (+7%) | 4.01 → 4.19 (+5%) | 774 → 753 |
| legacy | none | 21, others write | 2.87 → 3.29 (**+15%**) | 3.68 → 4.28 (**+16%**) | 4.38 → 5.01 (**+14%**) | 742 → 754 |
| legacy | none | 500, others write | 2.81 → 3.21 (**+14%**) | 3.68 → 4.17 (**+13%**) | 4.30 → 4.79 (**+11%**) | 754 → 772 |
| legacy | 1,000 | 21, alone | 8.71 → 9.20 (+6%) | 11.10 → 11.46 (+3%) | 11.78 → 14.02 (**+19%**) | 792 → 783 |
| legacy | 1,000 | 500, alone | 8.79 → 10.21 (**+16%**) | 11.69 → 12.60 (+8%) | 36.70 → 37.38 (+2%) | 821 → 838 |
| legacy | 1,000 | 21, others write | 10.63 → 10.43 (−2%) | 12.83 → 12.63 (−2%) | 34.68 → 14.86 (−57%) | 790 → 810 |
| legacy | 1,000 | 500, others write | 10.65 → 10.62 (+0%) | 13.00 → 12.98 (+0%) | 36.95 → 37.80 (+2%) | 798 → 815 |
| enrolled | none | 21, alone | 2.68 → 2.90 (+8%) | 3.63 → 4.00 (**+10%**) | 4.68 → 4.64 (−1%) | 773 → 746 |
| enrolled | none | 500, alone | 2.62 → 2.84 (+9%) | 3.60 → 3.74 (+4%) | 4.17 → 4.27 (+2%) | 858 → 759 |
| enrolled | none | 21, others write | 3.01 → 3.45 (**+15%**) | 3.88 → 4.54 (**+17%**) | 4.38 → 5.91 (**+35%**) | 757 → 769 |
| enrolled | none | 500, others write | 2.95 → 3.26 (**+11%**) | 3.82 → 4.18 (+10%) | 4.31 → 4.79 (**+11%**) | 800 → 786 |
| enrolled | 1,000 | 21, alone | 9.12 → 11.23 (**+23%**) | 13.75 → 13.89 (+1%) | 18.25 → 39.07 (**+114%**) | 829 → 924 |
| enrolled | 1,000 | 500, alone | 10.22 → 9.43 (−8%) | 13.96 → 13.40 (−4%) | 46.73 → 41.13 (−12%) | 1059 → 973 |
| enrolled | 1,000 | 21, others write | 10.65 → 10.87 (+2%) | 13.49 → 13.33 (−1%) | 39.65 → 20.60 (−48%) | 826 → 836 |
| enrolled | 1,000 | 500, others write | 10.62 → 11.08 (+4%) | 13.44 → 14.06 (+5%) | 40.15 → 43.24 (+8%) | 861 → 783 |

Statements (store + sidecar) are the same for legacy and enrolled sidecars:

| Backend | Held | Per piece | Request with one piece |
|---|---|---|---|
| SQLite | none | 3+19 → 4+19 | 64+132 → 77+135 |
| SQLite | 1,000 | 5+19 → 6+19 | 97+132 → 110+135 |
| pgvector | none | 3+19 → 3+19 | 34+132 → 44+135 |
| pgvector | 1,000 | 5+19 → 5+19 | 67+132 → 77+135 |

Because p95 rose by more than 10% in several rows, the enrolled runs were repeated
with ten pairs, and once with the same code in both arms to see what the machine
alone does. p95 between two pieces:

| Backend | Held | Pieces | First run, 5 pairs | Repeat, 10 pairs | Same code twice, 5 pairs |
|---|---|---|---|---|---|
| SQLite | none | 21, alone | +7% | 2.28 → 2.83 (**+24%**) | −2% |
| SQLite | none | 500, alone | **+37%** | 2.18 → 2.50 (**+15%**) | −7% |
| SQLite | none | 21, others write | **+11%** | 4.31 → 4.80 (**+11%**) | −4% |
| SQLite | none | 500, others write | +3% | 4.18 → 4.93 (**+18%**) | −7% |
| SQLite | 1,000 | 21, alone | +6% | 7.65 → 7.94 (+4%) | −1% |
| SQLite | 1,000 | 500, alone | −8% | 6.92 → 7.57 (+9%) | −4% |
| SQLite | 1,000 | 21, others write | −12% | 10.58 → 11.62 (+10%) | +1% |
| SQLite | 1,000 | 500, others write | **+12%** | 10.78 → 11.32 (+5%) | +0% |
| pgvector | none | 21, alone | **+10%** | 3.63 → 4.32 (**+19%**) | −5% |
| pgvector | none | 500, alone | +4% | 3.64 → 3.75 (+3%) | −1% |
| pgvector | none | 21, others write | **+17%** | 3.71 → 4.15 (**+12%**) | −3% |
| pgvector | none | 500, others write | +10% | 3.91 → 4.18 (+7%) | +0% |
| pgvector | 1,000 | 21, alone | +1% | 11.67 → 11.96 (+2%) | +1% |
| pgvector | 1,000 | 500, alone | −4% | 11.27 → 12.22 (+8%) | −3% |
| pgvector | 1,000 | 21, others write | −1% | 12.06 → 12.37 (+3%) | −5% |
| pgvector | 1,000 | 500, others write | +5% | 12.50 → 13.36 (+7%) | +2% |

- **A check is slower, and without holds often by more than 10%.** On SQLite the median
  rises by 0.2 to 0.7 ms and p95 by 0.3 to 0.8 ms, or 11 to 24% in the repeat. On
  pgvector p95 rises by 0.1 to 0.7 ms, 3 to 19%. The same code twice gives −7 to +2%,
  so this is not noise. With 1,000 holds a check takes longer anyway, and the repeat
  stays at or below 10%.
- **One row with holds stays open.** The two legacy rows on SQLite above 10% (21 and 500
  pieces, alone) were repeated with ten pairs as well: p95 7.29 → 8.99 (**+23%**) and
  7.45 → 6.59 (−11%), the median +4 and +3%. The second was noise. The first came back,
  but the single runs give 6.3 to 14.6 ms before and 6.3 to 12.2 after, and an enrolled
  sidecar, which does the same work, gives +4%.
- **Where it goes.** The profile of the repeat (SQLite, no holds) puts 0.20 ms on
  reading and comparing the sidecar's marks and 0.04 ms on the store. It is spread
  over several short steps, with no single one to remove. A legacy sidecar pays about
  the same, because only the store can tell that it was never enrolled.
- **While others write the median rises by about 0.5 ms instead of 0.25.** Two thirds of
  that is proportional: with a second thread writing in the same process every check
  takes about one and a half times as long. The rest is not explained. Shorter thread
  switches (0.1 instead of 5 ms, `switch-interval-*.json`) did not remove it.
- **No check was dropped to make this faster.** The sidecar, its witness, the holds and
  the sources are still checked before every piece and at completion. An answer of 500
  pieces takes up to about 0.3 s longer in total, with holds on pgvector up to 0.7 s.
- p99 with 1,000 holds says little: one pause of 20 to 40 ms more or less decides it,
  and both versions have them.
- The first piece comes at about the same time, and peak memory is the same. No stream
  was interrupted by unrelated writes, and none went on after its source was corrected.

`phase45/` has all raw results, among them a third run on SQLite without holds
(`repeat-2-*`, p95 +1 to +16%). They come from 4 vCPUs of an Intel Xeon at 2.30 GHz,
Linux, Python 3.11.18, SQLite 3.45.1, PostgreSQL 16.16 with pgvector 1.0.0 and Redis
7.4.12 on the same machine and nothing else running.

## Protected reads after Phase 5A

Two comparisons, not to be added up. **Phase 4.5 with Phase 4** is the section "Witness"
above: a check got slower, without holds by 11 to 24% at p95 on SQLite and 3 to 19% on
pgvector. Phase 5A does not win that back. **Phase 5A with `554fb4d`**, which already has
Phase 4.5, is this section: `601370d`, the same command as above, 10,000 dependencies, five
pairs in alternating order. The profile puts the time of a check where it was (without holds
about 1.0 ms on the store and 1.0 ms on validating the task, half each), so nothing was
optimized, and no check is cached or left out.

Time between two pieces and time to the first piece in ms, before → after, median of the
five runs. Increases above 10% are bold.

SQLite:

| Sidecar | Held | Pieces | p50 | p95 | p99 | First piece |
|---|---|---|---|---|---|---|
| legacy | none | 21, alone | 2.13 → 2.12 (−0%) | 2.98 → 2.88 (−3%) | 3.37 → 3.18 (−6%) | 370 → 369 |
| legacy | none | 500, alone | 2.10 → 2.09 (−1%) | 2.23 → 2.24 (+0%) | 2.45 → 2.48 (+1%) | 367 → 367 |
| legacy | none | 21, others write | 3.11 → 3.30 (+6%) | 4.31 → 4.48 (+4%) | 5.63 → 5.32 (−5%) | 408 → 410 |
| legacy | none | 500, others write | 3.15 → 3.15 (−0%) | 4.34 → 4.27 (−2%) | 5.12 → 4.88 (−5%) | 434 → 442 |
| legacy | 1,000 | 21, alone | 5.64 → 5.58 (−1%) | 8.42 → 8.29 (−2%) | 8.63 → 8.36 (−3%) | 383 → 373 |
| legacy | 1,000 | 500, alone | 5.56 → 5.58 (+0%) | 5.91 → 6.08 (+3%) | 6.73 → 7.51 (**+12%**) | 374 → 372 |
| legacy | 1,000 | 21, others write | 7.50 → 7.58 (+1%) | 9.47 → 9.41 (−1%) | 11.18 → 11.39 (+2%) | 416 → 420 |
| legacy | 1,000 | 500, others write | 7.71 → 7.70 (−0%) | 9.60 → 10.69 (**+11%**) | 11.51 → 11.77 (+2%) | 415 → 429 |
| enrolled | none | 21, alone | 2.18 → 2.17 (−0%) | 2.92 → 2.30 (−21%) | 3.12 → 2.60 (−17%) | 370 → 367 |
| enrolled | none | 500, alone | 2.13 → 2.12 (−0%) | 2.27 → 2.24 (−1%) | 2.55 → 2.58 (+1%) | 365 → 366 |
| enrolled | none | 21, others write | 3.30 → 3.33 (+1%) | 4.51 → 4.70 (+4%) | 5.01 → 5.64 (**+12%**) | 423 → 429 |
| enrolled | none | 500, others write | 3.31 → 3.25 (−2%) | 4.61 → 4.69 (+2%) | 5.38 → 5.59 (+4%) | 447 → 438 |
| enrolled | 1,000 | 21, alone | 5.61 → 5.64 (+1%) | 5.84 → 6.13 (+5%) | 8.03 → 7.65 (−5%) | 370 → 376 |
| enrolled | 1,000 | 500, alone | 5.66 → 5.61 (−1%) | 5.86 → 5.94 (+1%) | 7.51 → 8.05 (+7%) | 497 → 374 |
| enrolled | 1,000 | 21, others write | 7.79 → 7.69 (−1%) | 10.42 → 9.91 (−5%) | 11.59 → 11.28 (−3%) | 417 → 421 |
| enrolled | 1,000 | 500, others write | 7.92 → 7.64 (−4%) | 10.91 → 9.17 (−16%) | 12.36 → 10.80 (−13%) | 415 → 418 |

pgvector:

| Sidecar | Held | Pieces | p50 | p95 | p99 | First piece |
|---|---|---|---|---|---|---|
| legacy | none | 21, alone | 2.14 → 2.15 (+0%) | 2.53 → 2.49 (−2%) | 2.79 → 2.70 (−3%) | 569 → 568 |
| legacy | none | 500, alone | 2.11 → 2.12 (+0%) | 2.25 → 2.36 (+5%) | 2.33 → 2.68 (**+15%**) | 601 → 596 |
| legacy | none | 21, others write | 2.27 → 2.26 (−0%) | 3.18 → 3.07 (−3%) | 3.45 → 3.49 (+1%) | 597 → 575 |
| legacy | none | 500, others write | 2.27 → 2.24 (−2%) | 3.08 → 3.05 (−1%) | 3.29 → 3.36 (+2%) | 603 → 599 |
| legacy | 1,000 | 21, alone | 6.37 → 6.37 (+0%) | 6.68 → 6.83 (+2%) | 7.00 → 7.94 (**+13%**) | 568 → 574 |
| legacy | 1,000 | 500, alone | 6.28 → 6.31 (+1%) | 6.61 → 6.72 (+2%) | 7.16 → 8.22 (**+15%**) | 549 → 553 |
| legacy | 1,000 | 21, others write | 7.54 → 7.32 (−3%) | 8.28 → 8.27 (−0%) | 8.79 → 8.62 (−2%) | 608 → 605 |
| legacy | 1,000 | 500, others write | 7.47 → 7.28 (−3%) | 8.42 → 8.30 (−1%) | 9.22 → 8.72 (−5%) | 574 → 562 |
| enrolled | none | 21, alone | 2.20 → 2.18 (−1%) | 2.47 → 2.52 (+2%) | 2.69 → 2.66 (−1%) | 576 → 576 |
| enrolled | none | 500, alone | 2.21 → 2.17 (−2%) | 2.35 → 2.30 (−2%) | 2.53 → 2.48 (−2%) | 607 → 595 |
| enrolled | none | 21, others write | 2.37 → 2.54 (+7%) | 3.14 → 3.43 (+9%) | 3.36 → 3.71 (**+10%**) | 583 → 598 |
| enrolled | none | 500, others write | 2.33 → 2.28 (−2%) | 3.15 → 3.12 (−1%) | 3.47 → 3.50 (+1%) | 607 → 614 |
| enrolled | 1,000 | 21, alone | 6.46 → 6.47 (+0%) | 6.90 → 6.91 (+0%) | 7.29 → 7.71 (+6%) | 586 → 583 |
| enrolled | 1,000 | 500, alone | 6.37 → 6.48 (+2%) | 6.67 → 6.96 (+4%) | 8.51 → 7.83 (−8%) | 569 → 567 |
| enrolled | 1,000 | 21, others write | 7.96 → 8.00 (+0%) | 9.36 → 9.28 (−1%) | 10.74 → 10.37 (−3%) | 631 → 615 |
| enrolled | 1,000 | 500, others write | 8.16 → 8.21 (+1%) | 9.60 → 10.74 (**+12%**) | 10.88 → 12.23 (**+12%**) | 592 → 618 |

Statements per piece and per request, and peak memory, are the same before and after, for
every row. No stream was interrupted by unrelated writes, and none went on after its source
was corrected.

Every row with a p95 more than 10% higher, for any of the three times, was repeated with ten
pairs, and most also with the same code in both arms (where both the first piece and the
total rose, the first piece is shown). Change of p95:

| Row | Time | 5 pairs | Repeat, 10 pairs | Same code twice, 5 pairs |
|---|---|---|---|---|
| SQLite, legacy, 1,000 held, 500 pieces, others write | between pieces | **+11%** | −5% | −0% |
| SQLite, legacy, no holds, 21 pieces, alone | total | **+12%** | −2% | – |
| SQLite, enrolled, no holds, 21 pieces, alone | first piece | **+19%** | **+26%** | +9% |
| SQLite, enrolled, no holds, 21 pieces, others write | first piece | **+17%** | +5% | −6% |
| SQLite, enrolled, 1,000 held, 21 pieces, alone | first piece | **+27%** | **+10%** | −26% |
| pgvector, enrolled, 1,000 held, 500 pieces, others write | between pieces | **+12%** | +3% | +6% |
| pgvector, enrolled, no holds, 21 pieces, alone | first piece | **+12%** | +5% | – |
| pgvector, enrolled, no holds, 21 pieces, others write | first piece | **+10%** | −3% | – |

- **Phase 5A does not make a check slower.** p50 is within 7% in all 32 rows, and within 4%
  in the repeats. The two increases between pieces did not come back.
- **The first piece on SQLite, enrolled and alone, was slower at p95 in the repeat too. That
  is not this change.** All functions of NCP that run during a guarded stream were recorded:
  on SQLite none of them differs from `554fb4d`, on pgvector only those that open the
  store. The p95 of a run is the slowest of its ten streams, and the same code twice differs
  by up to 26%. Over all 15 pairs, the slower arm is a coin toss (9 of 15; p = 0.14
  without and 0.22 with holds).
- The repeats have new rows above 10% (SQLite, enrolled, alone: between pieces +13% with 500
  pieces and no holds, +25% with 21 pieces and 1,000 holds; SQLite, legacy, no holds, 21
  pieces, others write: first piece +11%, total +12%), where the first run had −1, +5, −2
  and −0%. They run the same code as before as well.
- **Opening is what got faster**, on pgvector: see the next section.

`phase5/` has all raw results. They come from 4 vCPUs of an Intel Xeon at 2.30GHz, Linux,
Python 3.13.18, PostgreSQL 16.16 with pgvector 0.6.0 and Redis 7.0.15 on the same machine and
nothing else running.

## Opening a store (Phase 5A)

`startup.py` opens pgvector stores while another connection writes, and counts what
fails, waits, is lost or stays open: four openers start together, half of them sync and
half async, and one writer never repeats a write. It needs a server that nothing else uses.

```bash
python -m benchmarks.integration.startup --output startup-after.json
PYTHONPATH=/tmp/ncp-main python benchmarks/integration/startup.py --scenario current --output startup-before.json
```

Before is `554fb4d`:

| Schema | | Rounds | Openers that failed | Writes that failed | Deadlocks | Opening, p50 / p95 in ms |
|---|---|---|---|---|---|---|
| up to date | before | 100 | 213 of 400, `40P01` | 177 of 523 | 390 | 2,028 / 4,039 |
| up to date | after | 100 | 0 of 400 | 0 of 614 | 0 | 19 / 24 |
| none yet | before | 10 | 0 of 40 | – | 0 | 114 / 151 |
| none yet | after | 25 | 0 of 100 | – | 0 | 111 / 125 |
| outdated | before | 10 | 14 of 40, `40P01` | 21 of 84 | 35 | 2,057 / 4,071 |
| outdated | after | 25 | 0 of 100 | 0 of 365 | 0 | 52 / 60 |
| outdated, the server ends one opener | after | 10 | that one, `57P01` | 0 of 145 | 0 | 54 / 63 |
| outdated, a session keeps a lock | after | 1 | all 4, `55P03`, after 61 to 62 s | – | 0 | – |

- With a schema that is up to date no opener and no writer waited for a lock: opening
  one is a query on the catalog. Before, every opening ran all DDL and held the locks of
  many tables at once.
- No write that was acknowledged is missing, in either version. A write that fails is not
  repeated by the store, so before the change each of them was lost to its caller.
- After every round the schema was complete and no connection of an opener was left.
- Before, the opening that should repair an interrupted one ended in a deadlock too, so
  that row has no "before". Neither has the last: that version waits for the lock without
  an end.

`phase5/startup-*.json` has all counts, with commits, sampled lock waits and messages.

## Following changes

What [the change feed](../../docs/integration/changes.md) costs (`changes.py`), and the
Kafka scenario from end to end (`changes_scenario.py`), at revision `e0bf81e`, one after
another, on 4 vCPUs of an Intel Xeon at 2.30 GHz with Python 3.13.18, so not on the machine
of the tables above. Two minutes for both, on each backend:

```bash
python -m benchmarks.integration.changes_scenario --output benchmarks/integration/phase6a/scenario-sqlite.json
python -m benchmarks.integration.changes --output benchmarks/integration/phase6a/changes-sqlite.json
```

| p50 / p95 in ms | n | SQLite | pgvector |
|---|---|---|---|
| Poll, nothing new, 9,950 events in the stream | 100 | 1.1 / 1.4 | 1.5 / 1.9 |
| Poll, a page of 50 | 100 | 1.3 / 1.7 | 1.8 / 2.3 |
| `status` of one task, for comparison | 100 | 5.3 / 7.2 | 8.2 / 9.9 |
| Recording a change that affects 1 task, feed off → on | 25 | 9.2 / 14.5 → 9.7 / 11.4 | 12.4 / 16.6 → 12.1 / 17.7 |
| Recording a change that affects 50 tasks, feed off → on | 25 | 12.7 / 16.2 → 14.9 / 21.5 | 15.8 / 19.0 → 18.0 / 21.7 |
| Closing a restore with 500 tasks, feed off → on | 5 | 252 / 256 → 249 / 341 | 268 / 272 → 262 / 356 |
| Write of a source until a client has the event | 20 | 471 / 842 | 536 / 852 |

- A poll reads the sidecar and the witness and nothing else, so its cost does not depend on
  the project.
- The delay is the interval of the worker, here 1 s, and hardly anything else.
- One pass over 1,000 contracts that all need a warning takes 0.8 s on SQLite and 0.9 s on
  pgvector, and 0.3 and 0.4 s when there is nothing new to say. The second pass repeated 0 of the 1,000 warnings.

**Warnings** on made-up histories with a fixed seed. They show how warnings are counted, not
how good they are in real work:

| | Warned | Right | Precision | Recall |
|---|---|---|---|---|
| Expiry within 15 minutes, 200 tasks, 58 ran out | 103 | 58 | 0.56 | 1.0 |
| Drift ≥ 0.9, three times, 400 tasks, 100 off topic | 400 | 100 | 0.25 | 1.0 |
| Drift ≥ 0.95 | 96 | 95 | 0.99 | 0.95 |
| Drift ≥ 0.98 | 79 | 79 | 1.0 | 0.79 |
| Drift = 1.0 (the default) | 18 | 18 | 1.0 | 0.18 |

- The other 45 expiry warnings were for tasks that renewed in the last 15 minutes. All 58
  contracts that ran out were reported, and no warning placed a hold.
- At 0.9 the lexical score flags every task. The default misses most, but is not wrong here.
- Whether tasks with drift were invalidated *later* is `"unavailable"`: made-up turns
  cannot say.

**The scenario** passes all its checks on both backends. `phase6a/scenario-*.json` has
the checks, the counts and the recorded session, with ids and cursors replaced by names.
13 events led to 13 alerts, none twice. Warnings paused nothing. With the feed, 0 model calls
were spent on the outdated task, and 1 without it; the write was refused either way. The
provider is a counter, so this says nothing about money.

**Protected streams** at `cd4e6fc` against `3aba6a0`, the revision before the feed: 1,000
dependencies, enrolled, five pairs, run twice. Later revisions do not change these reads.

```bash
git worktree add /tmp/ncp-main 3aba6a0
python -m benchmarks.integration.streams --baseline /tmp/ncp-main --enrolled --sizes 1000 --output benchmarks/integration/phase6a/streams-sqlite-enrolled.json
```

- Statements per piece and peak memory are the same in every row.
- `regressions` lists 6 and 5 rows on SQLite, 3 and 2 on pgvector. As a control, the same
  code was compared with itself (`control-*.json`): 2 rows on SQLite and 5 on pgvector, by
  up to 25%. Most rows did not come back in the second run.
- **One kind did**: the p95 of the *first* piece in 21-piece streams with nothing else
  running, on SQLite with holds (+18% and +20%; control -3%) and on pgvector without
  (+23% and +27%; control +8%). Its p50 is within 2% there, apart from +19% in the first
  pgvector run. With 10 streams in a run, p95 is the slowest one. Opening a sidecar cold is not
  slower than before. The cause was not found.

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
