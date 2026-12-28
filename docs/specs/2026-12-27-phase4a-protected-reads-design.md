# Phase 4A — Cheaper checks for protected streams

Status: for review (2026-12-27)
Source: "NCP / Sarathi Phase 4 implementation plan", pages 1–3 and 6
Baseline: `7a729d3` (main). Recovery is a separate follow-up; its design is in
[2026-12-27-phase4a-recovery-design.md](2026-12-27-phase4a-recovery-design.md).

## Goal

A guarded `stream` checks everything the answer rests on before each piece and
once more at the end. Keep that boundary. Reduce the work done inside one check.

## Where the time goes

`benchmarks/integration/streams.py` splits a check into its parts. On the
baseline, SQLite, 10,000 dependencies, 1,000 holds, with a task:

| Part | ms per check | Calls |
|---|---|---|
| Hold lookup | 13.6 | 3 |
| Task validation, without holds | 2.5 | 1 |
| Basis reads, without holds | 1.4 | 1 |
| Policy evaluation | 0.07 | 5 |

One check loads the same holds, and the ids they were merged into, three times:
for the earlier turns, for the shown chunks and for the task's sources. It opens
the sidecar seven times. The cost is repetition, not one slow scan.

## Approaches considered

| | Approach | Verdict |
|---|---|---|
| A | Read each fact once per check, and hand the same facts to the existing rules | **Chosen.** No schema change, no state between checks, one set of rules |
| B | Index hold membership in the sidecar (`aliases`, `raw_ref`, `covered_json`) | Deferred. Needs sidecar schema v2, and an older package refuses to open a newer file, which breaks "go back to the earlier version". A is enough for the target |
| C | Keep a verdict until a revision counter moves | Rejected. No counter covers all writers of a store, and an expiry is written by nobody |

## Design

`ncp/integration/checks.py` makes one check in three steps:

1. **Sidecar, one read transaction.** Binding, age, holds, and with `task_id` the
   task's active contracts, their open holds and unfinished impact walks. It is
   closed before the store is asked, because an open read blocks writers.
2. **Store.** All ids known in advance (basis, sources of the task) in one batch:
   records first, then aliases of these ids and of the held ones. A merge that is
   committed before the aliases are read is therefore noticed. Whatever a rule
   asks for beyond that is loaded when it asks.
3. **Sidecar again.** The holds, and with `task_id` the task's active contracts
   and the unfinished walks, must be exactly what step 1 saw. If not, something
   was committed while the store was being read. It may concern another answer, so
   the strict path decides.

The rules are not written a second time. `ProtectedStore.basis_of`, `decide` and
`ContractRegistry._check` run unchanged; only where they read from differs.

- What was read lives for one check. Nothing is carried to the next one.
- The clock is read after the store, so an expiry needs no write to be noticed.
  The age of a source counts from when it was loaded.
- **Limit.** Everything committed before a check began is noticed by it. A store
  change committed after the batch in step 2 is noticed by the next check. The
  strict path has the same window, but it is shorter for what it reads later or
  more than once.
- Every active contract of the task that has not expired is checked, also after one
  has failed and also if the answer itself has to stop. A changed source that a
  contract requires is recorded as a hold from the reading that showed the change,
  by the registry's own code, and only if the contract still has the revision that
  was checked. Reading the source again first could miss a change that was undone in
  between (found in the review of PR #90).
- Any error stops the answer. There is no fallback to fewer checks.

### Rollback

`Visibility(..., strict=True)`, or `[knowledge] strict_checks = true`, uses the
original path, with one statement more for the contracts of a task. Nothing is stored differently,
so there is nothing to migrate back.

### Interface changes

Two additions, both optional: the `strict` argument and the `strict_checks` key.
`[knowledge]` refuses unknown keys, so remove `strict_checks` before going back to
an older package.

## Success criteria

| | Target |
|---|---|
| p95 between pieces: 10,000 dependencies, 1,000 holds, task, both backends | at least 50% lower than main; median of 5 or more paired runs |
| Statements per piece on that workload | at least 50% fewer than 14 + 39 |
| p95 without holds | at most 10% higher |
| Records, references and stop boundaries | the same as the strict path, on SQLite, sync and async pgvector, but for the limit above |
| Interrupted answers | never finished, never memoized |

### Changed in the strict path

Before, a check that stopped because the text itself had changed did not look at the
contracts. A source that the context shows **and** the task depends on could change
and change back without a hold, on main as well. The strict path still asks the store
as often as before. It now also remembers what it saw, and when it stops, records it
like the new path does. For that it reads once more from the sidecar which contracts
the task has, before it reads any text: what it saw is not held against a contract
that was registered, renewed or revalidated since.

What a check never read is not held: a change that is made and undone between two
checks, or while the context is assembled. If the record of what an earlier turn
rested on is already different, the strict path stops before it reads anything else, so
it may hold less than the new one. If the change cannot be recorded, that
error stops the answer instead of `ReadInterrupted`.

## Results

Measured at `669b603`, before the fixes to what a stopped check records. While an
answer goes on, the new path sends the same statements since then, and the strict path
one more with a task. The tables are in
[benchmarks/integration/README.md](../../benchmarks/integration/README.md).

| Target | Result |
|---|---|
| p95 at least 50% lower | pgvector: met, 55 to 61%. SQLite: met for 500 pieces and with other writers (58 to 60%), **missed for 21 pieces alone: 42%** |
| At least 50% fewer statements | met: 14+39 → 5+19, 55% |
| At most 10% slower without holds | met: 26 to 62% lower with a task. Without a task the time is the same within the noise |
| Same records, references and stop boundaries | met in the parity tests, but for the limit above |
| Interrupted answers never finished or memoized | met |

## Risks

| Risk | What covers it |
|---|---|
| A change is seen later than before | Every fact is read after the check starts, and holds and contracts twice; tests change something before and during a check. What remains is the limit above |
| A dependency outside the visible context is missed | Task sources are loaded from the contract, not from the context; parity test |
| Holds that change during every check cost more than before: this check and a strict one | At most one strict pass per check, no retry; it needs a new or lifted hold in the same pipeline within the same few milliseconds |
| The two paths drift apart later | Shared rules; the parity test replays the same events through both |
| Longer read transactions block writers | The transaction ends before the store is asked |

## Out of scope

Hold index (B), recovery migration, anything in Sarathi, publishing a package,
enabling protected execution.

## Plan

| | Step | Depends on | Proof |
|---|---|---|---|
| 1 | Paired benchmark and profile | – | reproduces 14 + 39 statements on main |
| 2 | Failing test: statements per check | 1 | red on main: 53 statements, 3 hold reads |
| 3 | `checks.py`, `strict`, `strict_checks` | 2 | step 2 green, existing tests unchanged |
| 4 | Parity tests on all backends, with an unguarded control | 3 | same outcome for every event |
| 5 | Paired runs on both backends | 3 | raw results next to the benchmark |
| 6 | Full suite, lint, build, gates; review; docs and changelog | 4, 5 | logs in the hand-off |

Undo: `strict_checks = true` at run time, or revert the commits. No data changes.
