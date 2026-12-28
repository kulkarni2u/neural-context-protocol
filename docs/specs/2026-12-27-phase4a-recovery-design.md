# Phase 4A follow-up — Make a rollback of the sidecar detectable

Status: design for review (2026-12-27). Nothing here is implemented. It belongs in
its own pull request, based on main after the performance change.

## Problem

The sidecar is the only record of what is held. An older copy looks valid: it is
bound to the right project and store, and every checksum fits. What it lacks is
the holds placed since. A file cannot prove that it is the newest one.

## What happens today

Each row was run on SQLite against this branch.

| | Situation | Result |
|---|---|---|
| A | Older sidecar put in place under a running process | refused: this process has read a newer one |
| B | Older sidecar, **new process** | **held chunk is readable** |
| C | Sidecar missing, or a new empty one in its place | refused |
| D | Source changed in the store, crash before the change is ingested | `STALE`: the source is read again |
| E | Contract held, source changed back, then older sidecar and new process | **`VALID`**; `STALE` if the caller passes the revision it holds |
| F | Older store, current sidecar | holds still apply, but **a corrected chunk shows its old text** |
| G | Store and sidecar both restored to the same earlier moment | **readable and `VALID`** |

D is safe because validation never trusts the sidecar about the store. A crash in
the middle of a merge is reconciled under the same request id
(`test_kill_after_a_store_change_is_reconciled`). B and E are what this follow-up
is for. F and G need more than NCP can see.

E already has a partial answer: a host that keeps the contract revision of its plan
and passes it to `validate(task_id, revision)` notices the rollback for that task.

## Proposal

Two parts. The first is small and useful alone.

### 1. A managed restore pauses protected reads

`Sidecar.restore` adds an audit row, `recovery_pending`, in a namespace of its own,
as the binding does; no schema change. `Visibility.reading` refuses while it is the
latest recovery row, with `VisibilityUnavailable`. A reviewer ends it with
`ncp knowledge reopen`, which

1. lists the holds and contracts of the restored copy, and what the witness below
   says is missing;
2. checks every watched source and records drift;
3. needs a reason and evidence, and writes `recovery_closed`.

Contracts do not become valid by this. Tasks validate again as usual.

This covers `restore`, not a file copied by hand.

### 2. A witness outside the restore set

A row that is not in the sidecar says how far the sidecar has got:
`(sidecar_id, intended, confirmed)`, where both numbers are the highest audit `seq`.
Each sidecar write becomes:

1. witness: `intended = n + 1`, by compare-and-set;
2. sidecar: commit, with audit row `n + 1`;
3. witness: `confirmed = n + 1`.

| Sidecar is at | Meaning | Protected reads |
|---|---|---|
| `confirmed`, and `intended` is the same | normal | go on |
| `intended`, above `confirmed` | crash after step 2 | go on; the next write confirms it |
| `confirmed`, below `intended` | crash after step 1, **or** the last write was rolled back | pause; a reviewer decides |
| below `confirmed` | older copy | refuse |
| above `intended` | writer without the witness, or older witness | pause |
| no witness, but the sidecar says it has one | witness lost | pause; never create one silently |

Writing the witness only after the commit would be simpler, but a hold that is lost
together with its confirmation would then go unnoticed. The third row is the price:
a crash in a short window needs an operator.

**Where the witness lives.** By default in the NCP store, because a sidecar restored
alone is the likely mistake and no new service is needed. It is an interface with
two methods, `read` and `advance`, so that a deployment that restores both together
can put it elsewhere, for example in a table of another database.

**Cost.** Two store writes for each sidecar write, which are rare. One more store
read per check: it goes into the batch that `ncp/integration/checks.py` already
sends, so this follow-up should start from that change.

## What stays undetectable

- Store, sidecar and witness restored to one moment (G, with the witness in the
  store). Only a witness outside that restore set helps. Until then: pause the
  workers, restore, reconcile, resume.
- An older store under a current sidecar (F), for chunks no contract depends on.
- Whoever can write to both the sidecar and the witness.

## Tests to write first

1. B and E above, which fail today.
2. A process killed after each of the three steps, then a read: one row of the state
   table each.
3. Two writers racing for `n + 1`: one wins, none skips a number.
4. A lost witness, and one that belongs to another sidecar: pause, nothing created.
5. `reopen` by somebody who is not a reviewer, and without evidence: refused.
6. The same on sync and async pgvector.
7. A documented control for G that shows the limit.

## Rollout and undo

An existing sidecar has no witness and works as before until a reviewer runs
`ncp knowledge witness --create`. That choice is recorded in the sidecar, so a
missing witness is noticed from then on. An older package ignores the rows and the
witness, so going back is possible; it also brings back B and E.

## Decisions needed

1. May a crash after step 1 pause protected work until a reviewer acts? The
   alternative is to accept that the very last write can be lost unnoticed.
2. Is the store the right default place for the witness?
