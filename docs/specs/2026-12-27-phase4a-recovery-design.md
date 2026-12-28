# Phase 4A follow-up — Make a rollback of the sidecar detectable

Status: implemented (2026-12-28) in `ncp/consistency/witness.py`,
`ncp/integration/visibility.py` and `ncp/integration/recovery.py`. The operator's view
is in `docs/integration/README.md`, "Recovering a sidecar".

## Problem

The sidecar is the only record of what is held. An older copy looks valid: it is
bound to the right project and store, and every checksum fits. What it lacks is
the holds placed since. A file cannot prove that it is the newest one.

## What happened before

Each row was run on SQLite before the change.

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
is for. F and G need more than NCP can see. Now B and E are refused for an enrolled
sidecar and after a managed restore, and F as well while the witness is in the store.

E already has a partial answer: a host that keeps the contract revision of its plan
and passes it to `validate(task_id, revision)` notices the rollback for that task.

## What was built

Two parts. The first is useful alone.

### 1. A managed restore pauses protected reads

`Sidecar.restore` adds an audit row, `recovery_pending`, in a namespace of its own,
as the binding does; no schema change. `Visibility.reading` refuses while it is the
latest recovery row, with `VisibilityUnavailable`. A reviewer ends it with
`ncp knowledge reopen`, which

1. needs a reviewer in every pipeline the sidecar covers, a reason, and evidence that
   cites the incident. The token of the incident is made from the project, the
   sidecar id, what the witness had confirmed, and the position (with a digest) the
   pause started from. A retry comes to the same token, another restore to another;
2. puts sidecar and witness in step, still pending. The new row is numbered after
   everything the witness knows of;
3. asks which holds are missing if rows are missing, or if nobody can tell;
4. places these holds, polls every watched source, and finishes impact walks;
5. opens a hold for each required assumption of each active contract, also at a revision
   that was resolved before. Case E is a source that looks unchanged;
6. writes `recovery_closed`, unless something is left over. In the same transaction it
   withdraws every branch approval that is not used up: the copy may not know that the
   branch was abandoned or published since. A new approval gets a new id. Because a copy
   from before the first `apply` has lost the request id, `apply` then asks the chunks
   that rest on the entries' evidence, and refuses another one, or another proposal of the
   branch; one merge found under several ids can only be abandoned. A backup from before `propose_merge` cannot be recognised this way.

Contracts do not become valid by this: each needs `revalidate` with evidence from after
the recovery was closed. Older evidence does not release a hold either.

This covers `restore`, not a file copied by hand.

### 2. A witness outside the restore set

A row that is not in the sidecar says how far the sidecar has got:
`(sidecar_id, intended, confirmed)`, where both numbers are the highest audit `seq`.
Each position also has a digest of that audit row, so two histories of the same length
differ. Each sidecar transaction that appends audit rows, up to number `m`, becomes:

1. witness: `intended = m`, by compare-and-set;
2. sidecar: commit;
3. witness: `confirmed = m`.

A commit that fails without a crash takes the reservation back.

| Sidecar is at | Meaning | Protected reads |
|---|---|---|
| `confirmed`, and `intended` is the same | normal | go on |
| `intended`, above `confirmed` | crash after step 2 | go on; the next write confirms it |
| `confirmed`, below `intended` | crash after step 1, **or** the last write was rolled back | pause; a reviewer decides |
| below `confirmed` | older copy | refuse |
| above `intended` | writer without the witness, or older witness | pause |
| `intended`, with another digest | another history | pause |
| not enrolled, but the witness knows a sidecar | copy from before the enrolment, or a killed enrolment | pause |
| another sidecar id, or enrolled at another place | wrong file, or the witness was moved | pause |
| no witness, but the sidecar says it has one | witness lost | pause; never create one silently |
| the record cannot be read, or says that the sidecar moved | damaged, or the old place of a project | pause; a reviewer can replace it |

A copy from before the enrolment looks like a sidecar that never had a witness, also to
a writer. So a write to a sidecar without an enrolment looks for the record of the
project it is bound to, and is refused if there is one. Binding stays possible, because
`reopen` needs it. If a witness file is configured, enrolling also looks into the
store: the sidecar may have been enrolled there.

Writing the witness only after the commit would be simpler, but a hold that is lost
together with its confirmation would then go unnoticed. The third row is the price:
a crash in a short window needs an operator.

**Where the witness lives.** By default in the NCP store, because a sidecar restored
alone is the likely mistake and no new service is needed. It is an interface with
two methods, `read` and `advance`, so that a deployment that restores both together
can put it elsewhere. `[knowledge] witness = "<path>"` keeps it in a file of its own.

**Cost.** One store read and two writes for each sidecar write, which are rare. A
check gets the record along with its first store query (`get_chunk_records_and_witness`)
and compares it with the last read of the sidecar, at its end. The record may be a
little old by then: a commit since puts the sidecar ahead of it, which is looked at
again. It is never kept for the next check.

**Reservation of a reopening.** While `reopen` reserves its first row, `confirmed` keeps the
old value, or `(0, "")` if there was no record. With the position of the older copy
there, a crash before the commit would make that copy look like a file that lacks one
row.

**Moved projects.** The key of the record is the project. After `bind --replace` for a new
path there is no record, and the witness is not told about the bind, so reads and
writes both pause until `reopen --recreate-witness`. Before that
commits, it replaces the record of the old path with a marker that names only the
sidecar id. A marker is not a usable record (`witness_damaged`), so an enrolled file, a copy
from before the enrolment and a new file are all refused there. A sidecar that is behind can be
bound too; otherwise nobody could reopen store and sidecar restored on a new machine.

## What stays undetectable

- Store, sidecar and witness restored to one moment (G, with the witness in the
  store). Only a witness outside that restore set helps. Until then: pause the
  workers, restore, reconcile, resume.
- An older store under a current sidecar (F), for chunks no contract depends on, if the
  witness is a file. With the witness in the store, the sidecar is ahead of it.
- Whoever can write to both the sidecar and the witness.
- A branch entry whose write had passed its last check when the recovery closed can
  still land. Stop the workers first.

## Tests

`tests/integration/test_witness.py` has the state table, kills during a write, and races of
writers. `tests/integration/test_recovery.py` has rows A to G, `reopen` killed after each
step, races of reviewers, refusals, lost and moved witnesses, and controls that show
the limits. The store-dependent ones run on SQLite, sync and async pgvector.

## Rollout and undo

An existing sidecar has no witness and works as before until a reviewer runs
`ncp knowledge witness --create`, except that each write asks the witness once whether
there should be one. That choice is recorded in the sidecar, so a
missing witness is noticed from then on. An older package ignores the rows and the
witness, so going back is possible; it also brings back B and E, and lets a restored
copy through. Do not go back while a recovery is pending.

## Decisions taken

1. A crash after step 1 pauses protected work until a reviewer acts.
2. The store is the default place of the witness.
