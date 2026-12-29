# Knowledge branches

A branch keeps competing explanations apart from main until one has been
reviewed. Entries live in the sidecar only, so `search`, `read` and every bare
NCP caller see nothing of them. This has nothing to do with Git branches or
with the source systems themselves.

```python
base = {"lag_report": guarded.source("lag_report").revision}
branch = guarded.fork(base, name="partition-skew")
guarded.put_entry(branch.branch_id, 1, BranchEntry(
    "cause", "Skewed keys overload a few partitions", evidence_ids=("measure",)))
proposal = guarded.propose_merge(branch.branch_id, base)
approval = reviewer.approve(proposal.proposal_id, proposal.digest, "evidence checked")
result = guarded.apply(approval.approval_id, request_id="merge-42")
```

## Rules

- While a [recovery](../integration/README.md#recovering-a-sidecar) is pending, nothing can be
  proposed, approved or applied.
- Closing a recovery withdraws every approval in the sidecar that is not used up,
  also the one of a partial merge or of a call that is under way. The restored file
  may not know that the branch was abandoned or published since. A reviewer approves
  the proposal again, and `apply` uses the new approval id. The old id stays refused
  for good.
- Before anything is published, the sidecar is compared with its witness. An older copy
  publishes nothing, also if it has a valid approval.
- A branch pins source revisions that are current when it is forked. Only its
  owner can see it, and reviewers who can read all its sources and evidence.
- An entry is `agent_inferred` or `synthesis`, within NCP's own trust ceiling.
  It cannot claim to be an observation or a human statement. It needs live
  `tool_result` or `user_verified` evidence before it can be proposed.
- `reject_entry` keeps a hypothesis that was ruled out, with the reason and
  the conditions it was tested under.
- The approver is a reviewer other than the proposer, and approves one digest:
  this content on this base. An approval lasts 24 hours.
- A branch is promoted once. Several proposals may exist, but while one merge
  is unfinished the others are refused, and after it they are `stale`.
- Proposer, approver and caller all need access to the sources and evidence
  when `apply` runs. Promoted chunks carry the proposer as `written_by`.

## Conflicts

`compare(branch, "main")` or `compare(branch, other)` looks at each target
three ways: pinned base, current main, and the entries.

| Status | Meaning |
|---|---|
| `unchanged` | Main is at the pinned revision; no entry |
| `main_changed` | Main moved; no entry of yours is involved |
| `left_only`, `right_only` | One side has an entry; main has not moved |
| `same` | Both branches say the same |
| `conflict` | Main moved under an entry, both branches replace it differently, or they pin different revisions |

Example: two branches start from `cause` at revision R1, and each replaces it.
The first is promoted, so `cause` moves to R2. Applying the second returns
`{"status": "stale", "reason": "base_changed"}` and writes nothing. Its owner
calls `rebase` with the current revision, writes the entry again with R2 in
mind, and proposes again; the old approval does not carry over.

A proposal is `blocked` and lists its `conflicts`: `base_changed`,
`competing_entries`, `written_against_older_base`,
`would_replace_verified_source`, `base_in_other_pipeline`, `base_held`,
`no_evidence`, or why the evidence was refused.

## Applying

The sidecar and the NCP store cannot commit together, so promotion is made
repeatable. The chunk id is derived from the proposal, the request id and the
entry. `apply` first completes what an earlier attempt already wrote.

The store keeps a record of the chunk each entry was published as, by principal
scope, pipeline, branch and `item_key`. It is made before the chunk is written, and one
caller wins. A sidecar that has forgotten a proposal finds the chunk by it, see
[After a restore](#after-a-restore). The same text in another branch, or under another
key, is another entry.

Before **every new write**, also within one call, it checks that the approval
has not expired, that proposer, approver and caller still have access, and that
every pinned source is where the approval assumed it. Only this merge's own
replacements may have moved a pin. If a check fails, nothing more is written.

| Result | Meaning | What to do |
|---|---|---|
| `applied` | Everything is visible in main | Nothing. Repeating returns the same result |
| `partial` | Some entries are, or may be, visible; `items` says which | Fix the cause and call `apply` again with the **same `request_id`** |
| `pending` | This merge made nothing visible, e.g. publishing is off, or the store cannot keep records (`publication_records_unsupported`) | Call again later, same `request_id` |
| `stale` | Base, branch or approval is out of date; nothing written (unless a partial merge was abandoned) | Rebase and propose again |

If a call ends without a result (timeout, crash), its outcome is unknown until
you repeat it with the same `request_id`. `unfinished_merges()` and the
maintenance backlog list merges that stopped part way.

Finishing a `partial` merge depends on its `reason`:

- `approval_expired`, `approver_not_authorized`: a reviewer calls `approve`
  again with the same proposal and digest. That renews the approval for the
  outstanding entries; its id does not change, so repeat the same `apply`.
- After a recovery, `apply` refuses the old approval id. `approve` gives a new one:
  use it with the same `request_id`. If the backup is from before the first `apply`,
  the sidecar does not know that id; another one is refused with the right one named.
  So is another proposal of the same branch, until the first one has been finished or
  the branch abandoned.
  If the store shows one merge under several request ids, or under another one than the
  sidecar knows, every id is refused, since going on would store entries again:
  `abandon` the branch.
- `base_changed`: these entries were approved for a base that is gone. Call
  `abandon`, and fork again from current main for what is still wanted.
  Published entries stay.

Callers may overlap on the same `request_id`. An `applied` merge stays applied,
and a late or failing caller never replaces a better outcome of an entry.

An entry that was published and has since been removed from NCP is reported as
`withdrawn` and never written again, so that merge stays `partial`.

Promoting a replacement supersedes the old chunk and is ingested like any
other change, so contracts on the old version are held.

## After a restore

A backup from before `propose_merge` has the branch, but not the proposal that was
published. Somebody proposes the branch again, a reviewer approves, and `apply` finds
the record:

| The record says | What `apply` does |
|---|---|
| The same entry on the same evidence, and the chunk is there | `reconciled`, with the original `chunk_id` and `request_id` in `items`. It adds what an interruption left out: edges, the retired base, the impact. Nothing is stored twice |
| The same, but the chunk was only announced | Writes it, under the original chunk id |
| Other content, conditions or evidence, an evidence chunk that was rewritten since, or another project | `change_conflict`, and nothing is written. The message names the chunk |
| The chunk was there and is gone, also if consolidation merged it into another | `change_conflict`; it is not brought back |
| The chunk is on hold in this sidecar | `pending`, with the item `publication_held` |

The approval has to be valid for all of these, and everyone involved needs access to the
entry and its evidence; otherwise the call ends as `pending` and says only that. After a
`change_conflict` the owner calls `reject_entry` for what is published already, or writes
what is still to be added under a new `item_key`, and proposes again. That also goes for
an entry that was changed after its chunk was announced but not stored: nobody can tell
whether that write is still under way.

A process can end after it has stored a chunk and before it has noted that. If somebody
then deletes the chunk and leaves no tombstone, the next `apply` takes it for one that was
only announced, and writes it.

Versions before this one kept no records. If the branch is from before the recovery, has
no record, and a published chunk that nothing accounts for rests on the same evidence,
`apply` refuses with `transition_refused`: that may be this entry. Equal text is not
taken as proof, in either direction. Compare the chunk that the message names. If it is
the entry, reject the entry; if not, put it into a new branch, which cannot have been
published before the recovery.

What a record cannot tell, and a reviewer has to compare by hand before approving:

- **The backup lacks the branch.** Whoever writes the entries again does it in a new
  branch, with a new id, so they count as new. Look for chunks with the same evidence
  that were `written_by` the owner since the backup.
- **Store and sidecar were restored together.** The records are gone with the chunks,
  and publishing again is right. If chunks were copied back from elsewhere, without the
  table `sidecar_witness`, they are in the store and unknown.
- **An older version published while this one was in use**, and no recovery was closed
  since. Upgrade all processes before you publish.

So an entry is published once as long as its branch and the store's records are there.
It is not a guarantee beyond that.

The records are rows of `sidecar_witness` whose key starts with `publication`; with a
store that cannot keep them, they are in the witness file. Never delete them, and copy
them along with the chunks if you move a store. An older version ignores them, so they
are still there after a rollback of the package; `ncp migrate rollback` of migration
025 would drop them. Do not publish or retry an unfinished merge with an older version:
it stores the entries again.

A `BaseStore` of your own without `swap_sidecar_witness`, and without a witness file,
can be read as before, but nothing is published to it.

## Limits

A write that has passed its last check when a recovery closes can still land, so stop
the workers before a recovery. It lands under the chunk id on record, which the next
merge uses too. The base is checked right before each write, but NCP has no
compare-and-set, so a bare writer can still get in between. That is reported
as `not_linked`, and both versions stay visible until someone resolves it.
Between writing an entry and retiring the old chunk, both are briefly visible.
