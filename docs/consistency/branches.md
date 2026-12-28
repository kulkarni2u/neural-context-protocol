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

Before **every new write**, also within one call, it checks that the approval
has not expired, that proposer, approver and caller still have access, and that
every pinned source is where the approval assumed it. Only this merge's own
replacements may have moved a pin. If a check fails, nothing more is written.

| Result | Meaning | What to do |
|---|---|---|
| `applied` | Everything is visible in main | Nothing. Repeating returns the same result |
| `partial` | Some entries are, or may be, visible; `items` says which | Fix the cause and call `apply` again with the **same `request_id`** |
| `pending` | Nothing is visible, e.g. publishing is off | Call again later, same `request_id` |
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

Limits: a write that has passed its last check when a recovery closes can still
land, so stop the workers before a recovery. A backup from before `propose_merge`
does not know the proposal that was published, and it cannot be recognised: an added
entry can be stored a second time if somebody proposes the branch again and a reviewer
approves it. Check for it before approving, and abandon the branch if it is there.
A published entry that has since been removed is not recognised under another request
id. The base is checked right before each write, but NCP has no
compare-and-set, so a bare writer can still get in between. That is reported
as `not_linked`, and both versions stay visible until someone resolves it.
Between writing an entry and retiring the old chunk, both are briefly visible.
