# Verified findings between agents (experimental)

One harness finds something. Another one, on another task of the same repository, learns
that it exists, asks for it, checks it itself, and only then uses it. No reviewer is
needed for that, and nothing becomes global. A reviewer is needed to settle a
contradiction, and to publish a [fact](../lifecycle/README.md#from-a-finding-to-a-fact)
that every task gets without asking.

This is phase 8A of the plan shared with Sarathi. The files both sides test against are in
[`tests/fixtures/intelligence_v1`](../../tests/fixtures/intelligence_v1/README.md):
`findings.json`, F04 (a conflict) and F05 (a revocation) are requests with the answers of
this code.

## Turn it on

`[lifecycle] verified_findings = true`, in a project that `ncp lifecycle setup` has bound.
The [profile](../lifecycle/profiles.md) `standard` sets it; without a profile it is off.
Restart the servers and harnesses. A task that was started before keeps working without
it: these two events answer `capability_unavailable` until the task is started again.

## The way of a finding

```python
# harness A, run r1
with memory.task(repo="payments", revision=sha, task_id="PAY-101", run_id="r1") as task:
    task.record("The events topic has 250 partitions.", key="partitions", subject="events.partitions",
                paths=["config/topics.toml"], evidence=[{"kind": "file", "ref": "config/topics.toml"}])
finding_id = task.result["findings"][0]["item_id"]

# harness B, run r9. Only the id has travelled: in a receipt, or from the orchestrator.
with memory.task(repo="payments", revision=sha, task_id="PAY-204", run_id="r9") as task:
    seen = task.resolve(finding_id)
    if seen["finding"]["payload"]["status"] == "current" and not seen["usable"]:
        ...  # look at every source yourself
        task.verify(seen["finding"], "accepted", reason="source_read", evidence_refs=["check-1"])
    if task.resolve(finding_id)["usable"]:  # again, right before the claim is used
        ...
```

A finding can be asked for if its task succeeded and it was proposed, which needs
evidence and paths, and no reviewer has turned it down. It stays in the pipeline of its
task. The reader has to be allowed to read **that** pipeline: nothing here widens an
access rule.

## Transport

Two events of the [lifecycle contract](../lifecycle/README.md#the-contract), over the
same SDK, stdio and MCP tool, with the same envelope. `ncp_intelligence_report` does not
take these records.

| Event | Payload | Result |
| --- | --- | --- |
| `resolve_finding` | `task_handle`, `finding_id`, `workspace_id`, `project_id`, optional `revision` | `finding` (a `finding.v1` record), `usable`, `verified` |
| `verify_finding` | `task_handle`, `record` (a `verification.v1` record), optional `revision` | `finding_id`, `record_id`, `status`: `accepted` or `duplicate` |

- **`usable`** is the only field to act on. It is true if the finding is `current` and
  this run has accepted it in this task, with the sources as they are now. `verified` is
  what this run has said in this task. `status` of `verify_finding` says whether the record is new, not what it
  decided.
- **`resolve_finding` is never answered from a store of answers**, not even for the same
  `request_id`. It keeps nothing.
- **`revision`** is the commit the client is at, if it has moved on since the task was
  started. Give the same one to both.

### Capability flags

Do not look at a profile or at a configuration file. Ask, with `on_task_start`:

- `result.capabilities.findings` is there only if this server resolves and verifies
  findings: `{"finding": 1, "verification": 1, "workspace_id": "…", "project_id": "…"}`.
  The numbers are the schema versions. The two ids go into every request and record. They
  are those of `[intelligence]` if that is enabled, otherwise `principal_scope` and
  `repository_id` of `[lifecycle]`.
- `result.run_id` is the run of this task: the `run_id` of the request, or a new one.
- Receipts then have `finding_ids`: up to five findings of other tasks that name a path or
  symbol of the turn, that this caller may read, that hold, that no reviewer has settled,
  and that this run has not judged yet. One that another claim contradicts can be among them. They are a hint. If they cannot be had in time, the list is empty and the
  receipt is what it would have been.

On a server where it is off none of these fields exists and the tool list is the old one.
`run_id` may be sent there and is ignored. A finding with `subject`, `effective_at` or
`valid_until` is refused there with `capability_unavailable`, so that an expiry is not lost
in silence.

### Errors

The [table of the lifecycle](../lifecycle/README.md#error-codes) has all codes. For these events:

| Code | Client |
| --- | --- |
| `finding_unavailable` | Drop the finding and everything cached about it. It is unknown, withdrawn, turned down, the same as one that was, in another workspace or not for this caller; which one is not said. |
| `memory_unavailable` | Nobody can tell now. Do not use the claim. Try again, or go on without it. |
| `verification_outdated` | Resolve again. The finding is not `current`, the record names other sources, or the commit it was checked at is not known to have the same files. |
| `verification_conflict` | The `record_id` has another content, or this run has decided otherwise about the same revisions. Do not retry. |
| `not_independent` | This run found it, or something it was made from. Another run has to check it. |
| `scope_conflict` | The record is not of this workspace, project, pipeline, task and run. |
| `unsupported_record` | Another kind or major version. |
| `capability_unavailable` | Go on without findings. |
| `invalid_request` | A field is missing or wrong; the message names it and repeats no value. |

None of them blocks a model call. A `mandatory_unavailable` for the context still does.

## The records

Both extend the envelope of [`retrieval.v1`](./README.md#the-records). Schemas:
[`finding.v1`](../../tests/fixtures/intelligence_v1/finding.v1.schema.json),
[`verification.v1`](../../tests/fixtures/intelligence_v1/verification.v1.schema.json).

### `finding.v1`

`record_id` is the id of the finding. The pipeline, task and run in the envelope are those
of the reader: those of the author are not told. `occurred_at` is when NCP looked.

| Field | |
| --- | --- |
| `status` | see below |
| `claim` | the text, only if `current` or `unresolved`; otherwise `null` |
| `subject` | what it is about, in the author's words, or `null` |
| `sources` | the evidence at the root: `source_id`, `kind`, `ref`, `revision`. That of everything it was made from is included. A `source_id` stays the same when the revision changes |
| `origin_run_id` | the run that found it. Of a published fact it is an opaque id: whose finding it was is private |
| `verification_method` | how the origin knows: `test`, `source_read`, `commit`, `none`, or `review` for a fact |
| `effective_at`, `valid_until` | since when it is so, and until when |
| `superseded_by`, `conflicts_with` | ids, only of what this reader may see as well; at most 100 of them |
| `origins` | `count` and `independence`: `single`, `shared` (several reports, one origin), `independent`, `unknown` |

| `status` | |
| --- | --- |
| `current` | Holds in this revision, and nothing readable contradicts it. |
| `unresolved` | Another claim that may hold contradicts it, or a run or reviewer rejected it. Both sides keep their claim. |
| `superseded` | Replaced by its author under the same `key`, or settled by a reviewer: another fact says otherwise, or this finding was published in other words, or the fact that was published from it was replaced. |
| `stale` | A file it rests on is different in this revision, or something it was made from is over. |
| `expired` | It, or something it was made from, is past `valid_until`. |
| `uncertain` | Nobody can tell: git does not know the revisions, the way to its evidence is too long or goes in a circle, it has more than 200 sources, or it is not in effect yet. Or a fact had settled it that does not hold now: `conflicts_with` names that fact. |

### `verification.v1`

`finding_id`, `decision` (`accepted`, `rejected`, `unresolved`), `checked_revisions`
(`source_id` and the commit at which it was looked at), `verifier_run_id` (that of the
envelope), `evidence_refs` (opaque names, which NCP keeps and does not follow) and
`reason`, a code without spaces. There is no field for a text.

- `accepted` needs every source of the finding, at commits where its files are the same as
  at the origin and at the reader, and at least one `evidence_ref`.
- To send it again, keep the `record_id` and the content, `occurred_at` included: `duplicate`. The same run saying
  the same about the same revisions under a new id is a `duplicate` as well.
- It counts for its own run in its own task only, by the same principal. A `run_id` is what
  the caller says: another task that uses the same one gets `verified: null` and has to
  check for itself, and may decide otherwise. The same task, started again with the same
  `run_id`, keeps its decision. A `record_id` names one record of a principal in all tasks.
  It is never an origin, does not raise a trust score, and
  publishes nothing. A `rejected` makes the finding `unresolved` for everybody until its
  files change or a reviewer decides. A fact, and a finding that a fact in force confirms
  in the same words and about the same subject, file or symbol, are not disputed by a
  `rejected`: it counts for the run that said it.

## How it is decided

- **Who found it.** The same words in the same task are one finding, and every run that
  has recorded them is an origin: none of them can verify it.
- **Independence.** Reports that share a run, a file, a commit or something they were made
  from have one origin, however many there are. A report without evidence, or made from a
  note without any, makes it `unknown`. Only what the reader may see is counted.
- **Contradiction.** Two claims that hold, about the same `subject`, with other numbers,
  the opposite sense, or one or two words exchanged. Without a common subject: about the
  same file or symbol, and otherwise the same sentence. No model is asked. What this does
  not find, the receiver can still reject.
- **Precedence** needs a decision with authority, for this repository, that took effect no
  earlier than the claim it settles: a published fact that no other fact contradicts.
  Being newer, or said more often, proves nothing. `ncp lifecycle review publish` has
  `--subject` and `--effective-at` for this. A claim that lost this way is no longer in the
  way of one that agrees with the fact.
- **A reviewer decides about a statement**, not about one record of it. What was rejected,
  revoked, put in other words or replaced stays so if the same words are recorded again, in
  any task and at any commit, about the same subject, file or symbol. Upper case and spaces
  make no difference. It ends while a fact with these words is in force for the reader: if
  that fact waits to be verified again, the "no" counts again until it is. If the files
  have changed and it is true now, that is the way: the new finding waits as a candidate. A
  statement in other words is another statement, also if it means the same. A decision
  counts for a reader who may not see the task it was made in: their finding with the same
  words is `finding_unavailable`, and it is not said why.
- **What was settled does not return by itself.** If the fact waits to be verified again,
  has expired, or rests on a file that is different in this revision, the claim it had
  settled is `uncertain`. It ends when a reviewer verifies, replaces or revokes the fact,
  or publishes the finding as it is. A claim that took effect after the fact is not held back.
- **Verified again.** A new version of a fact keeps the subject. With the same words it also
  keeps `effective_at` and what it is distinct from, so `review revalidate` settles nothing
  that the fact had not settled before. To say that it is so since a later time, publish it
  with `--supersedes` and `--effective-at`.
- **What it was made from.** `derived_from` may name items of a receipt, and findings that
  this run has accepted. If one of them is withdrawn, the finding is gone; if one is stale,
  replaced, expired or disputed, so is it. Followed for 8 steps and 64 items.

## Withdraw

A reviewer who may see a finding ends it with `ncp lifecycle review revoke ID`. From then
on every question about it, and about what was made from it, is `finding_unavailable`,
also a repeated one and after a restart.

- Revoking a **fact** also ends the finding it was published from, and every other finding
  that says the same. So does rejecting it when it waits to be verified again.
- A **fact** that was published from the finding, or from something made of it, is withheld
  from everybody and waits as a candidate for `review revalidate`: it has evidence of its
  own, and a reviewer has to say whether that is enough. `revoke` prints these facts.
- A finding made from something withdrawn cannot be published.

This is about the exchange between tasks. A task keeps its own notes: what it has recorded
itself can still be in its own context after a reviewer has rejected it, or revoked the fact
that was published from it or another finding with the same words. Revoke the finding itself
to end that as well. A finding of another task that was made from a turned-down one is
`uncertain`.

A client that has the text has to ask again
before it uses it: NCP cannot take back what it has given out.

## Turn it off

Set `verified_findings = false` and restart. If `ncp lifecycle migrate --apply` turned it
on, `ncp lifecycle migrate --rollback` does the same; it undoes only that, and not the
profile of a new project or a setting of your own.
Nothing is deleted. Findings, verifications and decisions stay in the ledger and are there
when it is turned on again.

- Four tables are added to `.ncp/lifecycle.db` when it is first used: `finding_details`,
  `finding_runs`, `task_runs`, `verifications`. The version of the file does not change and no other table
  does, so the previous package goes on using it. No store is migrated.
- Findings recorded while it was off, or by an older package, have no known run. They are
  shown to their own task as before and cannot be resolved by another. The same goes for
  one that is recorded again while it is off; an older package does not note that.
- A finding that was made from one of another task stays withheld if that one is
  withdrawn. An older package does not check this for the notes of a task's own.
- **Turning off `[lifecycle]` does not withdraw what was published.** Facts are global
  chunks of the store, and ordinary reads see them. To end one, `review revoke` it first.

## Limits

- A run is who its principal says it is. NCP cannot see that two runs are one agent, so
  register each harness as a principal of its own. Give each agent a `run_id` of its own as
  well: one that has the `run_id` of the author is taken for the author, whoever it is, and
  cannot verify the finding.
- NCP does not open the sources and does not repeat a check. It compares revisions with
  git, and takes the word of the verifier for the rest.
- One workspace and one project. A finding of another is unknown here.
- Contradictions are looked for when somebody asks, among the items of the ledger. That
  takes longer as they grow, and is subject to `[lifecycle] timeout_ms`.
