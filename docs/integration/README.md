# Protected reads (experimental)

`ncp.integration` connects two parts that did not know about each other: the
[consistency sidecar](../consistency/README.md), where a reviewer quarantines a
chunk, and the readers that build answers from chunks. Before it, a chunk
quarantined through the sidecar still counted as evidence in
[insights](../insights/a1_evidence_independence.md), because snapshots only
looked at a marker in the chunk's own metadata.

It is off unless you pass a guard or enable `[knowledge]` for a project
([below](#a-whole-project)). Nothing in NCP uses it by default, and importing
it opens no file and starts no thread.

## One decision

A chunk may be read when all of this is true **now**:

1. the principal directory knows the principal and allows it in the pipeline;
2. the chunk is in that pipeline or global, and passes the access filter of the
   principal and of the selected context policy;
3. nothing it is a version of is held: not the chunk, not a chunk that was
   merged into or from it by an alias, not the original it is a filtered copy
   of (`raw_ref`). A `status:quarantined` marker in its conditions adds a hold;
   removing the marker does not lift one.

A hold is placed on every stored version of the text: the item, the originals
it was filtered from, and all their copies. That list is kept with the hold, so
a copy that is merged, rewritten or loses its original later stays held.

Everything else looks missing. Responses, reports and exceptions do not say
that something was left out, how many, or why.

A stale task contract is a different thing. `resolve` reports holds,
`validate` reports whether one task's assumptions still hold. A stale contract
warns its own task and hides nothing from anybody.

## Use

A reviewer binds the sidecar to the project and store once:

```python
from ncp.consistency import Scope, Sidecar
from ncp.integration import Visibility, bind_sidecar

bind_sidecar(Sidecar(path), store=store, project=project_dir, directory=directory,
             scope=Scope("team", "pipe", "rita"))
```

Then trusted code builds a guard from an identity it has already
authenticated. Never take the identity or the sidecar path from a model:

```python
guard = Visibility(path, store=store, project=project_dir, directory=directory).guard(
    Scope("team", "pipe", "alice"))

seen = guard.resolve(["c1", "c2"])       # seen.records, seen.complete
check = guard.validate("task-7")         # check.status, check.requires_revalidation, check.warnings
snapshot = capture_snapshot_sync(store, scope_id="pipe", policy_revision="p1", as_of=now, guard=guard)
```

`AsyncVisibility` has the same methods as coroutines and works with every
store; `capture_snapshot_async` takes its guard.

The guard also goes to the readers. It brings the store, so do not pass one:

```python
ncp.get_context(agent=block, guard=guard)
response = ncp.run(agent=block, turn="...", adapter=adapter, guard=guard, task_id="task-7")
await async_guard.call(ncp.run, agent=block, turn="...", adapter=adapter)   # in a worker thread
```

`agent_id` and `pipeline_id` of the block must be the guard's own.

In a guarded snapshot:

- outcomes that rest on an unreadable chunk, and contradictions or dissent that
  involve one, are left out;
- a source or successor that cannot be read becomes the marker
  `ncp:unresolved-reference`. It stands for missing, hidden and held references
  alike, and keeps a chunk derived from a held one from counting as independent
  evidence;
- the same marker is added to a chunk with an unreadable ancestor at any
  distance, and replaces metadata (`claim_id`, `source_event`, `key`,
  `provider`, `revision`, `value_digest`) that is the id of an unreadable chunk;
- `limit` and `search_complete` count readable chunks and outcomes only.
  Outcomes are looked for among the newest 2,000 of the store;
- arguments that narrow the request (`access_filter`, `visible_pipelines`) count
  the same way: what they leave out is unreadable for this snapshot, so it is not
  named as a source, an objection, a task result or in an outcome either;
- if a chain of aliases is cyclic, or a chain of aliases or copies is longer
  than 64 links, the chunk is left out and the snapshot is marked incomplete,
  so consensus and coverage answer `unknown`.

## Context, answers and memos

- **Context** leaves out unreadable chunks before ranking, so the result still
  has up to `k` chunks. References to unreadable chunks are removed. Whispers
  that name an unreadable chunk or turn in a reference or in the fields of a
  result stay queued; free text is not searched. An earlier turn is shown only
  if everything it rests on is recorded, can be read in the revision the turn
  saw, and was not deleted, superseded or expired since. Correcting a chunk
  does not bring back a turn made from the old text.
- A stricter context policy, or `Assembler(access_filter=...)`, applies to the
  references, whispers and earlier turns of a context as well, not only to its
  chunks.
- **`run`** checks again after the provider call. If something the answer rests
  on was withdrawn, rewritten, superseded or expired meanwhile, the answer is
  thrown away and made once more;
  the second time `ReadInterrupted` is raised. The calls are still billed and
  logged. The answer is recorded with all its sources, those of the earlier
  turns it was shown included.
- **`Assembler(guard=...)`**: pass `AssemblyResult.sources` to
  `post_turn(sources=...)`. A turn posted without it is stored, but no guarded
  read shows it. `retrieved_chunk_ids` count in the version this assembler
  returned since it assembled the context; with an id it did not return, no
  guarded read shows the turn either.
- **`stream`** makes the same check before each piece, and once more at the
  end: grants, holds, every source in its revision, supersession, expiry, and
  with `task_id` the contract, including dependencies the context does not
  show. If one fails it stops with `ReadInterrupted` before the next piece.
  **Text that was already delivered cannot be recalled**: a caller that shows
  pieces at once has to mark them as withdrawn. The interrupted answer is
  neither memoized nor recorded as a turn. Changes to other knowledge do not
  interrupt it. Each piece costs a few store and sidecar reads, so pass on
  larger pieces if your provider sends single tokens and the store is remote.
  [How a check is made](#how-a-check-is-made) has the details.
- **Memos** belong to one principal, pipeline and access filter. One is reused
  only if it lists its sources and each can still be read, is current and was
  not merged away. An answer without sources is not memoized.
- **`task_id`** requires that task's contract to be `VALID` before and after
  the call, otherwise `RevalidationRequired` is raised. An unregistered task
  is not valid. This is a check, not a lock.

### How a check is made

A check reads the holds and the task's contracts from the sidecar in one
transaction, then what it needs from the store in as few queries as possible,
then the holds and contracts once more. Each fact is read once and handed to the
rules above. If a hold or contract changed in between, the strict check below
decides. A check notices everything that was committed before it began. A change
to the store that is committed while the check is reading may be noticed only by
the next one, so after the last piece it can go unnoticed, as with any change
that comes a moment later. Nothing is kept for the next check: no verdict, no counter and no
time to live, because no counter covers all writers of a store and an expiry is
written by nobody.

`Visibility(..., strict=True)`, or `strict_checks = true` in `[knowledge]`, goes
back to reading each fact again whenever a rule asks for it. The rules are the
same and it takes about twice the time or more, unless holds or contracts of the
pipeline change during the check, when both are made. As it reads for longer,
and some facts more than once, it can notice a store change from that time one
piece earlier. Use it to compare, or to undo the change without changing the
package. An older package refuses the unknown key `strict_checks`: remove it
before you go back to one.

Ontology enrichment is off under a guard: its statements are not checked
against holds.

## Analyses, replay and debt

- `analyze(guard, function)` captures a guarded snapshot, runs the function and
  captures again. If the snapshots differ, or an item expired meanwhile, it
  starts over, at most once. With `as_of=` items are judged at that time instead.
- `AccessCheckedCache.get` and `put`, and `recheck_access_before_export`, take
  `guard=`. A result is reused or exported only while every source has the same
  revision, can be read and is current. `put` and the export need these
  `sources`: the `guard.resolve(...)` the result was made from.
- `missed(turn, solution, runner, guard=guard, trace_digest=digest)` authorizes
  the recorded ids itself. Capture the turn `with_revisions=True` and store
  `turn.trace_digest()` apart from it. If the trace was changed, belongs to
  somebody else, or its baseline or candidate cannot be read, is outdated or
  has another text now, no saving is claimed and the runner is not called. This
  is checked before every call of the runner.
- `rank_issues(snapshot, findings=guard.findings())` adds open holds, for
  reviewers only, and changed dependencies of the caller's own tasks (for a
  reviewer, of all tasks). One cause is one issue, with the distinct tasks it
  affects. A dependency that cannot be read is shown as `task:<id>`. Unfinished
  impact walks are listed as incomplete coverage.

## A whole project

`[knowledge]` puts the project's MCP server behind guards and adds three
reports, and a [feed of changes](changes.md) if you turn it on. It needs [principals](../NCP_HTTP_API.md) and names, for each of them,
an access filter:

```toml
[knowledge]
enabled = true
sidecar = ".ncp/consistency.db"          # relative to the project
principal_scope = "team"
access_policy = ".ncp/access.toml"       # one table per principal, or "none"
principal = "alice"                      # who stdio and the CLI read as
witness = "store"                        # or a file, see "Recovering a sidecar"

[principals.alice]
token_sha256 = "..."
agent_id = "alice"
pipelines = ["pipe"]

[principals.rita]
token_sha256 = "..."
agent_id = "rita"
capabilities = ["verify"]                # a reviewer
```

Then a reviewer binds the sidecar, once:

```bash
ncp knowledge bind --principal rita --pipeline pipe --create
```

`--create` makes a new, empty sidecar. Leave it out if you already have one, and
never use it to replace a lost one: restore a backup. Then
[enrol the sidecar](#recovering-a-sidecar), so that an older copy of it is noticed.

A half-configured `[knowledge]` stops the start. Changes to the principals, the
access filters or the sidecar apply from the next request.

### Reports

| Python (`ncp.integration.service`) | CLI | MCP |
|---|---|---|
| `status(guard=, task_id=)` | `ncp knowledge status --pipeline P [--task T]` | `ncp_knowledge_status` |
| `coverage(requirements, guard=)` | `ncp knowledge coverage --pipeline P --requirements FILE` | `ncp_knowledge_coverage` |
| `debt(guard=, limit=)` | `ncp knowledge debt --pipeline P [--limit N]` | `ncp_knowledge_debt` |

`KnowledgeService(config, store).guard(pipeline_id)` builds the guard in Python.
All three give the same JSON:

- `complete: false` means that something may be missing: an impact walk is not
  finished, there are more than 1,000 readable chunks, or `debt` could not read
  all tasks. A report never presents that as "nothing found".
- Entries are in a fixed order. At most 100 requirements or issues and about
  16 KiB are returned; `truncated` says that there are more.
- If protected knowledge cannot be checked, the answer is
  `{"available": false, "error": "visibility_unavailable"}` (or `access_denied`,
  `read_interrupted`). Do not read it as "nothing is held". The CLI exits with 1;
  with 2 for invalid input or if `[knowledge]` is not enabled.
- They only read. A changed source that nobody ingested shows as
  `requires_revalidation`, but `status` does not record it; running the task or
  ingesting the change does. Quarantine, release and merge approvals stay with
  `ncp.consistency` and its reviewers.

The MCP tools are listed in the `standard` and `full` profiles.

### The same agreement

With a task, `status` answers for all of the caller's active contracts for it.
`task.revision` is the number of the newest one only, and a replacement starts at
1 again: **an equal revision does not mean that nothing was replaced.**
`task.contract_set_id` (in Python `TaskValidation.contract_set_id`) does:

| | |
|---|---|
| Present | only if `status` is `VALID`; otherwise `null` |
| Changes when | a contract of the task is registered, replaced, retired, held, revalidated or renewed; the sidecar is restored, or a recovery is reviewed |
| Stays the same | between readings, after a restart, and whatever other principals, pipelines and tasks do |
| Bound to | the principal, its scope, the pipeline and the task |
| Tells | nothing: it is a digest, names no contract and permits nothing (`authorizes_write` stays `false`) |

Save it with a plan and with the approval of that plan, and compare it for
equality before every protected step and again right before the write. If it is
another one, plan and ask for approval again. If there is none, do not go on: the
task is not `VALID`, or the server is older and cannot tell. Do not make one up
from the revision, and do not add it to an approval that was given without it.

A changed value of an optional assumption is a warning and does not change it. A
file that was copied over an unenrolled sidecar by hand is not noticed at all;
[enrol it](#recovering-a-sidecar).

**Older versions.** The field was added without a new sidecar schema or tool
argument, so there is nothing to migrate. A client that does not know it ignores
it and keeps comparing numbers: it stays open to a replacement at the same
revision until it is upgraded. An older server does not send it; a client that
needs it has to refuse protected work there. To roll back, stop protected writers
first: after the rollback they have nothing to compare.

### The existing MCP tools

`ncp_get_context`, `ncp_fetch`, `ncp_recall`, `ncp_wait_whispers`,
`ncp_post_turn`, `ncp_record_outcome`, the memo tools, `ncp_write_memory`,
`ncp_remember` and `ncp_emit_whisper` keep their names and profiles. All other
tools, `/api/*`, `/events` and `POST /skills` use the bare store and are switched
off, and so are `ncp handoff` and other code that assembles context without a
guard. `stream` and `delta` in `ncp_get_context` are ignored.

**Who is calling.** Reads and writes are made as the authenticated principal, over
stdio as the configured one. The agent and pipeline in the arguments have to be
its own, and `pipeline_id` is required. Capabilities apply on stdio too:
`verify` for `ncp_verify_memo` and `src: user_verified`, `record_outcome` for
`ncp_record_outcome`. Tokens, grants and the sidecar are checked on each call. If
the sidecar cannot be read, writes are refused as well.

**What a turn rests on.** The server records what it showed, by context, so that a
later hold or correction withdraws the turns made from it.

- `ncp_get_context`, `ncp_fetch`, `ncp_recall` and `ncp_lookup_memo` return a
  `context_id` with what they show. Pass the ids to `ncp_post_turn` as
  `context_ids`: all that the answer uses, earlier ones that are still in the
  agent's transcript included.
- The turn is recorded with everything these contexts showed, and with
  everything else the principal has open in that pipeline. Only naming a context
  closes it. Naming too few therefore loses nothing for 6 hours in the same
  server process, but turns may then depend on more than they used, and one held
  chunk hides all of them. Use one principal per concurrent worker to avoid that.
- `sources_recorded: false` in the answer means that the turn is stored, but that
  guarded reads leave it out. That happens if `context_ids` is missing, or names a
  context this server process does not know: after a restart, after 6 hours, or
  after 256 newer ones. The same if these contexts showed two versions of a chunk. A fetch from before that, which the turn does not name,
  cannot be noticed.
- `ncp_record_memo` needs the `turn_id` of the posted turn it is about. Otherwise
  nothing is recorded (`"reason": "sources_unknown"`). The same if `chunk_ids`
  names one that the turn does not rest on. The answer, its sources and their
  revisions are one row: a replacement is stored as a whole or not at all, and
  it needs a new verification if any of them differs. `ncp_record_memo` and
  `ncp_lookup_memo` return the `version` of the answer, and `ncp_verify_memo`
  needs it: it does not verify an answer that has replaced the one you checked,
  or one that rests on something held or outdated. Memos belong to one
  principal, so only a principal with `verify` can verify its own; others reuse
  theirs only with `[memoization] allow_unverified = true`.

**What a write tells.** `supersedes`, `contradicts` edges, the `ref` of a dissent
and `chunk_ids` of an outcome must be readable; a held chunk, one of another
pipeline and an unknown one get the same refusal. A new chunk is not dropped as a
duplicate of one the caller cannot read. If a chosen `chunk_id` or `turn_id` is
taken by something the caller may not read or change, the answer is only that it is not
available. This does tell that the id exists, so do not put anything
confidential into ids. `ncp_record_outcome` needs `pipeline_id` and `chunk_ids`,
and does not take a `decision_id`. `tried` and `failed` notes are not carried over
from earlier turns, because they are free text.

An answer that is longer than `result_full` may be is cut without keeping the
original in raw chunks.

The other CLI commands are operator tools on the bare store. Do not give them,
or the store's credentials, to an agent.

## When the sidecar is not there

A missing, unreadable, damaged, outdated or wrongly bound sidecar, or one with
unsafe permissions, raises `VisibilityUnavailable`
(`code = "visibility_unavailable"`). There is no fallback to the bare store,
and no empty sidecar is created. The file is checked on each read, so reads
work again once it is back.

A sidecar that is older than one the process has already read is refused, since
it would lift the holds placed in between. A new process, and each
`ncp knowledge` command is one, can tell only if the sidecar was restored with
`restore` or is enrolled with a witness: [Recovering a sidecar](#recovering-a-sidecar).

The binding names the store by its connection target, so the DSN must contain
the host and the database name. It is a row in the sidecar's audit trail, not a new schema version. An
older NCP version can still open the file.

## Recovering a sidecar

An older copy of the sidecar looks valid; all it lacks is the holds placed since.
Two things keep it from being believed:

- `python -m ncp.consistency restore` marks the copy. Protected reads pause until a
  reviewer has *reopened* it.
- The *witness*, a record outside the sidecar, says how far the sidecar has got.
  Each write of an audit row is announced there, committed, and confirmed. An
  older copy is then refused however it got there. This starts when a reviewer
  enrols the sidecar.

### Enrol

Do it once, right after `bind`, or for an existing sidecar while you know that it is
the newest one. It needs a reviewer. First upgrade every process that uses the
sidecar: an older NCP version ignores the witness, and what it writes looks like a
rollback to the others.

```bash
ncp knowledge witness --principal rita --pipeline pipe --create
ncp knowledge witness --principal rita --pipeline pipe           # compare; changes nothing
```

The record is kept in the NCP store, which notices a sidecar restored alone. If
you restore store and sidecar together, keep it on a volume that is not restored
with them:

```toml
[knowledge]
witness = "/var/lib/ncp/witness.db"      # default "store"; relative to the project
```

Set the key, run `witness --create`, which also makes the file, and restart the
processes that use the project. In between, reads pause. If the sidecar was
enrolled before, or the store has a record of this project, `--create` refuses:
change the key and [reopen](#reopen) with `--recreate-witness`. A host that builds
`Visibility` or `Consistency` itself passes
`witness=ncp.consistency.witness.configured_witness(config, store)`. With an async
store, use `AsyncConsistency` without `witness=`, or wrap the store in `AsyncStoreBridge` first.

A `BaseStore` of your own that does not implement `get_sidecar_witness` and
`swap_sidecar_witness` cannot say whether the sidecar was enrolled, so protected reads
pause with it, also without an enrolment. Implement both, or name a file as above and
enrol the sidecar in it.

There is one record per project path and witness, so one sidecar for each project
path and store. Two hosts that have the project at the same path and share a store
would take each other's record for their own. Give each host a witness file, or
use different paths.

### What a pause looks like

Reads raise `VisibilityUnavailable`; the CLI and the MCP tools answer
`{"available": false, "error": "visibility_unavailable"}`. The log has one line
with numbers only, `protected reads refused: sidecar older_copy (seq=7,
intended=12, confirmed=12)`, unless the reason is a restore, and the refusal is
noted next to the record. `ncp knowledge witness` shows these notes, the numbers and
the standing; it exits with 1 while reads are paused.

| `standing` | Meaning | What to do |
|---|---|---|
| `legacy` | not enrolled; an older copy is noticed only after `restore` | enrol |
| `confirmed` | in step | nothing |
| `unconfirmed` | a crash right after a commit; nothing is lost | nothing, the next write confirms it |
| `older_copy` | rows are missing that were certainly committed | put the newest file back, or reopen |
| `unresolved` | a crash right before a commit, or the last write is gone | reopen |
| `ahead` | the witness is older: the store was restored, or something wrote without the witness | find out which, then reopen |
| `forked` | another history with the same length, for example a restored copy that is one row behind | put the right file back, or reopen |
| `enrolment_missing` | a copy from before the enrolment, or an enrolment that was killed; it cannot be written either | put the newest file back, or reopen |
| `witness_missing` | the record is gone, or the project or the witness was moved | put it back, or reopen with `--recreate-witness` |
| `witness_damaged` | there is a record, but it cannot be read; or it says that the project was moved elsewhere from here, or copied and reopened there | if the project was moved, go on at its new place. Otherwise reopen with `--recreate-witness`. If the witness file is no database any more, move it away first |
| `wrong_identity` | the sidecar of something else, or the witness was configured elsewhere | the right file; if only the place changed, reopen with `--recreate-witness` |

If the newest file still exists, putting it back is always better: nothing is missing then.
A sidecar and the `-journal` next to it belong together. Move both, never one
of them, and first move away both files that are in the place: SQLite undoes in
whatever file it finds there what the journal says, and nobody would notice.

A command that only reads cannot clear up after a killed writer. It says so; run
`ncp knowledge status` once, which opens the file for writing, and repeat it.

### Reopen

1. Stop the workers. Move the old sidecar away together with its `-journal`, if there
   is one, and keep both: they may still tell which holds there were. Then restore
   straight into place:

   ```bash
   mkdir .ncp/consistency.old && mv .ncp/consistency.db* .ncp/consistency.old/
   python -m ncp.consistency restore --from backup.db --to .ncp/consistency.db
   ```

   Do not move a restored file over the old one: a journal that was left behind would
   undo the restore, and with it the mark. `restore` refuses if there is one. It needs
   a file system with hard links. If it was killed, it can leave a `.restore-*.tmp`
   file behind: delete it and never open it.
2. Look. This changes nothing and prints the *incident*, which rows are missing, and
   what the copy holds in each pipeline:

   ```bash
   ncp knowledge reopen --principal rita --pipeline pipe --dry-run
   ```

3. Find out which holds were placed after the backup: from the log, the reviewers, an
   `export-pending`. Write down what you did as evidence: a **new** `tool_result` or
   `user_verified` chunk in that pipeline that cites the incident. The MCP tools are
   paused as well, so write it with the bare store:

   ```python
   import ncp
   from ncp.types import SubconsciousChunk

   ncp.write_memory(SubconsciousChunk(
       chunk_id="review-0412", layer="episodic", src="user_verified", written_by="rita", pipeline_id="pipe",
       content="Compared the holds with the incident log of 12 April. One is missing: sub_topic_config.",
       source_refs=["sidecar@1f0c5b7a9d3e2468"]), allow_duplicate=True)
   ```

4. Reopen. Name each missing hold, or state that there is none:

   ```bash
   ncp knowledge reopen --principal rita --pipeline pipe --reason "restored after disk failure" \
       --evidence review-0412 --hold pipe sub_topic_config       # or --no-missing-holds
   ```

5. Every task now has to be [revalidated](../consistency/contracts.md) with fresh
   evidence, and every [branch](../consistency/branches.md) that was not fully merged
   has to be approved again. Start the workers again. A process that ran throughout a restore of a
   sidecar that was never enrolled has to be restarted if it had read a newer one.

Exit status: 0 closed, 1 still open (`still_open` says why; always after a dry run),
2 refused. The report is printed either way. `missing` has the first and last number
of the audit rows the file lacks: `null` if it lacks none, and `null` in place of a number
that is not known. `scopes` lists for each pipeline what is on hold, and what was
placed, had changed and was held for this incident. The counts are complete; ids are
listed up to 100, and only of chunks that you may see. `approvals_withdrawn`
counts the branch approvals that closing took back. If the store cannot be reached,
the error is `store_unavailable` and the exit status 2. In Python: `witness_status`,
`enrol` and `reopen` of `ncp.integration`; a refusal has the report as `exc.report`.

What `reopen` does, in this order:

- It needs a reviewer in **every** pipeline that has a row in the sidecar, whatever
  the principal scope. `--pipeline` is where the evidence is.
- It puts sidecar and witness in step again, with the recovery still pending. New
  audit rows continue after the highest number the witness knows, so the gap stays
  visible.
- It places the stated holds, reads every watched source again, finishes impact
  walks, and opens a hold for each required assumption of each active contract.
  That covers a source that was changed and changed back meanwhile. Holds and
  contracts of the copy are never cleared.
- It closes the recovery, unless something is left over. In the same step it
  withdraws every branch approval that is not used up, in all pipelines, with an
  audit row for each. Both rows of the recovery stay in the audit trail, with reason
  and evidence. Evidence that is older than this does not
  revalidate a task and does not release a hold.

A run that was refused, interrupted or killed can be repeated with the same
arguments and the same evidence. Until it is closed, contracts are not `VALID`, cannot be
revalidated or renewed, and protected reads pause. If the file is replaced again,
that is another incident and needs its own evidence.

If another reviewer has closed it before your holds were placed, or there is nothing
to reopen, the error names those of your `--hold` that are not on hold. Place
them with `Consistency.transition(chunk_id, revision, reason, to="quarantined")`.

### Several principal scopes in one sidecar

The command knows the principal scope of `[knowledge]` only, and refuses if the
sidecar has rows of others. Reopen it in Python, with a directory that knows the
reviewer in all of them. Holds in another scope are placed there, once the first
call has put sidecar and witness in step:

```python
from ncp.config import load_config
from ncp.consistency import Consistency, Scope, StaticDirectory
from ncp.consistency.witness import configured_witness
from ncp.integration import reopen
from ncp.principals import Principal
from ncp.stores.factory import create_store

config = load_config(cwd=".")
store = create_store(config)
rita = Principal("rita", "rita", None, frozenset({"verify"}))
directory = StaticDirectory()
for team in ("team", "other"):
    directory.grant(team, rita)

given = dict(pipeline_id="pipe", principal="rita", directory=directory, reason="restored after disk failure",
             evidence_ids=["review-0412"])
reopen(config, store, **given)                       # still open: missing_holds_not_stated
other = Consistency.open(config.project_root / config.knowledge.sidecar, store=store, directory=directory,
                         scope=Scope("other", "pipe", "rita"), witness=configured_witness(config, store))
other.transition("sub_topic_config", other.item_status("sub_topic_config").revision, "was on hold",
                 to="quarantined")
report = reopen(config, store, **given, holds=[("pipe", "another_chunk")])   # or no_missing_holds=True
```

### Moving a project or its store

`ncp knowledge bind --replace` binds the sidecar to the new place. If the project
directory moved, the record of the old one no longer counts: reads and writes of an
enrolled sidecar pause as `witness_missing` until
`ncp knowledge reopen --recreate-witness`. If the record of the old place is in the same
witness, that puts a note there that the sidecar has moved. Whatever sidecar is at the
old place then, an older copy or a new one included, is refused as `witness_damaged`, and a
project that was copied and not moved pauses where it came from. To move back, do the
same again: `bind --replace` and `reopen --recreate-witness`. If only the store moved,
with its data, and the sidecar is in step, reads go on right after the bind.

### What is not noticed

- Store, sidecar and witness restored to the same moment. Only a witness outside
  that set helps. Without one, keep the workers stopped after such a restore and
  compare the holds by hand.
- An older store under the current sidecar, if the witness is a file: holds still
  apply, but a corrected chunk shows its old text again if no contract depends on
  it. With the witness in the store the sidecar is `ahead`, and reads pause.
- An older copy put in place by hand if the sidecar was never enrolled, or was enrolled
  with a witness file and the key says `store` now.
- Whoever can write to both the sidecar and the witness.
- A published branch entry, if the backup is so old that it lacks the branch itself, or if
  the store was restored together with the sidecar. The record of what was published is in
  the store, under the branch and the entry: a new branch is another one, and an older
  store has neither the record nor, usually, the chunk. See
  [what a reviewer compares then](../consistency/branches.md#after-a-restore). Everything
  else is recognised, also after a backup from before `propose_merge`.
- Two copies of a project, if a reviewer reopens the copy and afterwards the original:
  both go on, each on its own.
- An older NCP version ignores the witness and the mark of `restore`, and lets an
  older copy through. Upgrade all processes first, and do not go back to one while a
  recovery is pending.
- `Consistency` itself does not compare with the witness when it reads, only when it
  writes and before it publishes from a branch. While a recovery is pending, its `read`, `search` and `lookup_memo` refuse,
  nothing is proposed, approved or published from a branch, no hold is released, and
  `validate` is not `VALID`, but an older copy that was put in place by hand is noticed
  only by its next write. Trusted hosts decide through a guard.

A check reads the record together with the chunks it asks the store for, or opens the
witness file once. A write of the sidecar costs one read and two writes of the record,
and one read before it is enrolled. Writes are rare, reads are not cached.

## Supported reads and limits

| Read | Guarded |
|---|---|
| `Visibility.resolve`, `Visibility.validate` | yes |
| `capture_snapshot_sync`, `capture_snapshot_async`, and consensus, coverage and evaluation computed from their snapshots | with `guard=` |
| `get_context`, `run`, `stream`, `Assembler(guard=...)`, `ReadGuard.store()`, the memos they use | with `guard=` |
| `missed`, `AccessCheckedCache`, `recheck_access_before_export`, `rank_issues(findings=...)` | with `guard=` or its findings |
| `ncp knowledge`, `ncp_knowledge_*`, and the MCP tools listed [above](#the-existing-mcp-tools) | with `[knowledge]` enabled |
| other MCP tools, `/api/*`, `/events`, `POST /skills`, ontology, `ncp handoff` | switched off with `[knowledge]` enabled, otherwise not guarded |
| other CLI commands, `assess_support(store=...)`, `coverage(store=...)` | no |

- A hold belongs to one principal scope and pipeline. A global chunk held in one
  pipeline can still be read in another.
- `assess_support` and `coverage` called with `store=` read the bare store, also
  when they are given a guarded snapshot.
- Every worker of a pipeline has to use guarded calls. An unguarded turn does
  not record what it rests on, so guarded readers do not see it, and neither do
  they see turns from before you started to use a guard.
- A whisper that repeats held text without naming its source is not recognized.
- A revision covers the text of a chunk, its origin, type, pipeline and
  conditions, not its trust or verification. Lowering those does not interrupt a read unless a filter then
  excludes the chunk; put it on hold to withdraw it.
- A new chunk replaces an old one once `store.supersede` says so, as the MCP
  write tool does. The `supersedes` field alone does not make the old one stale.
- A paraphrase or summary is a new chunk, not a copy. It stays readable when its
  source is held, but does not count as independent evidence.
- Whoever has the bare store, or its database, is not restricted by this.
- A snapshot is a reading, not a lock: a hold placed after it was captured shows
  in the next one.

## Turning it off again

1. Pause the workers that rely on protected reads and whatever changes
   dependencies: `python -m ncp.consistency pause`. Finish the merges that
   `unfinished_merges()` lists, or do not touch their branches until you are back on this
   version.
2. Keep the sidecar, its pending events and its audit trail. They are the only
   record of what is held.
3. Then set `[knowledge] enabled = false`, stop passing guards, or go back to the
   earlier package version. Leave protected work paused: reads without a guard
   return held chunks. Turning protection off never means that held knowledge
   was cleared.
   An older package refuses the unknown key `witness` and the section
   `[knowledge.changes]`, cannot open a sidecar before
   [`ncp knowledge feed remove`](changes.md#going-back), and must not be used while a
   [recovery](#recovering-a-sidecar) is pending.
4. Before protected work resumes, compare the open holds with what changed in
   between. Turns and memos made meanwhile stay unreadable for guarded readers.

## Cost

`benchmarks/integration/` has the commands, the raw results and what they mean.
