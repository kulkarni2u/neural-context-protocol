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
reports. It needs [principals](../NCP_HTTP_API.md) and names, for each of them,
an access filter:

```toml
[knowledge]
enabled = true
sidecar = ".ncp/consistency.db"          # relative to the project
principal_scope = "team"
access_policy = ".ncp/access.toml"       # one table per principal, or "none"
principal = "alice"                      # who stdio and the CLI read as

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
never use it to replace a lost one: restore a backup.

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
it would lift the holds placed in between. A new process cannot tell, and each
`ncp knowledge` command is one: after you restore a backup, place the later
holds again before protected work resumes.

The binding names the store by its connection target, so the DSN must contain
the host and the database name. It is a row in the sidecar's audit trail, not a new schema version. An
older NCP version can still open the file.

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
   dependencies: `python -m ncp.consistency pause`.
2. Keep the sidecar, its pending events and its audit trail. They are the only
   record of what is held.
3. Then set `[knowledge] enabled = false`, stop passing guards, or go back to the
   earlier package version. Leave protected work paused: reads without a guard
   return held chunks. Turning protection off never means that held knowledge
   was cleared.
4. Before protected work resumes, compare the open holds with what changed in
   between. Turns and memos made meanwhile stay unreadable for guarded readers.

## Cost

`benchmarks/integration/` has the commands, the raw results and what they mean.
