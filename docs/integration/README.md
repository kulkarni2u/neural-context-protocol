# Protected reads (experimental)

`ncp.integration` connects two parts that did not know about each other: the
[consistency sidecar](../consistency/README.md), where a reviewer quarantines a
chunk, and the readers that build answers from chunks. Before it, a chunk
quarantined through the sidecar still counted as evidence in
[insights](../insights/a1_evidence_independence.md), because snapshots only
looked at a marker in the chunk's own metadata.

It is off unless you pass a guard. Nothing in NCP uses it by default, and
importing it opens no file and starts no thread.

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

## When the sidecar is not there

A missing, unreadable, damaged, outdated or wrongly bound sidecar, or one with
unsafe permissions, raises `VisibilityUnavailable`
(`code = "visibility_unavailable"`). There is no fallback to the bare store,
and no empty sidecar is created. The file is checked on each read, so reads
work again once it is back.

A sidecar that is older than one the process has already read is refused, since
it would lift the holds placed in between. A new process cannot tell: after you
restore a backup, place the later holds again before protected work resumes.

The binding names the store by its connection target, so the DSN must contain
the host and the database name. It is a row in the sidecar's audit trail, not a new schema version. An
older NCP version can still open the file.

## Supported reads and limits

| Read | Guarded |
|---|---|
| `Visibility.resolve`, `Visibility.validate` | yes |
| `capture_snapshot_sync`, `capture_snapshot_async`, and consensus, coverage and evaluation computed from their snapshots | with `guard=` |
| `get_context`, `run`, `stream`, `ncp_fetch`, memo and cached reports, replay, `assess_support(store=...)` | not yet |

- A hold belongs to one principal scope and pipeline. A global chunk held in one
  pipeline can still be read in another.
- `assess_support` and `coverage` called with `store=` read the bare store, also
  when they are given a guarded snapshot.
- A paraphrase or summary is a new chunk, not a copy. It stays readable when its
  source is held, but does not count as independent evidence.
- Whoever has the bare store, or its database, is not restricted by this.
- A snapshot is a reading, not a lock: a hold placed after it was captured shows
  in the next one.

## Turning it off again

Stop the workers that rely on protected reads first. Keep the sidecar, its
events and its audit trail; they are the only record of what is held. Then stop
passing guards or go back to the earlier package version. Reads without a guard
return held chunks, so turning protection off never means that held knowledge
was cleared. Before protected work resumes, compare the open holds with what
changed in between.
