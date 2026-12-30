# Consistency overlay (opt-in)

`ncp.consistency` records what a task assumed, notices when that stops being
true, and keeps the task from quietly carrying on.

> **Bare NCP callers bypass all of this.** Only calls made through
> `ncp.consistency.Consistency` or `AsyncConsistency` see contracts, holds and
> quarantine. `ncp.api`, the `ncp` CLI, the MCP server, hooks and direct store
> access behave exactly as before: they read and write without checking
> anything here, and they still see quarantined items. Changes they make are
> found later, by polling. See [the latency window](contracts.md#the-latency-window).

The NCP store stays authoritative. The overlay keeps its own state in a
separate SQLite file, the *sidecar*, whose path you choose. It stores ids,
revisions and decisions, never a copy of a source chunk.

```python
import time
from ncp.consistency import Assumption, Comparison, Consistency, Scope, StaticDirectory
from ncp.principals import Principal
from ncp.stores.sqlite import SQLiteStore

directory = StaticDirectory()
directory.grant("team", Principal("alice", "alice", frozenset({"orders"}), frozenset()))

guarded = Consistency.open(
    "consistency.db", store=SQLiteStore("ncp.db"), directory=directory,
    scope=Scope("team", "orders", "alice"),
)
contract = guarded.register(
    "resize-consumers",
    [Assumption("partitions", "sub_topic_config", Comparison.equals("partitions", 250))],
    expiry=time.time() + 3600,
)
check = guarded.validate(contract.contract_id, contract.revision)
if not check.valid:
    print([reason.to_dict() for reason in check.reasons])
```

A `VALID` result is a reading, not a permission or a lock
(`authorizes_write` is always `False`). Before a consequential write, pass
`check.observed_revisions` to the target's own revision check.

To see everything at once on synthetic data, with a throwaway NCP store:

```bash
python -m ncp.consistency demo --temporary-store --format json
python -m ncp.consistency maintain --dry-run --state ./demo.db
```

## Stores

`Consistency` works with `SQLiteStore` and `PgvectorStore`. `AsyncConsistency`
has the same methods, awaitable, and works with those two and with
`AsyncPgvectorStore`:

```python
guarded = await AsyncConsistency.open(path, store=store, directory=directory, scope=scope)
check = await guarded.validate(contract_id, revision)
```

On pgvector, sending warnings needs Redis, as all NCP whispers do. The baseline
ontology does not accept `AsyncPgvectorStore`, so ontology subscriptions there
are logged as unavailable.

## Topics

- [Contracts and impacts](contracts.md): states, transitions, holds, latency.
- [Warnings and quarantine](warnings-and-quarantine.md): recipients, delivery, holding items back.
- [Knowledge branches](branches.md): competing explanations, review, promotion.
- [Maintenance](maintenance.md): polling, retries, running and stopping a worker.
- [Following changes](../integration/changes.md): an opt-in feed of the tasks to check again.

## The sidecar

- One regular file, mode `0600`, owned by the current user. Anything looser,
  or a symlink, is refused.
- One host. SQLite locking is not reliable on network file systems.
- Every row is keyed by principal scope and pipeline.
- Writes are explicit transactions with bounded lock retries; when the bound
  is reached you get `StateBusy`, never a partial write.
- Migrations are versioned and checksummed. A file from a newer version, or
  with an edited migration, is refused.
- `Sidecar.backup(path)` copies a consistent snapshot. `Sidecar.restore(backup,
  path)` never overwrites a file, and needs a file system with hard links.
- A sidecar and the `-journal` next to it belong together. Before you restore, or put
  another file in place, move both away, and keep them. Restore straight into place
  rather than moving the copy there: a journal left behind would undo it unnoticed.
- A restored copy lacks the holds placed after the backup, so it is marked:
  contracts are not `VALID` and protected reads pause until a reviewer has
  reviewed it with `ncp knowledge reopen`, which also polls every source. See
  [Recovering a sidecar](../integration/README.md#recovering-a-sidecar). A `restore`
  that was killed can leave a `.restore-*.tmp` file: delete it, never open it.
- A sidecar can be enrolled with a *witness* that notices older copies. From then on it
  can be written only together with it: `Consistency` finds a witness in the store
  by itself; one in a file has to be passed as `witness=`. A bare `Sidecar` needs
  `Sidecar(path, witness=...)`, and the commands `pause` and `resume` need
  `--project`. Without it a write is refused and nothing changes. The same goes for a
  copy from before the enrolment, if it was bound to its project: a write looks for
  the record of that project first.
- A `backup` of an enrolled sidecar is a plain copy and does not touch the witness.
  Restoring it always needs a review, even if nothing was written since. Evidence
  from before the end of the review does not revalidate a contract and does
  not release a hold.
- `Consistency.validate`, `search` and `read` do not compare the sidecar with its
  witness; writes and [guards](../integration/README.md) do. Decide through a guard.

## Access

A call runs as one principal in one pipeline. The principal is looked up again
on every operation, so a revocation applies to the next call. Reads combine
the principal's access filter with its visible pipelines. A chunk, contract or
item you may not see is reported the same way as one that does not exist.

The caller chooses the `Scope`; the overlay does not authenticate it. Build it
from an identity you have already verified, such as NCP's `[principals]`.
Anyone who can open the sidecar file directly can read all of it.

## Known limits

- Bare NCP callers bypass the overlay (see above).
- A `VALID` result is not a lock. NCP writes have no compare-and-set, so there
  is a gap between any check and the write that follows it.
- Two versions of a chunk, or a chunk whose content was copied under another
  id, are related only if NCP recorded the link (`superseded_by`, an alias,
  `raw_ref`, or an edge).
- A new revision holds a contract even when the assumption still holds.
- A cut-short impact walk makes the whole pipeline `UNKNOWN` until it is
  finished.
- A source removed by NCP's garbage collection makes its contracts `UNKNOWN`.
  The SQLite default keeps 500 working chunks.
- `written_by` is not authenticated by NCP stores. Rules that count or compare
  authors are as reliable as your writers.
- Filtered search may move NCP's retrieval counters for items the wrapper then
  leaves out.
- One host, one file. The audit table only grows. The number of contracts,
  impacts, branches and proposals is not capped, so limit who may write.
- Retiring a contract and registering a new one binds it to current knowledge
  without evidence. Both steps are audited.

Topic pages list limits of their own.

## Switching it off

The overlay adds nothing to NCP's store, configuration or schema, except
chunks you promoted, evidence you wrote and warnings it sent.

1. Pause the workers: `python -m ncp.consistency pause ...`, then stop them.
2. Save what is open: `python -m ncp.consistency export-pending --state team.db > pending.json`.
3. Keep the sidecar file, or a `backup` of it. Do not delete it.
4. Keep the mutations that depend on open holds, held items or unfinished
   merges (all in `pending.json`) paused until an operator has gone through
   them. Going back to bare NCP calls does **not** resolve a hold; it only
   stops showing it.
5. Then switch callers back to `ncp.api`, and revert the pull request if the
   code should go as well.
