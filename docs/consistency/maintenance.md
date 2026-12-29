# Maintenance

Nothing runs in the background by itself. Importing `ncp.consistency` or
opening a sidecar starts no thread, timer or process, and
`test_consistency_maintenance.py` checks that in a fresh interpreter. A worker
exists only if you start one, and every entry point defaults to a dry run.

## What a pass does

1. Finishes impact walks that were cut short.
2. Compares watched sources with the store and ingests what changed.
3. If [changes are recorded](../integration/changes.md): reports contracts that have run
   out or are about to, and drops old events.
4. Marks expired subscriptions.
5. Delivers and retries queued warnings.
6. Recommends revalidation for contracts with open holds.
7. Recommends consolidation for watched sources with identical content.

It never promotes a branch, clears a hold, changes a quarantine, calls a model or
deletes anything but old events of that feed. Unfinished merges only show up in the backlog.

```python
report = guarded.run_once()               # dry run: reads only
report = guarded.run_once(dry_run=False)  # one real pass
```

## Lease, position and budgets

- One pass at a time per scope and pipeline. The lease is taken for a pass,
  renewed while it runs and released after it. Every sidecar write checks the
  lease inside its own transaction, so a worker that lost it commits nothing.
- After a crash, others can take over when the lease expires (60 s by
  default). The clock is the host's: a large jump can expire a lease early,
  which costs a repeated unit, not a wrong one.
- The position is saved after each unit. A pass that is killed or runs out of
  budget continues there. Repeating a unit has no second effect; a warning can
  be sent again under the same id.
- Limits per pass: 500 rows, 50 warnings, 30 seconds. A single store call is
  not interrupted.
- The principal is checked before every unit. Once revoked, the pass stops and
  the queue stays as it is for a principal who may process it.

`status` is one of `completed`, `budget_exhausted`, `stopped`, `paused`,
`lease_unavailable`, `lease_lost`, `error`, or `planned` for a dry run.

## From the command line

Every command prints JSON.

```bash
python -m ncp.consistency demo --temporary-store --format json    # writes ./demo.db
python -m ncp.consistency maintain --dry-run --state ./demo.db
```

The dry run opens only the sidecar, read-only, so sources are counted as
`sources_unchecked`. To compare them with the store without changing
anything, call `run_once()` from Python.

A real pass takes the store and the `[principals]` from an NCP project:

```bash
python -m ncp.consistency maintain --apply --state team.db --project . \
    --scope team --pipeline orders --principal ops \
    --access-policy access.toml --every 30
```

- Every recipient must be a configured principal, or their warnings are
  suppressed. The config is read again when it changes, so removing a
  principal takes effect at the next unit.
- `[principals]` has no access filters, so `--apply` asks for them: either
  `--access-policy FILE` or, if nobody has a filter, `--no-access-filters`. The
  latter is refused if someone registered or subscribed under a filter.
- The policy file has one table for **every** principal, with the fields of
  NCP's `AccessPolicy`; an empty table means no filter. If it is missing,
  incomplete or invalid, nothing runs, and a running worker stops with its
  queue intact.

  ```toml
  [ops]

  [bob]
  min_trust = 0.5
  allowed_src = ["tool_result", "user_verified"]
  ```

- Use the same file from Python, so both decide alike:
  `directory=ConfigDirectory(".", "team", "access.toml")`.
- Use the project whose store the contracts were registered against. In any
  other store the sources look missing, and everything gets held.

## Operating the worker

`ops` is the worker's principal; the commands below need only the file, which
only its owner can open.

| To | Do |
|---|---|
| Start, or restart after an upgrade or crash | `docs/consistency/restart_worker.sh team.db . team orders ops access.toml 30` (`none` instead of a file: no filters) |
| Stop one worker | `docs/consistency/restart_worker.sh --stop team.db`, or send SIGTERM. It finishes its unit and releases the lease |
| Stop all workers of a pipeline, on any process | `python -m ncp.consistency pause --state team.db --scope team --pipeline orders --reason "..."` |
| Let them go on from the saved position | `python -m ncp.consistency resume --state team.db --scope team --pipeline orders --reason "..."` |
| See lease, position and backlog | `python -m ncp.consistency status --state team.db` |
| Back up, or restore to a path that is free (move the old file and its `-journal` away together) | `python -m ncp.consistency backup --state team.db --to copy.db`, `... restore --from copy.db --to new.db` |

`pause` and `resume` also need `--project .` once the sidecar is
[enrolled with a witness](../integration/README.md#recovering-a-sidecar). A restored copy
stays closed for protected reads until `ncp knowledge reopen`.

`pause` lasts across restarts until `resume`. Holds and quarantines stay in
force while paused; only new detection, delivery and advice stop.

After `kill -9`, just start it again. For up to a minute it may report
`lease_unavailable`, until the dead worker's lease expires.

In Python, `guarded.worker(interval, lease, stop_token, dry_run=False)` blocks
the calling thread; run it in one you own and set the `threading.Event` to
stop. With `AsyncConsistency`, cancelling the task also stops it cleanly.

To react sooner than the interval, use a doorbell and keep the polling:

```python
with ncp.api.subscribe(agent_id="ops", pipeline_id="orders") as doorbell:
    while not stop.is_set():
        doorbell.poll(30)          # returns early on a new whisper, else after 30 s
        guarded.run_once(dry_run=False)
```
