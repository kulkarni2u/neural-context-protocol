# Consistency overlay (opt-in)

`ncp.consistency` records what a task assumed, notices when that stops being
true, and keeps the task from quietly carrying on.

> **Bare NCP callers bypass all of this.** Only calls made through
> `ncp.consistency.Consistency` see contracts, holds and quarantine. `ncp.api`, the `ncp`
> CLI, the MCP server, hooks and direct store access behave exactly as before:
> they read and write without checking anything here. Changes they make are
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

## Topics

- [Contracts and impacts](contracts.md): states, transitions, holds, latency.
- [Warnings and quarantine](warnings-and-quarantine.md): recipients, delivery, holding items back.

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
  path)` never overwrites a file; poll afterwards, because sources may have
  moved since the backup.

## Access

A call runs as one principal in one pipeline. The principal is looked up again
on every operation, so a revocation applies to the next call. Reads combine
the principal's access filter with its visible pipelines. A chunk, contract or
item you may not see is reported the same way as one that does not exist.
