# NCP Setup

This guide covers first-run setup for Neural Context Protocol.

## Install

Base package:

```bash
pip install neural-context-protocol
```

If you want the scalable local mode too:

```bash
pip install 'neural-context-protocol[pgvector,redis]'
```

## Choose Your Runtime Mode

NCP supports two setup paths:

| Mode | Best for | Backing services |
|---|---|---|
| SQLite | default local-first setup | local `.ncp/store.db` |
| pgvector + Redis | scalable local lab setup | Postgres/pgvector + Redis |

## Initialize a Project

From your project root:

```bash
ncp init
```

Interactive terminals will prompt for the store mode.

You can also choose explicitly:

```bash
ncp init --store sqlite
ncp init --store pgvector
```

Initialization creates:

- `.ncp/config.toml`
- `CLAUDE.md`

## SQLite Setup

This is the default local-first path.

```bash
ncp init --store sqlite
ncp status
ncp cost
ncp explain
ncp serve --host 127.0.0.1 --port 4242 --cwd /path/to/project
```

Expected behavior:

- store path resolves to `.ncp/store.db`
- no external services are required
- MCP is available at `http://127.0.0.1:4242/mcp`

### Retention, deletion and backup

```bash
ncp vacuum --older-than 30d --dry-run        # count aged rows in append-only tables
ncp vacuum --older-than 30d --yes            # delete them (30d, 12h, 45m, 90s)
ncp forget --chunk <chunk_id> --dry-run      # list what would be deleted
ncp forget --agent <written_by> --pipeline <id> --yes
```

Both commands preview unless you pass `--yes` or confirm at the prompt on a
terminal, and accept `--json`. `forget` selectors (`--chunk` repeatable, `--agent`,
`--pipeline`) combine as AND; at least one is required. It permanently removes the
chunks, their `raw_ref` backups, edges and turn links and leaves a tombstone so the
`chunk_id` cannot be written again. `--pipeline` skips `scope='global'` chunks;
`user_verified` chunks are deleted when selected. Supported on SQLite and sync
pgvector. Stored turn records expire on their own TTL, and SQLite does not scrub
freed pages, so run `sqlite3 .ncp/store.db "VACUUM"` while the server is stopped if the
file itself must not retain deleted text.

The SQLite store runs in WAL mode, so copying `.ncp/store.db` alone while
`ncp serve` is running can lose recent writes held in `store.db-wal`. Take a backup
with `sqlite3 .ncp/store.db ".backup backup.db"`, or stop the server first.

## pgvector + Redis Setup

This is the scalable local path.

### 1. Initialize

```bash
ncp init --store pgvector
```

### 2. Bring up local infra

Use the installed compose-backed helper:

```bash
podman machine start podman-machine-default || true
NCP_CONTAINER_ENGINE=podman ncp infra up
```

This starts:

- Postgres/pgvector
- Redis

Equivalent local compose stack:

- [compose.yaml](../compose.yaml)
- [scripts/infra_up.sh](../scripts/infra_up.sh) and [scripts/infra_down.sh](../scripts/infra_down.sh), the lower-level repo scripts used by `ncp infra up/down`

### 3. Apply pgvector schema migrations

```bash
ncp migrate apply --cwd /path/to/project
```

A store that is opened checks its schema with one query. If tables, columns or
indexes are missing, it creates them under a lock that `ncp migrate` takes too. It
gives up after about 60 seconds if another session keeps a table locked, for example
in a transaction that was left open, and says so. What it has done by then stays: end
that session and open the store again. An index on a large table can take longer than
that to build; other processes that start meanwhile fail with the same error, so apply
migrations and open the store once before you start the others. The check does not
replace the migrations: it finds what is missing, not columns with an older type.

### 4. Verify the scalable path

```bash
ncp status --cwd /path/to/project
ncp cost --cwd /path/to/project
ncp explain --cwd /path/to/project
```

### 5. Start MCP

```bash
ncp serve --host 127.0.0.1 --port 4242 --cwd /path/to/project
```

### 6. Optional live integration verification

```bash
NCP_CONTAINER_ENGINE=podman ./scripts/test_pgvector_integration.sh
```

This validates:

- durable pgvector behavior
- reporting parity
- Redis-backed coordination

## Start the MCP Server

NCP’s public transport is HTTP/SSE MCP:

```bash
ncp serve --host 127.0.0.1 --port 4242 --cwd /path/to/project
```

Endpoints:

- `GET /healthz`
- `GET /sse`
- `POST /mcp`

Preferred host endpoint:

- `http://127.0.0.1:4242/mcp`

By default the server requires no token on loopback (`127.0.0.1`/`localhost`/`::1`). Set `[server].auth_token` in `.ncp/config.toml` (generated automatically by `ncp init`), the `NCP_AUTH_TOKEN` env var, or `--auth-token` on `ncp serve` to require an `Authorization: Bearer <token>` header on `/mcp` and `/sse`. Never bind `ncp serve` to a non-loopback host without one of these set.

## Common Validation Commands

```bash
ncp status --cwd /path/to/project
ncp cost --cwd /path/to/project
ncp explain --cwd /path/to/project
ncp dogfood --cwd /path/to/project
ncp dogfood --loop decision --cwd /path/to/project
```

What they tell you:

- `status` — store/activity rollups
- `cost` — token and USD rollups
- `explain` — human-readable operator summary
- `dogfood` — deterministic MCP proof
- `dogfood --loop decision` — drives the typed decision contract (spec §4h)
  end to end: compile → rule backend → `ncp_record_decision` →
  `ncp_record_outcome` over a fixed workflow, with no provider calls. Reports
  escalate rate and its reason histogram, precedent hit rate, `state_hash`
  stability, and a type-error rate that must stay at 0. Use it to retune
  `[decisions].escalate_min_confidence` against a real workload rather than
  guessing at the constant.

## Decision Contract Settings

`[decisions]` is optional and additive — every existing project keeps working
without it. Two defaults are deliberately off:

```toml
[decisions]
enabled = true                     # typed path; legacy record_decision always works
escalate_min_confidence = 0.55
precedent_min_confidence = 0.60    # reachable: see the note below
surface_joint_confidence = false   # adding a pidgin line changes every injected turn
dual_write_chunks = false          # mirroring writes into the pool get_context reads
strict_registered_schemas = false
max_evidence = 12
```

Turning on `dual_write_chunks` mirrors each decision into a `reasoning_trace`
chunk so legacy retrieval surfaces it — at the cost of changing retrieval
ranking and token budgets for pipelines that were tuned without it. Turning on
`surface_joint_confidence` adds one telemetry line to the assembled pidgin.
Both are worth enabling deliberately, after you have looked at the numbers, not
by default.

Register your own schemas in `.ncp/decision_schemas.json`:

```json
{"team.route": {"choice_type": "enum", "options": ["fast", "thorough"]}}
```

or inline under `[decision_schemas]` in `.ncp/config.toml`, which overlays the
file. Unregistered schema ids still record; compile flags them with the
`open_schema` escalate reason instead of rejecting them.

## Multi-Tool Sharing

Each coding tool connects to the same NCP server:

```text
Claude / Codex / OpenCode / Copilot / any Agent Plugins client / other MCP host
  -> ncp serve (HTTP/SSE)
  -> shared NCP runtime
  -> SQLite or pgvector + Redis
```

The shared memory is in the runtime/store, not in the client process.

### Example: Java Repo Triage Loop

One practical pattern:

1. `analyzer` inspects `PaymentProcessor.java`, runs the failing test, and writes a compact root-cause chunk.
2. `fixer` retrieves that chunk from NCP, opens the file fresh, applies the fix, and writes the result.
3. `reviewer` receives a bounded whisper with the changed file list and can send back `dissent` or `share` without forcing transcript replay.

That is the point of the runtime. Shared working memory stays bounded even when the codebase is large and the pipeline runs for many turns.

## Tool-Specific Setup Examples

### Claude Code

1. Initialize with `ncp init`. If `claude` is installed and the command is
   running interactively, setup asks whether to add the Claude NCP hook files.
2. Register the MCP server — either install the packaged plugin:

```
/plugin marketplace add kulkarni2u/neural-context-protocol
/plugin install ncp@neural-context-protocol
```

   or copy the example config by hand:

```bash
cp examples/06_claude_code/mcp_servers.json .mcp.json
```

3. Start the server:

```bash
ncp serve --host 127.0.0.1 --port 4242 --cwd /path/to/project
```

Expected tool surface:

- `ncp_get_context`
- `ncp_write_memory`
- `ncp_emit_whisper`
- `ncp_post_turn`
- `ncp_fetch`

### Codex CLI

1. Initialize with `ncp init`. If `codex` is installed and the command is
   running interactively, setup asks whether to add `.codex/hooks.json`,
   `.codex/hooks/ncp-session-start.sh`, and the `AGENTS.md` turn contract.
2. Copy the MCP example from `examples/07_codex_cli/`
3. Start the server:

```bash
ncp serve --host 127.0.0.1 --port 4242 --cwd /path/to/project
```

Recommended loop:

1. call `ncp_get_context`
2. run the provider turn
3. persist durable memory with `ncp_write_memory`
4. call `ncp_post_turn` with consumed `pending_whisper_ids`
5. use `ncp_fetch` only for bounded retrieval

### OpenCode

1. Initialize with `ncp init`. If `opencode` is installed and the command is
   running interactively, setup asks whether to add `opencode.json`,
   `.opencode/plugins/ncp.js`, and the `AGENTS.md` turn contract.
2. Start the server:

```bash
ncp serve --host 127.0.0.1 --port 4242 --cwd /path/to/project
```

OpenCode loads the project plugin through `opencode.json`; the plugin injects
the NCP turn/subagent contract via `experimental.chat.system.transform`.

### GitHub Copilot

1. Copy the MCP config and turn contract from `examples/11_copilot/`:

```bash
mkdir -p .vscode .github
cp examples/11_copilot/mcp.json               .vscode/mcp.json
cp examples/11_copilot/copilot-instructions.md .github/copilot-instructions.md
```

2. Start the server:

```bash
ncp serve --host 127.0.0.1 --port 4242 --cwd /path/to/project
```

Copilot Chat (VS Code agent mode) picks up `.vscode/mcp.json` and
`.github/copilot-instructions.md` automatically — there is no hook/autostart
mechanism, so the bus must already be running before you open a chat.

### Portable Agent Plugin (any compliant client)

`agent-plugin/` packages NCP to the vendor-neutral
[Agent Plugins 1.0.0](https://agent-plugins.org) standard (`plugin.json` +
`mcp.json` + `skills/`) instead of a client-specific format. Load the
directory with whatever mechanism your client uses for Agent Plugins; it
registers the same `streamable-http` endpoint
(`http://127.0.0.1:4242/mcp`) as every other integration above. It has no
lifecycle hook, so `ncp init` + `ncp serve` must already be done/running.
See [`agent-plugin/README.md`](../agent-plugin/README.md) for the full
setup and a list of known gaps (no stdio transport, no autostart, no
portable auth-header mechanism).

## Optional Whisper Handoff Loop

NCP can also drive a bounded partner/reviewer loop over its whisper queue:

```bash
ncp emit --cwd /path/to/project --from-agent codex --to claude --type share --pipeline-id pipe_demo --payload "slice=pgvector files=ncp/stores/pgvector.py ask=implement_and_handoff"
ncp handoff claude --cwd /path/to/project --pipeline-id pipe_demo --emit-to opencode
ncp handoff opencode --cwd /path/to/project --pipeline-id pipe_demo --emit-to claude
```

Notes:

- queue reads are non-destructive until the provider run succeeds
- the same loop works on SQLite and on pgvector + Redis
- the value is bounded task handoff, not orchestrator lock-in

## Release Preflight

```bash
bash scripts/release_preflight.sh
```
