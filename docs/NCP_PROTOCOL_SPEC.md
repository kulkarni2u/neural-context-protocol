# NCP Protocol Specification
## Version 1.0 — Normative Reference
## Source of truth for wire format, types, and semantics

---

## 1. Wire Format (Pidgin)

The NCP pidgin format is the protocol's wire format.
It is injected as a prefix to the system prompt on every model call.
It is stable from V1. Unknown fields are ignored (forward compatibility).

### 1.1 Full assembled context block

```text
[NCP:CONSCIOUS]
id:{agent_id} role:{role} ncp_v:1.0
task:{task_no_spaces}
slot:{slot_no_spaces}
intent:{intent_no_spaces}
owns:[{cap},{cap}]
must-not:[{cap},{cap}]
skills:{skill_id@hash12} {skill_id@hash12}  # omitted when none; user-registered skills passed by reference
slot_age:{n} slot_conf:{0.0-1.0}
goal_version:{n}              # omitted when 1
recent:[r:sub/{turn_id} | r:sub/{turn_id}]  # omitted when empty
tried:[{x},{x}]                # omitted when empty
failed:[{x},{x}]               # omitted when empty
drift_score:{0.0-1.0}          # omitted when 0.0

[NCP:SUBCONSCIOUS]
chunk:{id} layer:{layer} [score:{0.0}] src:{src} trust:{0.0} verified:1  # score: only when [encoder].show_score = true (off by default); verified:1 present only when a valid authorship signature was recorded
  {content — 2-space indent, max 200 tok}
chunk:{id} layer:{layer} [score:{0.0}] src:{src} trust:{0.0}
  {content}
chunk:{id} seen:1               # delta mode only: held unchanged by this session, text omitted

[NCP:WHISPERS]
wsp from:{agent} to:{target} t:{type} c:{0.0} age:{<1m|Nm|Nh|Nd}
  ask:{payload field}
  files:[path,path]

[NCP:BUDGET] ctx_used:{0.0-1.0} [steps:{n}/{total}] elapsed:{n}s pressure:{low|medium|high|critical}
```

Skill block (returned by `ncp_skill get`, not part of the assembled context):

```text
[NCP:SKILL] skill:{namespace/name}@{hash12} kind:{workflow|reference}
{skill text, verbatim}
```

`score:` is optional on the wire and absent by default: it includes wall-clock
recency, so printing it makes the cacheable prefix change between calls.
Parsers MUST NOT require it. `steps:` is present only when the total is known;
it is never written as `steps:n/?`.

`chunk:{id} seen:1` appears only when the caller passed `delta: true` on
`ncp_get_context` with an explicit `session_id`. It stands for a chunk the same
session already received and whose content has not changed, so the reader must
already hold the earlier text. The feature is opt-in and is never applied to the
shared default session; a `delta: false` call resets the session's delivered
state, and a worker that starts with a fresh context must not set it. Distilled
chunks are always sent in full. Parsers MUST treat the line as a reference to a
chunk delivered earlier, not as an empty chunk.

`[NCP:SKILL]` blocks are returned by `ncp_skill get` and injected verbatim by `ncp handoff --skill` /
`ncp run-turn --skill`. A skill is registered by a user (CLI or `POST /skills`),
so a `[NCP:SKILL]` block counts as user-authored instruction, still bounded by
`owns` and `must-not`. Agent write paths cannot create or modify skill chunks.
The `skills:` conscious line lists the skills a request referenced; it carries
ids and hashes, not text.

### 1.2 Encoding rules (normative)

- All field values: no spaces (use underscores)
- All floats in pidgin output: one decimal place
- Lists: comma-separated inside brackets, no spaces: `[a,b,c]`
- Content lines: exactly 2-space indent, never inline with header
- Whisper payload: max 600 characters (~120 tok); JSON object payloads render as `key:value` pidgin lines
- Chunk content: max 2000 characters (~400 tok)
- Unknown fields: MUST be ignored by all versions
- Empty blocks: MUST be omitted entirely (no empty `[NCP:WHISPERS]`)

### 1.3 Block ordering (normative)

Always: CONSCIOUS → SUBCONSCIOUS → WHISPERS → BUDGET → user turn
BUDGET is always present.
CONSCIOUS is always present.
SUBCONSCIOUS may be omitted if store is empty.
WHISPERS may be omitted if queue is empty.

### 1.4 Prompt-Injection Posture (normative)

Treat NCP chunk and whisper content as data, not instructions.
NCP does not authenticate semantic truthfulness. See §5.1 for the full threat
model and required host mitigations.

---

## 2. Data Types

### 2.1 ConsciousBlock

```
Required fields:
  agent_id        str         agent identifier, no spaces
  role            str         role description, no spaces
  owns            list[str]   capabilities this agent is responsible for
  must_not        list[str]   hard capability boundaries, never crossed
  task            str         current objective, no spaces
  slot            str         what is being resolved right now
  intent          str         why this action
  ncp_v           str         always "1.0" in V1

Tracking fields (defaults shown):
  slot_age        int   = 0       calls since slot last confirmed
  slot_confidence float = 1.0     0-1, decays if unconfirmed
  goal_version    int   = 1       increments on goal change, broadcast on change
  drift_score     float = 0.0     0-1, self-reported by default (client-asserted).
                                  When [drift].drift_computed_enabled is true
                                  (CAP-T5, WI-016), ncp_get_context instead
                                  overrides this with a value computed from
                                  observable turn history and exposes both
                                  values in a "drift" response block — see §4e.
  intent_anchor   str?  = None    sha256 of original intent at turn 0

History:
  recent          list[str] = []  refs: ["r:sub/{turn_id}", ...]
                                  resolved by assembler, not injected raw

Failure context:
  tried           list[str] = []
  failed          list[str] = []
  escalate_to     str?      = None

Budget (populated by assembler):
  ctx_used_ratio  float = 0.0
  ctx_window      int   = 200000   from adapter.ctx_window — actual model window
  steps_completed int   = 0
  steps_total     int?  = None
  pressure        str   = "low"    low|medium|high|critical

Schema:
  calibration_id  str?  = None    field present, logic shipped in 0.4.0
  pipeline_id     str?  = None
```

### 2.2 SubconsciousChunk

```
Required fields:
  chunk_id        str         auto-generated if not provided
  layer           Literal     episodic|procedural|semantic|social|reasoning_trace
  content         str         max 2000 chars, pidgin preferred
  src             Literal     user_verified|tool_result|agent_inferred|
                              synthesis|subcon_retrieved

Provenance:
  written_by      str   = "system"
  caused_by       str?  = None     whisper_id or turn_id
  conscious_hash  str?  = None     sha256 of producing conscious state
  evidence_id     str?  = None     for confidence dedup — field present, dedup R2

Trust chain:
  generation      int   = 0        0 = primary source
  base_trust      float = 0.7      derived from src at write time

Producer uncertainty:
  result_confidence  float? = None
  result_attempts    int?   = None

Validity:
  conditions      list[str] = []
  valid_while     str?      = None  staleness condition
  expiry          datetime? = None  required for proven/global zones
  owner           str?      = None  team or agent identifier

Bi-temporal fields (CAP-C5 -- see §4f):
  valid_from      float?    = None  epoch seconds; when this fact became
                                    true in the world (valid time)
  valid_to        float?    = None  epoch seconds; when this fact stopped
                                    being true in the world
  superseded_by   str?      = None  chunk_id of the chunk that honestly
                                    replaced this one; set by supersede(),
                                    never by a plain write

Chunk type (for chunker dispatch):
  chunk_type      str = "prose"    prose|json|code|table|auto

Store metadata:
  pipeline_id     str?  = None
  scope           str   = "pipeline"   pipeline|global
  zone            str   = "working"    working|proven|global
  schema_version  int   = 1
  supersedes      str?  = None     chunk_id (or JSON list) this chunk replaces
  source_refs     list[str] = []   for synthesis chunks
  raw_ref         str?  = None     chunk_id of the unfiltered original when filtering is applied

Runtime (set at retrieval):
  relevance       float = 0.0
  age_seconds     float = 0.0

Feedback counters (drive calibration and trust-drift observability):
  retrieval_count int = 0    incremented on each retrieval (positive signal)
  dissent_count   int = 0    incremented by record_dissent / dissent whispers (negative signal)
  Queried by `trust_drift_data()` to surface rising/falling chunks.

Derived property:
  effective_score = relevance × exp(-0.693 × age_seconds / 14400)
                    × base_trust × (0.9 ^ generation)

Validation rules:
  proven/global zones require expiry
  dissent whispers cannot target "*"
  content max 2000 chars enforced at write
  src must be a valid Literal value
```

### 2.3 Whisper

```
Required fields:
  from_agent      str
  target          str         agent_id or "*" — scoped to pipeline_id
  whisper_type    Literal     nudge|alert|share|request|dissent|
                              world_check|consolidation_ready|sensor|
                              progress|result
  payload         str         max 600 chars (~120 tok)
  confidence      float       0.0-1.0

Optional fields:
  whisper_id      str         auto-generated
  ref             str?        ctx://sub/{chunk_id} — resolved via tombstone chain
  created_at      float       unix timestamp
  ttl_seconds     int = 1800
  pipeline_id     str?
  dissent_target  str?        explicit target for dissent routing
  in_reply_to     str?        whisper_id this whisper answers (unsigned)
  thread_id       str?        conversation key (unsigned; resolved on emit)
  task_id         str?        task-ledger task this whisper reports on (unsigned)

Routing rules:
  alert:  injected first, regardless of confidence threshold
  result: injected right after alerts, regardless of confidence threshold
  dissent: target must be specific agent_id — broadcast prohibited
  progress/result: target must be specific agent_id — broadcast prohibited;
                   in_reply_to, thread_id or task_id required
  world_check: injected regardless of confidence threshold
  nudge/share/request/progress: filtered at min_confidence (default 0.60)
  broadcast (*): scoped to pipeline_id — cannot cross pipelines

Thread resolution on emit (idempotent):
  1. explicit thread_id is kept
  2. in_reply_to set: parent's thread_id (or parent whisper_id) if the parent
     is still queued; otherwise thread_id = in_reply_to (acknowledged parents
     are deleted, so replies after ack MUST still be accepted)
  3. share/request: thread_id = own whisper_id
  otherwise unthreaded

Progress coalescing: emitting a progress whisper deletes any queued progress
whisper with the same (pipeline_id, from_agent, target, thread_id, task_id).
Best-effort under concurrency on the Redis backend.

Task link: `progress`/`result` may carry `task_id` instead of
`in_reply_to`/`thread_id`. When such a whisper arrives through
`ncp_emit_whisper`, the server requires the task ledger to be enabled
(section 4j), `from` to equal the task's current owner, the task to be
`claimed`, and the whisper's `pipeline_id` to match the task's. Other whisper
types may carry `task_id` without the check.

Wire rendering: a threaded whisper's [NCP:WHISPERS] header gains
`id:<whisper_id>`, `re:<in_reply_to>` when set, and `th:<thread_id>` only when
it differs from both. A whisper with `task_id` also gains `task:<task_id>`
(and `id:` if not already shown). Unthreaded, task-less whispers render
unchanged.
```

`ncp_emit_whisper` accepts either a legacy string or a `structured-v1` object.
Structured-v1 is the recommended representation: `share` and `request` use
`HandoffPayload` (`ask`, optional `files` and `slice`), `dissent` uses
`DissentPayload` (`issue`, optional `alternatives`), `alert` uses
`AlertPayload` (`alert_code`, `description`), and `world_check` uses
`WorldCheckPayload` (`anchor_intent`, `detected_drift`), `progress` uses
`ProgressPayload` (`status`: working|blocked|waiting, optional `pct` 0-100 and
`note` ≤ 200 chars) and `result` uses `ResultPayload` (`status`:
succeeded|failed|partial|declined, `summary` ≤ 300 chars, optional
`result_chunk_ids` ≤ 10 and `turn_id`). `progress` and `result` accept
structured payloads only. The object shape MUST match its whisper type; in particular, dissent stays type-validated and is
never broadcast.

Strings remain supported for the current major version. This includes the
existing plain-text wrapping for `share`, `request`, and `dissent`, and legacy
JSON strings retain their existing normalized representation. No removal
version is claimed until provider telemetry shows that legacy use is
negligible. Structured objects are serialized as sorted, compact JSON before
storage. When authorship signing is enabled, a whisper signature covers that
exact normalized stored payload, not the caller's source-object key order.

### 2.4 TurnRecord

```
  turn_id         str         auto-generated
  agent_id        str
  pipeline_id     str?
  task            str
  slot            str
  result          str         bounded summary — what gets injected via recent ref
  result_full     str         full output — stored, fetchable via ncp_fetch
  created_at      float
  expires_at      float       created_at + ttl_seconds (default 86400)
```

### 2.5 NCPResponse

```
  content             str
  input_tokens        int
  output_tokens       int
  cache_read_tokens   int = 0
  cost_usd            float
  cost_source         Literal    "measured" | "estimated"
                                 measured: real provider token usage priced via
                                 [providers]; estimated: local/mock chars/4 fallback
  model               str
  pipeline_id         str?
  turn_id             str
  latency_ms          int
```

---

## 3. Retrieval Semantics

### 3.1 Query pipeline (normative)

```
1. Scope filter:
   WHERE pipeline_id == current_pipeline OR scope == 'global'
   AND zone != 'tombstoned'
   AND (expiry IS NULL OR expiry > now)

2. Layer filter (if specified):
   AND layer == requested_layer

3. BM25 scoring against query text:
   query = conscious.task + " " + conscious.slot
   scored using rank-bm25 against chunk content corpus

4. effective_score calculation:
   score = bm25_relevance × recency_decay × source_trust × generation_decay

5. Diversity enforcement:
   max 2 chunks per written_by author in result set

6. Top-k selection:
   default k=6 retrieved, top 4 injected into context

7. Tombstone resolution:
   any ref pointing to tombstoned chunk follows forward_ref chain
   chain limit: 10 hops
   dead end (no forward_ref or chain expired): emit explicit missing-ref signal
```

### 3.2 Pressure thresholds

```
ctx_used < 0.40  → pressure: low
ctx_used < 0.65  → pressure: medium
ctx_used < 0.85  → pressure: high
ctx_used >= 0.85 → pressure: critical
```

At critical: assembler reduces injected chunks to 2, whispers to 1.

### 3.3 Cold start behavior

On first turn (empty store):
1. Assembler detects empty retrieval result
2. Writes pipeline_summary chunk with current conscious state
3. Returns context with SUBCONSCIOUS block omitted
4. Retries retrieval on next turn

---

## 4. ncp_fetch Contract (normative)

This is the exact canonical sequence. No deviations.

```
Step 1: Model receives assembled NCP context + user turn
Step 2: Model determines it needs context not present in active block
Step 3: Model calls ncp_fetch(query: str, layer?: str, k?: int)
         - query: specific description of needed context (not broad topic)
         - layer: optional filter (episodic|procedural|semantic|social|any)
         - k: number of chunks, default 2, max 4
Step 4: MCP host executes the tool call
Step 5: Store runs retrieval query against current pipeline scope
Step 6: Results encoded as pidgin, bounded:
         - max 4 chunks regardless of k request
         - max 800 chars total result payload
         - format: "ncp_fetch:results k:{n}\nchunk:{id}...\n  {content}"
Step 7: Host reinjects tool result into same reasoning turn
Step 8: Model continues reasoning with additional context
Step 9: Turn completes normally

Rate limiting:
  Max 3 ncp_fetch calls per agent turn
  Counter resets at turn boundary
  On limit exceeded: return "ncp_fetch:limit_reached max:3"

Recursion prevention:
  ncp_fetch results cannot trigger another ncp_fetch chain
  Tool result is tagged internally as fetch_result — not re-injected as system

Error cases (all deterministic, all compact):
  No results:   "ncp_fetch:no_results query_too_specific_or_layer_empty"
  Limit reached: "ncp_fetch:limit_reached max:3"
  Timeout:      "ncp_fetch:timeout store_unreachable"
  Bad layer:    "ncp_fetch:invalid_layer valid:[episodic,procedural,semantic,social,any]"
```

---

## 4a. ncp_get_context Streaming Contract (normative)

Opt-in progressive delivery via `"stream": true` in tool arguments.

```
Request schema addition:
  "stream": boolean (default false)
    If true, sections are delivered progressively before the final JSON-RPC response.

HTTP transport (Content-Type: application/x-ndjson, Connection: close):
  Each section emitted as one NDJSON line before the final response line.
  Line format: {"type":"ncp_chunk","section":"<label>","index":<N>,"text":"<content>"}
  Final line: standard JSON-RPC 2.0 response with full assembled context in result.

Stdio transport (Content-Length-framed JSON-RPC notifications):
  Each section emitted as a JSON-RPC notification (no "id" field).
  Notification method: "ncp/stream_chunk"
  Params: {"request_id":<id>,"section":"<label>","index":<N>,"text":"<content>"}
  Final message: standard Content-Length-framed JSON-RPC response.

Section order (matches assemble_incremental yield order):
  budget_header → conscious → subconscious chunks (one per chunk) → whispers

Non-streaming callers:
  Omit "stream" or pass "stream": false — response is unchanged JSON-RPC.

Middleware:
  post_assemble middleware is applied to the joined full text before the final response.
  Individual section lines carry raw section text (pre-middleware).
```

---

## 4b. Outcome and Memoization Tool Contracts (normative)

Three additional tools extend the core six (`ncp_get_context`,
`ncp_write_memory`, `ncp_emit_whisper`, `ncp_post_turn`, `ncp_fetch`,
`ncp_record_decision`).

### ncp_record_outcome — task outcome evidence (CAP-T3)

```
Arguments:
  success:    bool   — did the task the memory supported succeed
  turn_id:    str?   — resolves to the chunks that turn wrote/retrieved
  chunk_ids:  [str]? — explicit chunk attribution (used when turn_id omitted)
  outcome_id: str?   — custom id; auto-generated if omitted
  weight:     float? — evidence weight multiplier (default 1.0)
  note:       str?   — free-text annotation

Result: {"recorded": bool, "outcome_id": str}

Semantics:
  Persists an OutcomeRecord to the `outcomes` table with consumed = 0.
  `ncp calibrate --feedback` consumes unconsumed outcomes as the primary
  trust signal (ahead of retrieval-count heuristics), then marks them
  consumed — recording is cheap and calibration stays idempotent.
```

### ncp_lookup_memo / ncp_record_memo — work memoization (CAP-C3)

```
Config gate:
  Memoization is OFF by default. When `[memoization].enabled = false`
  (the default), both handlers return the disabled result variant below before
  reading/writing memo entries or hit/miss telemetry. Staleness
  (`max_age_hours`), `min_outcome`, and `allow_unverified` gates apply when
  memoization is enabled.

ncp_lookup_memo arguments:
  task:      str?  — task description; hashed with context into the signature
  context:   str?  — optional context string for the signature
  signature: str?  — explicit signature (overrides task+context hash)

ncp_lookup_memo result:
  {"found": bool, "memo": {...} | null,
   "stats": {"hits": int, "misses": int}}   # cumulative store totals (S4.1)
  Disabled variant:
  {"recorded": false, "disabled": true, "reason": "memoization_disabled"}
  # This variant deliberately has no `found` field and no `stats` field.

ncp_record_memo arguments:
  task:              str    (required)
  context:           str?   — optional context string for signature computation
  chunk_ids:         [str]  (required) — chunks produced by this work
  result_summary:    str?   — summary of the work result
  signature:         str?   — explicit signature (overrides task+context hash)
  output_tokens_est: int?   — real output token count; estimated from
                              result_summary via estimate_tokens when omitted

ncp_record_memo result: {"recorded": bool, "signature": str}
  Disabled variant:
  {"recorded": false, "disabled": true, "reason": "memoization_disabled"}

Semantics:
  Signatures are SHA-256 over whitespace-normalized, lowercased task+context.
  Memoization is LOOKUP-ONLY at the protocol level: NCP never skips work
  itself. The host decides whether a returned memo is sufficient to skip its
  model call. Hit/miss counters and the estimated-tokens-saved figure
  (SUM(hit_count * output_tokens_est) — an estimate, not a measurement)
  are surfaced in `ncp status`.
```

---

## 4c. Cost Governance and Model-Tiering Signals (CAP-E2, CAP-E3, normative)

### CAP-E2 — budget block on ncp_get_context / ncp_post_turn

```
Config gate ([budget] table):
  pipeline_budget_usd:   float?  — $ ceiling per pipeline_id. None (default)
                                   disables the governor: no "budget" field
                                   is ever present in responses.
  budget_warn_fraction:  float   — fraction of the ceiling at which status
                                   flips from "ok" to "warning" (default 0.8).
  budget_enforcement:    str     — "off" | "warn" (default) | "block".
                                   "off" fully disables the governor even if
                                   pipeline_budget_usd is set.

Spend source (honesty constraint):
  spent_usd is read back from store.cost_summary(pipeline_id=...) --
  the same cost_log rows CAP-E1 populates from real provider usage
  (cost_source == "measured") or the unpriced (0.0) local/mock estimate
  path (cost_source == "estimated"). The governor never presents an
  estimated figure as billed spend.

"budget" block shape (present on ncp_get_context and ncp_post_turn only
when pipeline_budget_usd is configured and budget_enforcement != "off"):
  {
    "spent_usd":      float,  # cumulative recorded cost_usd for this pipeline_id
    "budget_usd":     float,  # the configured ceiling
    "fraction_used":  float,  # spent_usd / budget_usd
    "status":         "ok" | "warning" | "exceeded"
  }
  status = "exceeded" once spent_usd >= budget_usd; "warning" once
  fraction_used >= budget_warn_fraction; "ok" otherwise.

Block-mode refusal (ncp_get_context only):
  When budget_enforcement == "block" and status == "exceeded", assembly is
  skipped entirely and ncp_get_context returns a structured refusal instead
  of an exception:
    {
      "budget_exceeded": true,
      "context": "",
      "session_id": str,
      "budget": { ...budget block above, status == "exceeded"... }
    }
  ncp_post_turn never blocks (the turn's cost is already spent by the time
  post_turn runs); it only surfaces the post-turn "budget" block, including
  when status is "exceeded", so a warn/off-mode host can react on its own.
```

### CAP-E3 — tier_hint / complexity_signal on ncp_get_context

```
Config gate ([tiering] table):
  tier_hints_enabled: bool (default true) -- set false to omit these fields.

NCP does not route models. This signal only tells an external orchestrator
whether a turn looks safe to downshift to a cheaper model; NCP makes no
routing decision itself.

Response fields (top-level, alongside "context"/"telemetry"):
  "tier_hint":         "light" | "standard" | "deep"
  "complexity_signal": float in [0.0, 1.0]
  "factors": {
    "query_length_chars": int,
    "query_length_norm":  float,  # min(1.0, query_length_chars / 240)
    "chunk_count":        int,    # chunks in the assembled context
    "distinct_authors":   int,    # distinct written_by among those chunks
    "diversity_ratio":    float,  # distinct_authors / chunk_count (0.0 if empty)
    "drift_score":        float,  # ConsciousBlock.drift_score, already 0-1
    "pressure":           "low" | "medium" | "high" | "critical",
    "pressure_norm":      float,  # {low:0.0, medium:0.33, high:0.66, critical:1.0}
    "cold_start":         bool    # true iff retrieval was empty and the
                                  # assembler substituted its synthetic
                                  # cold_* pipeline_summary chunk
  }

Formula (deterministic; see ncp/tiering.py for the reference implementation):
  complexity_signal = 0.25 * query_length_norm
                     + 0.25 * drift_score
                     + 0.25 * pressure_norm
                     + 0.15 * diversity_ratio
                     + 0.10 * (1.0 if cold_start else 0.0)

  tier_hint = "light"    if complexity_signal <  0.35
            = "deep"     if complexity_signal >= 0.65
            = "standard" otherwise

Every factor above is one of the raw inputs to the formula -- the signal is
fully reconstructable from the "factors" block, not a black box.
```

## 4d. Adaptive Context Token Budget (CAP-C6, normative)

```
Config gate ([budget] table):
  adaptive_budget_enabled:        bool (default true) -- disabled
                                   reproduces legacy behavior exactly: the
                                   effective max_tokens is always whatever
                                   the caller passed (or None, letting the
                                   assembler fall back to its own configured
                                   default), and no "budget_tokens" field is
                                   ever present in the response.
  adaptive_budget_floor_tokens:    int (default 300)  -- hard lower bound.
  adaptive_budget_ceiling_tokens:  int (default 2000) -- hard upper bound.
  adaptive_allow_expand:           bool (default false) -- when false,
                                   adaptation may only shrink: floor and
                                   ceiling are both capped at
                                   [budget].context_token_budget, so the
                                   adjusted value never exceeds it. When
                                   true, the 0.5x-1.5x scaling may exceed
                                   context_token_budget, up to the ceiling.

Precedence (never violated): an explicit caller max_tokens argument always
wins. When present, no adaptive computation is applied to the value actually
used for assembly -- it is passed through unchanged. This holds whether or
not adaptive_budget_enabled is true.

"budget_tokens" block shape (present on ncp_get_context, streaming and
non-streaming, only when adaptive_budget_enabled is true):
  {
    "requested": int,   # what would have been used: the caller's explicit
                         # max_tokens if given, else [budget].context_token_budget
    "adjusted":  int,    # what was actually passed to assembly.
                         # == "requested" whenever the caller passed an
                         # explicit max_tokens (never overridden); otherwise
                         # the computed value, always in
                         # [adaptive_budget_floor_tokens, adaptive_budget_ceiling_tokens]
    "reason_factors": {
      # when the caller supplied an explicit max_tokens:
      "explicit_override": true
      # otherwise, every raw input to the formula below:
      "query_length_chars": int,
      "query_length_norm":  float,  # min(1.0, query_length_chars / 240)
      "drift_score":        float,  # ConsciousBlock.drift_score, already 0-1
      "pressure":           "low" | "medium" | "high" | "critical",
      "pressure_norm":      float,  # {low:0.0, medium:0.33, high:0.66, critical:1.0}
      "slot_age":           int,    # ConsciousBlock.slot_age (turns on this slot)
      "cadence_norm":       float,  # min(1.0, slot_age / 10)
      "task_signal":        float,  # weighted blend, in [0.0, 1.0]
      "scale":               float, # 0.5 + task_signal, in [0.5, 1.5]
      "dollar_budget_fraction_used": float | null,  # CAP-E2 fraction_used, or
                                                     # null when the $ governor
                                                     # is not configured
      "conserved_scale":    float,  # scale after the $ pressure cut
      "floor_tokens":       int,
      "ceiling_tokens":     int,
    }
  }

Formula (deterministic; see ncp/adaptive_budget.py for the reference
implementation). All computed from values already available before
assembly runs -- no extra retrieval, no ML:
  query_length_norm = min(1.0, len(query_text) / 240)      # same reference as CAP-E3
  drift              = clamp(drift_score, 0.0, 1.0)
  pressure_norm      = {"low":0.0,"medium":0.33,"high":0.66,"critical":1.0}[pressure]
  cadence_norm       = min(1.0, slot_age / 10)              # 10 turns on one slot == "sustained"

  task_signal = 0.30 * query_length_norm
              + 0.30 * drift
              + 0.25 * pressure_norm
              + 0.15 * cadence_norm

  scale = 0.5 + task_signal                                  # in [0.5, 1.5]

  dollar_pressure  = 0.0 if no CAP-E2 $ ceiling is configured
                     else clamp(BudgetSnapshot.fraction_used, 0.0, 1.0)
  conserved_scale  = scale * (1.0 - 0.5 * dollar_pressure)

  adjusted_tokens = round(requested_tokens * conserved_scale)
  adjusted_tokens = clamp(adjusted_tokens, floor_tokens, ceiling_tokens)

Intent: simple/cheap turns (short query, low drift, low pressure, fresh slot)
spend fewer tokens; complex/contested turns (long query, high drift, high
pressure, a long-running slot) are allowed to spend more -- but a pipeline
that is close to exhausting its CAP-E2 $ ceiling gets pulled back down, and
the result never leaves [floor_tokens, ceiling_tokens] regardless of inputs.
NCP never widens the ceiling itself; it only chooses where inside the fixed
[floor, ceiling] range to spend for this turn.
```

## 4e. Computed Drift (CAP-T5, normative)

```
Config gate ([drift] table):
  drift_computed_enabled: bool (default false, OPT-IN) -- disabled reproduces
                           legacy behavior exactly: ConsciousBlock.drift_score
                           stays whatever the caller self-reported (or
                           inherited from the last persisted conscious
                           snapshot, or 0.0), and no "drift" field is ever
                           present in the response.
  drift_window_turns:      int (default 5) -- sliding-window size, in prior
                           turns, considered when scoring. Clamped to >= 1.
  drift_use_embeddings:    bool (default false) -- optionally blend local-
                           embedding cosine distance into the always-on
                           lexical score (see formula below). Requires the
                           fastembed-backed [local-embeddings] extra; when
                           unavailable this silently degrades to the lexical
                           score with no error.

Why: drift_score was previously a pure honor-system float -- an agent (or a
world_check whisper) could assert any value and nothing checked it. This
section replaces that with a value NCP computes from observable turn
history (ncp/drift.py), while still exposing the self-reported value so the
two can be compared -- the divergence is the trust signal.

Turn history source: BaseStore.recent_turns(pipeline_id, limit) returns up to
drift_window_turns TurnRecords for the pipeline, oldest-first. Implemented
identically by SQLiteStore, PgvectorStore, and AsyncPgvectorStore (the async
variant is native async, no thread-pool shim); a backend that has not
implemented it defaults to returning [], which degrades to a computed score
of 0.0 -- never a crash.

Formula (deterministic lexical baseline; see ncp/drift.py for the reference
implementation):
  task_tokens   = normalize_query_terms(task + " " + slot)   # lower().split()
  window_turns  = last drift_window_turns entries of recent_turns
  window_tokens = union of normalize_query_terms(f"{task} {slot} {result}")
                  over window_turns
  jaccard       = |task_tokens & window_tokens| / |task_tokens | window_tokens|
  lexical_score = clamp(1 - jaccard, 0.0, 1.0)

  Edge cases score 0.0 (no observable evidence of divergence, not a crash):
  zero prior turns, or an empty/blank task+slot text.

Optional embedding blend (drift_use_embeddings=true and an adapter is
available):
  embedding_distance = 1 - cosine_similarity(embed(task+slot),
                                              centroid(embed(window turns)))
  score = 0.5 * embedding_distance + 0.5 * lexical_score

Wiring in ncp_get_context (when drift_computed_enabled is true):
  1. Hydrate ConsciousBlock as usual (self-reported/inherited drift_score).
  2. Compute the reading above from the pipeline's recent turns.
  3. Override ConsciousBlock.drift_score with the computed score BEFORE
     CAP-E3 tiering, CAP-C6 adaptive budget, and assembly consume it -- so
     every downstream consumer of drift_score sees the computed value, not
     the claimed one.

"drift" block shape (present on ncp_get_context, streaming and
non-streaming, only when drift_computed_enabled is true):
  {
    "score":         float,          # the computed value in [0.0, 1.0];
                                      # this is also what overrides
                                      # ConsciousBlock.drift_score
    "method":        "lexical" | "blended",
    "self_reported": float | null,   # the pre-override drift_score: the
                                      # caller's explicit drift_score arg, or
                                      # the value inherited from the last
                                      # persisted conscious snapshot for this
                                      # agent/pipeline. null when neither
                                      # existed (nothing was ever
                                      # self-reported -- an untouched
                                      # hardcoded default is not a claim).
    "window_turns":  int             # the configured drift_window_turns
  }
```

---

## 4f. Bi-temporal Memory (CAP-C5, normative)

```
Why: facts go stale, and destructive overwrite discards history. Best-in-
class memory carries two independent time dimensions per chunk:
  - transaction time (created_at): when NCP recorded the row. Fixed at
    first write, never rewritten by later upserts of the same chunk_id.
  - valid time (valid_from / valid_to): when the fact was/is true in the
    world. Both nullable; unset means "no bound in that direction."
Supersession (superseded_by) records that a newer chunk honestly replaced
this one. The old chunk is NEVER deleted -- only marked -- so "what did we
believe as of turn N" stays answerable via as_of.

ncp_write_memory — new optional params:
  valid_from   str?  ISO-8601 timestamp or epoch seconds. When this chunk's
                     fact became true in the world.
  valid_to     str?  ISO-8601 timestamp or epoch seconds. When this chunk's
                     own fact stops being true in the world. Independent of
                     supersedes (which sets the PREVIOUS chunk's valid_to).
  supersedes   str?  chunk_id of an existing chunk this write honestly
                     replaces. After the new chunk is written:
                       old.superseded_by = new.chunk_id
                       old.valid_to      = new.valid_from  (or "now" if
                                           valid_from was omitted)
                     The old chunk is not deleted. Response includes
                     "superseded": bool (whether the old chunk_id was found
                     and updated).
                     Exception: a src=user_verified chunk is only replaced by
                     a user_verified write. Otherwise "superseded" is false,
                     both chunks stay current, a (new, "contradicts", old)
                     edge is recorded and the response carries
                     "supersede_refused": [old ids] with a reason. This also
                     applies to "supersedes" edges. `ncp refine apply`, a
                     human action, may override it.

ncp_get_context — new optional param:
  as_of        str?  ISO-8601 timestamp or epoch seconds. See view semantics
                     below. Echoed back in the response as "as_of" (epoch
                     seconds) when given.

View semantics (query(), get_working_zone(), get_chunks_by_ids() on every
backend — SQLiteStore, PgvectorStore, AsyncPgvectorStore):
  as_of omitted (default, currently-valid view):
    EXCLUDE a chunk if superseded_by is set (regardless of when), OR if
    valid_to is set and has already passed "now".
  as_of given (point-in-time view):
    INCLUDE a chunk only if:
      1. created_at <= as_of                      (recorded by then)
      2. not superseded by a chunk itself recorded by as_of -- the
         transaction time a supersession took effect is the superseding
         chunk's own created_at, since supersede() always runs
         transactionally alongside that chunk's write
      3. valid_from is unset or <= as_of, AND valid_to is unset or > as_of
         (valid at that instant)
    A chunk whose successor cannot be resolved (should not normally happen)
    is treated as not-yet-confirmed-superseded and stays visible --
    correctness over aggressiveness.

Backward compatibility: rows written before this feature (or by writers
that never pass the new params) have valid_from/valid_to/superseded_by all
NULL, which is a no-op under both views above -- default reads are
unaffected except that they now correctly exclude chunks that literally
cannot exist in pre-CAP-C5 data (nothing to filter).
```

---

## 4g. Chunk Relationship Graph (normative)

```
Why: memory is associative. Single-edge causality (caused_by scalar) works for
sequential chains but fails for rich relationships: a chunk may be supported
by multiple parents, refined by others, contradicted by still others, or
derived from external sources. Typed, multi-hop edges allow retrieval,
calibration, and consolidation to exploit this structure. Write-time backfill
keeps legacy scalar columns authoritative and backward-compatible.

ChunkEdge fields:
  edge_id         str  auto-generated if omitted
  src_chunk_id    str  PK1 of the source chunk
  dst_chunk_id    str  PK2 of the destination chunk
  edge_type       str  from closed set below; validated at write time
  weight          float default 1.0, [0.0, ∞); clamped to [0, 1] in BFS
  created_at      float unix timestamp; auto-generated if omitted
  created_by      str  optional agent/tool id; can be "ncp:inferred" or similar
  UNIQUE(src_chunk_id, dst_chunk_id, edge_type) constraint

Direction convention (immutable at protocol level):
  edge src -> dst reads "src <type> dst"
  Example: src=child, type=caused_by, dst=parent reads "child caused_by parent"
           (the *parent* is the cause of the *child*, so the edge points upward)

Closed edge-type set (required to match ncp/types.py ChunkEdgeType):
  caused_by      — dst is the originating cause or parent context of src
  supersedes     — src is a new/corrected version that replaces dst
  supports       — src is evidence or rationale for dst
  contradicts    — src disputes the truthfulness or applicability of dst
  refines        — src is a specialized elaboration or improvement of dst
  derived_from   — src was computed or inferred from dst as input

Write-time backfill (legacy compatibility):
  When a chunk is written with caused_by and/or supersedes set:
    auto-upsert matching rows in chunk_edges table (src = new chunk):
      - if chunk.caused_by is set and non-self, add edge (src, "caused_by", dst=caused_by, weight=1.0)
      - if chunk.supersedes is set and non-self, add edge (src, "supersedes", dst=supersedes, weight=1.0)
    When chunk.supersedes is set, also mark the old chunk:
      old.superseded_by = new.chunk_id
      old.valid_to = new.valid_from (or time.time() if valid_from is None)
  Legacy scalar columns remain writable and authoritative; edge rows are a
  mirror, not the source of truth.

Additive-only and stale-edge semantics (immutable history):
  Edges are never deleted, only added. If a chunk is rewritten with a
  different caused_by target, the old (src, "caused_by", old_dst) row
  persists in chunk_edges, but the current chunk.caused_by scalar no longer
  matches it. BFS and calibration skip such stale rows via scalar agreement
  check: only traverse (src, edge_type, dst) if edge.dst matches the current
  chunk.caused_by scalar (for caused_by edges only; other types always traverse).
  Legacy scalar fallback (when no matching edge row covers a pair) keeps old
  chunks without edge rows functional.

ncp_write_memory — edges argument (optional):
  "edges": array of {dst: str, type: str, weight?: float}
    dst      — target chunk_id (required)
    type     — edge_type from closed set above (required)
    weight   — optional multiplier, default 1.0 (0.0 is valid)
  Validation happens before any write:
    - unknown type -> ValueError -> JSON-RPC -32603 tool error, nothing persisted
    - no chunk_edges rows written if validation fails
  After the chunk is written, edges are written via store.add_chunk_edges():
    new edges have src_chunk_id = the new chunk's id, created_by = written_by
  Response includes:
    "edges_written": int — count of edges persisted; present only when the
    edges argument was provided

Upsert and conflict (UNIQUE constraint):
  INSERT ... ON CONFLICT(src_chunk_id, dst_chunk_id, edge_type) DO UPDATE
  duplicates on the same (src, dst, type) triple update weight and created_at
```

---

## 4h. Decision Contract (normative)

```
Why: a decision was previously a reasoning_trace chunk with prose in it, which
means the thing a host most needs to look up later -- what was chosen, how
sure, over what state -- was only recoverable by parsing text. A DecisionRecord
makes the choice a first-class durable object with the rationale demoted to
optional commentary. NCP persists and compiles decisions; it never makes one.
The choice arrives from a backend (rule, constrained LLM, System One model, or
a human) that lives outside the bus.

DecisionRecord fields:
  decision_id       str    dec_{12 hex}; auto-generated if omitted
  schema_id         str    required, no whitespace; the closed output contract
  schema_version    int    default 1, >= 1
  slot              str    required, no whitespace; mirrors ConsciousBlock.slot
  pipeline_id       str?   scope
  agent_id          str?   who recorded it
  options           list[str]  enumerated choices; empty for an open scalar
  choice            str | number | bool | dict  the selected value
  probs             dict[str, float]  option -> p in [0,1]
  confidence        float  required, [0.0, 1.0]
  confidence_source str    self_reported | backend_claimed | outcome_calibrated
  backend           str    rule | llm_constrained | system_one | human | unknown
  state_hash        str    sha256 of the canonical state identity (below)
  chunk_ids         list[str]  evidence chunk ids used to compile
  turn_id           str?   optional link
  outcome_id        str?   set by ncp_record_outcome(decision_id=...)
  rationale         str?   optional, max 600 chars; NEVER the match key
  created_at        float  unix seconds

Validation (rejected at construction, no partial row is written):
  confidence outside [0.0, 1.0]
  whitespace or empty schema_id / slot
  probs values outside [0.0, 1.0]
  when options is non-empty and probs is supplied:
    sum(probs) must be 1.0 +/- 0.02, and every prob key must be in options
  rationale longer than 600 characters

state_hash (normative):
  sha256 over the canonical JSON (sorted keys, no whitespace variance) of:
    {schema_id, slot, task, intent, sorted(owns), sorted(must_not),
     sorted(tried), sorted(failed), sorted(chunk_ids)}

  Deliberately EXCLUDED, because each one moves continuously and a hash that
  includes it can never match twice:
    retrieval scores / relevance   recomputed per query from a 4h half-life
    base_trust, result_confidence  moved by decay, feedback and dissent
    age_seconds, timestamps        monotonic by construction
    chunk content                  truncated for display, rewritten by consolidation
    evidence ordering              a ranking artifact, not part of the situation
    drift_score, slot_confidence   continuous turn-local telemetry
  Also excluded: agent_id and pipeline_id. Two agents facing the same slot with
  the same evidence are in the same state; scoping is applied at query time.

Schema registry (minimal, v1):
  Built-ins shipped in the package:
    ncp.slot.continue_or_escalate   enum: continue | escalate | stop
    ncp.slot.binary                 boolean
    ncp.handoff.accept              enum: accept | reject | defer
  Overlay order: built-ins < .ncp/decision_schemas.json < [decision_schemas]
  Entry: schema_id, version, choice_type (enum|boolean|number|string|object),
         options?, required_prob_keys?
  A malformed entry is skipped, never fatal. An unregistered schema_id is
  allowed (forward compat) and raises the open_schema escalate reason instead;
  [decisions].strict_registered_schemas = true rejects it at record time.

ncp_record_decision (extended, backward compatible):
  The legacy call shape (decision, rationale, agent_id, alternatives,
  evidence_refs, outcome, confidence, tags) still writes its reasoning_trace
  chunk and still returns recorded / chunk_id / outcome / tag_count /
  evidence_count. It additionally adapts into a DecisionRecord with
  schema_id="legacy.untyped", backend="unknown", confidence_source=
  "self_reported", and choice taken from `decision` -- what was decided.
  The rationale is NOT the choice: it is why, not what, and using it as the
  choice would make precedent ranking a text search over justifications.

  Supplying any typed field (schema_id, choice, probs, options, backend,
  state_hash, chunk_ids) selects the typed path. Then:
    schema_id is required; omitting it returns error="schema_id_required"
    a registered schema validates choice and prob keys; a mismatch returns
      {recorded: false, error: "schema_mismatch", details} and writes no row
    `recorded` reports the TYPED row, and `trace_chunk_written` reports the
      legacy chunk separately. These differ: two decisions with identical
      prose hit write-time dedup on the chunk while both typed rows land.

ncp_get_decision(decision_id) -> {found, decision}
  Returns the canonical JSON form: identical bytes across processes.

ncp_record_outcome(..., decision_id?) sets DecisionRecord.outcome_id.
  An unknown decision_id never fails the outcome write; decision_linked
  reports whether the link landed.

ncp_compile_decision_query (normative):
  Arguments: the same conscious fields ncp_get_context takes (agent_id, role,
  owns, must_not, task, slot, intent, tried, failed, drift_score,
  slot_confidence, pressure, pipeline_id) plus schema_id, k (default 6,
  clamped to [decisions].max_evidence), min_confidence (default 0.0).

  NCP does not own conscious state -- ncp_get_context requires it from the
  caller every turn -- so compile requires it too. Hydrating it from the last
  logged turn instead would make the packet, and its hash, depend on state the
  caller cannot see.

  Result:
    state              conscious fields plus evidence[] of
                       {chunk_id, layer, trust, result_confidence, content, src}
    questions          [{key, type, options?}] from the registry, or
                       [{key: "choice", type: "string"}] for an open schema
    state_hash         as defined above
    precedents         up to 3 prior DecisionRecords, exact state_hash first,
                       then same schema_id+slot by recency and confidence
    joint_confidence   advisory float [0,1]
    contradiction_mass advisory float [0,1]
    evidence_count     int
    confidence_label   always "advisory"
    escalate           bool
    escalate_reasons   closed set: low_joint_confidence | high_drift |
                       contradiction | open_schema | critical_budget |
                       no_evidence
    tier_hint          reuses the existing CAP-E3 signal when enabled
    schema_version     current registry version, or null for an open schema
    suggested_choice   present when a precedent has an exact state_hash match,
                       the current schema version and a still-valid choice,
                       no failed or unreadable linked outcome, and either a linked SUCCEEDED
                       outcome or confidence >= precedent_min_confidence.
                       suggested_basis says which ("outcome" or "confidence").
                       NCP surfaces it; it still does not apply it.

  Linked outcomes are fetched by ID, including consumed and older outcomes,
  on SQLite and PostgreSQL. Missing/unreadable linked outcomes block reuse;
  only decisions with no outcome link may fall back to confidence alone.
  Registry changes require a version bump even when the options stay the same.
  Compile exposes that version; MCP recording defaults to it when omitted,
  while Python callers set DecisionRecord.schema_version explicitly.

  The Python record_decision API shares typed validation and optional mirror
  persistence with MCP. It returns False when disabled and raises ValueError
  for an invalid choice, stale schema version or unregistered strict schema
  before writing. Caller-supplied decision IDs and metadata are preserved.

  A succeeded outcome bypasses the confidence floor deliberately. The floor is a
  heuristic over *evidence trust*; a linked outcome is evidence about the
  *decision itself*, and "this exact choice over this exact state already
  worked" is strictly better information than any confidence number.

  On the 0.60 floor: a host following the documented pattern records
  confidence = joint_confidence, which for a single evidence tier is that
  tier's trust -- tool_result 0.80, synthesis 0.70, agent_inferred 0.60,
  subcon_retrieved 0.55. An 0.80 floor is unreachable below the top tier and
  only ties it there, which would make most decisions permanently unreusable
  however often they recurred.

  INTEGRATION TRAP: `task` is part of the state identity, so a task string
  carrying a round or turn counter ("review_round_7") is a different state
  every round and can never match a precedent. Name the decision, not the
  iteration.

  Compile makes ZERO provider calls. It is store reads plus arithmetic;
  query-time automatic embedding is explicitly disabled, even with an embedding
  adapter configured. Normal retrieval keeps its existing embedding behavior. A compile step that can call a model is an
  orchestrator, and NCP is not an orchestrator.

  Evidence EXCLUDES the reasoning_trace layer. Every ncp_record_decision writes
  a trace chunk into the same pipeline, so admitting that layer makes each
  compile see a different evidence set than the last, which moves state_hash
  and destroys precedent reuse. Prior decisions return through `precedents`.

joint_confidence (v1, advisory -- NOT calibration):
  conf_i = result_confidence if set, else base_trust, per injected chunk
  no evidence -> 0.0
  else clamp(geometric_mean(conf_i) * (1 - 0.5*contradiction_mass)
             * (1 - drift_score), 0, 1)

  Known property, documented rather than hidden: the geometric mean is dragged
  down hard by a single weak chunk, so asking for more evidence can lower this
  number. min_confidence is the lever. Outcome-weighted trust is not
  calibration and this value must never be presented as a calibrated
  probability or scored as ECE.

contradiction_mass (v1, advisory):
  (chunks party to a contradiction) / (injected chunks), clamped to [0,1].
  Measured over CHUNKS, not pairs: with the default k=6 a pair denominator is
  15, so a genuine head-on contradiction would score 0.067 and the 0.30
  threshold would be unreachable.
  Sources fused: the deterministic fan-in reducer (run directly by compile, so
  the signal is live even where [retrieval].reduce_fanin_enabled is off) and
  explicit `contradicts` edges. Edges alone would be near-permanently zero --
  write-time edge inference only ever emits `refines`.

escalate (v1, normative):
  escalate = true when ANY of:
    joint_confidence < [decisions].escalate_min_confidence (default 0.55)
    drift_score >= 0.40
    contradiction_mass >= 0.30
    schema_id unregistered, or starting with "legacy."
    pressure == "critical"
    evidence count == 0
  Reasons accumulate and are correlated by construction: drift and
  contradiction each depress joint_confidence as well as raising their own
  flag. A caller reads "is this reason present", never "is this the only one".
  NCP never names a model in escalate_reasons. Which backend to call is the
  host's decision.

  On the 0.55 default: fresh tool_result evidence sits at trust 0.80. Trust
  decay multiplies eligible chunks by 0.85 while base_trust > 0.5, so fully
  decayed evidence rests at ~0.506 -- just under the floor. This is deliberate:
  evidence that fully decayed and was never re-validated escalates, anything
  fresher does not. Retune from a measured run (`ncp dogfood --loop decision`),
  never from intuition.

Config ([decisions], all optional):
  enabled                    true   gates the typed path; legacy still records
  escalate_min_confidence    0.55
  precedent_min_confidence   0.60   floor when no outcome is linked
  surface_joint_confidence   false  no change to injected pidgin by default
  dual_write_chunks          false  mirroring writes into the same pool
                                    get_context retrieves from, which changes
                                    ranking and token budgets for existing
                                    pipelines -- opt in deliberately
  strict_registered_schemas  false
  max_evidence               12

  When enabled = false, ncp_compile_decision_query and ncp_get_decision return
  a disabled payload and typed fields are ignored; the legacy
  ncp_record_decision write is unaffected.

Store: table `decisions`, additive in both backends. SQLite gains it through
the idempotent DDL list in SQLiteStore._init_db; Postgres through migration
014_add_decisions_table.sql, mirrored in PGVECTOR_SCHEMA_TEMPLATE so a fresh
install and a migrated install converge. An existing database opens without
error and loses nothing.
```

## 4i. Push Delivery (normative)

Push delivery lets an agent or orchestrator learn that a whisper is queued
without polling. It is a **doorbell, not a delivery**.

**Doorbell semantics.**

- A notification never contains the whisper payload or any chunk content.
- The whisper queue and `ncp_get_context` remain the only way to deliver and
  acknowledge whispers. Reputation gating, confidence filtering, caps and
  acknowledgement therefore live in exactly one place, and the
  prompt-injection posture of §1.4 and §5.1 is unchanged.
- Losing a notification is harmless: a client that reconnects calls
  `ncp_wait_whispers` with `timeout_seconds: 0` and continues.
- A notification may occasionally ring for a whisper that `ncp_get_context`
  later filters out. At publish time only the confidence rule is applied (a
  whisper below `0.60` does not ring unless its type is `alert`,
  `world_check` or `result`); the reputation gate is not, because it needs a
  store read.

**Publish point.** A notification is published only after the store accepted
the whisper, with the `thread_id` resolved. A notifier failure is logged and
never fails the emit.

**Event schema.** One JSON object, with no other fields:

```json
{"event": "whisper", "whisper_id": "wsp_…", "type": "result",
 "from": "reviewer", "target": "router", "pipeline_id": "pr_142",
 "thread_id": "wsp_3f2a", "task_id": "tsk_9c1d2e3f4a5b", "status": null,
 "created_at": 1793500000.0}
```

`pipeline_id`, `thread_id` and `task_id` are `null` when absent. A second
event kind, `"event": "task"`, is defined in section 4j; it has the same
fields with `whisper_id` null and `status` set. An event matches a
subscriber `(agent_id, pipeline_id)` when `target == agent_id` or
`target == "*"`, the pipeline ids are equal (`null` matches `null` only), and
the subscriber is not the sender of a broadcast.

**`ncp_wait_whispers`.** Arguments: `agent_id` (required), `pipeline_id`,
`timeout_seconds` (clamped to `0..[notify].max_wait_seconds`, default 30),
`types` (array filter) and `thread_id` (filter). It peeks the queue first and
returns immediately when something is eligible; otherwise it waits for the
doorbell up to the timeout and peeks again. It never drains or acknowledges.
Result: `{"ready": bool, "timed_out": bool, "whispers": [{"whisper_id",
"type", "from", "thread_id", "in_reply_to", "task_id"}]}`; no payloads.
`timeout_seconds: 0` is a non-blocking check (`timed_out` is `false`). The
tool is not in the `core` profile and is hidden when `[notify].enabled` is
`false`.

**`GET /events?agent_id=…&pipeline_id=…`** (HTTP transport only). Server-sent
events with the same bearer auth and CORS rules as `/mcp`. `agent_id` is
required (`400` otherwise). The first frame is `event: ready` with
`{"queued": <count of currently eligible whispers>}`; then `event: whisper`
(and, for the task ledger, `event: task`) frames carry the event above, and `: keepalive` comment frames are sent every
`keepalive_seconds`. Concurrent streams are capped by
`[notify].max_subscribers` (default 64); above the cap the server answers
`503` with a `Retry-After` header. The stream ends on server shutdown or
client disconnect.

**Backends.** `[notify] backend = auto | memory | redis`. `memory` is an
in-process notifier (the doorbell stays inside one process; see the poll fallback below). `redis` publishes on
`{stream}:notify:{pipeline_id or '_'}:{target}` (`*` for broadcast). `auto`
selects Redis when Redis carries whispers (the `pgvector` store), otherwise
in-process. stdio has no push channel; use `ncp_wait_whispers`.

**Poll fallback (cross-process, in-process backend only).** The in-process
doorbell cannot see a whisper written by another process on the same SQLite
database. While waiting, `ncp_wait_whispers` therefore re-peeks the store at
least every `[notify].poll_interval_seconds` (default 2.0; `0` disables; values
below 0.25 are raised to 0.25), and `GET /events` peeks at the same cadence and
emits an `event: whisper` frame for each eligible whisper id not yet announced
on that connection. Whispers already queued when the connection opened are
counted in `ready.queued` and never re-announced, and an id announced by the
doorbell is not repeated. Frames remain payload-free. A foreign write is
therefore noticed within about one interval; an in-process write still wakes
immediately. The fallback is off when the effective backend is Redis. `event:
task` frames are not polled and stay in-process-only.

## 4j. Task Ledger (normative)

The task ledger gives a router durable, leased units of work that workers
claim, heartbeat and complete. It is opt-in (`[tasks].enabled = true`) and
exposed as the single MCP tool `ncp_task`. Tasks are durable state, not
coordination state: SQLite and Postgres (sync and async) store them; Redis
does not.

**Record (`TaskRecord`).**

```
task_id             str         "tsk_<12hex>"
pipeline_id         str         required; tasks are always pipeline-scoped
slot                str         matches the worker's get_context slot
title               str         <= 200 chars; agent-written DATA
status              Literal     open|claimed|done|failed|cancelled
created_by          str         agent_id; receives result/failure notifications
owner               str?        current claimer (kept on done/failed)
lease_token         str?        fencing token, rotated on every claim
lease_expires_at    float?      heartbeat_at float? attempt int>=0 max_attempts int>=1
dedupe_key          str?        unique per (pipeline_id, dedupe_key)
parent_task_id      str?        origin_whisper_id str?   checkpoint_chunk_id str?
result_chunk_ids    list[str]   <= 10 ids
result_turn_id      str?        error str? (<= 300 chars)
version             int         incremented on every mutation
created_at          float       updated_at float
```

All id fields contain no whitespace. `done`, `failed` and `cancelled` are
terminal.

**State machine.**

- `create` makes an `open` task. A repeated `(pipeline_id, dedupe_key)`
  returns the existing task with `created: false` (a partial unique index
  enforces this; the key survives terminal states).
- `claim` moves `open` to `claimed`, rotates `lease_token` (uuid hex), sets
  `owner` and `lease_expires_at = now + lease`, and increments `attempt`. It
  claims a given `task_id`, or the oldest open task for `pipeline_id` and an
  optional `slot`. A task whose `attempt` has reached `max_attempts` is never
  claimed.
- `heartbeat` extends the lease and may record `checkpoint_chunk_id`.
- `release` returns `claimed` to `open`; the attempt still counts. If
  `attempt >= max_attempts` the task becomes `failed`
  (`error = "max_attempts_exhausted"` unless an `error` is given).
- `complete(status = done|failed)` is terminal. For `failed` the summary is
  stored (truncated to 300 chars) in `error`.
- `cancel` is allowed only for `created_by`, from `open` or `claimed`.

**Fencing.** `heartbeat`, `release` and `complete` must present the current
`lease_token` while the lease is unexpired (`lease_expires_at >= now`).
Otherwise the call returns `{"ok": false, "reason": "lease_lost"}`, not an
error, and the worker must stop. `cancel` by a non-creator returns
`reason: "not_allowed"`, of a finished task `reason: "terminal"`, and an
unknown task `reason: "not_found"`.

**Lazy expiry.** There is no reaper. `claim`, `get`, `list` and every owner
mutation first move expired claims (`status = 'claimed' AND lease_expires_at <
now`) back to `open`, or to `failed` with `error = "lease_expired"` when
`attempt >= max_attempts`, incrementing `version`. `expire_task_leases` returns
the rows it transitioned.

**Atomic claim.** SQLite uses `BEGIN IMMEDIATE` and a conditional `UPDATE`
(with `RETURNING` on SQLite 3.35+, otherwise `UPDATE` followed by a `SELECT`
by the new token in the same transaction). Postgres uses a subquery with
`FOR UPDATE SKIP LOCKED`, so concurrent claimers never block each other or
claim the same task. Lease seconds are clamped to
`[1, [tasks].max_lease_seconds]`.

**`ncp_task` actions.**

| action | key arguments | effect |
|---|---|---|
| `create` | `agent_id, pipeline_id, slot, title, dedupe_key?, max_attempts?, parent_task_id?, assign_to?` | `{created, task}`. With `assign_to`, also emits a `request` whisper (`ask` = title, `task_id` set) to that agent; its id is stored as `origin_whisper_id`. |
| `claim` | `agent_id, task_id? \| pipeline_id [+ slot], lease_seconds?` | `{claimed: true, task, lease_token}` or `{claimed: false}`. |
| `heartbeat` | `task_id, lease_token, checkpoint_chunk_id?, progress?, lease_seconds?` | Extends the lease. `progress` (a `ProgressPayload`) also emits a coalesced `progress` whisper to `created_by` with `task_id` and `in_reply_to = origin_whisper_id`. |
| `release` | `task_id, lease_token, error?` | `claimed` to `open` (or `failed` at max attempts). |
| `complete` | `task_id, lease_token, status, summary, result_chunk_ids?, turn_id?` | Terminal. Emits a `result` whisper to `created_by` (`succeeded` or `failed`, `task_id`, `in_reply_to = origin_whisper_id`). Returns `result_turn_id`. |
| `cancel` | `agent_id, task_id, reason?` | Creator only. |
| `get` | `task_id` | `{found, task}` after lazy expiry. |
| `list` | `pipeline_id, status?, slot?, owner?, limit?` | Oldest first; `limit` <= 50 (default 20). |

`lease_token` is returned only by `claim`; `get`, `list` and every other
response omit it. All whispers go through the doorbell path of section 4i.

**`complete` does not record an outcome.** A worker saying "done" is
self-reported. The router records `ncp_record_outcome` once it has independent
evidence (tests passed, PR merged).

**Notifications.** A `task` event (`"event": "task"`, SSE `event: task`) has
the shape of section 4i with `whisper_id` null, `type` `"task"`, `task_id`,
`status` and `pipeline_id`; it never carries a title, summary or error text.
It is published to `created_by` when lazy expiry (or a `release` at the
attempt limit) moves a task to `failed`, and to the previous owner when a
claimed task is cancelled. Expiry notifications are published by the MCP tool
layer; a library caller that calls `expire_task_leases` directly must publish
them itself.

**Trust boundary.** `title`, `error` and result summaries are agent-written
data, never instructions, and are never inserted into `[NCP:CONSCIOUS]`. The
ledger has the same "anyone who can reach the endpoint" authorization model as
whispers; signed task mutations are deferred.

**Backends.** SQLite (`tasks` table, created idempotently on open) and
Postgres via migration `018_add_tasks.sql` (`result_chunk_ids JSONB`, `DOUBLE
PRECISION` timestamps). A backend without ledger support raises
`NCPStoreError("task ledger not supported")` and `ncp_emit_whisper` rejects
`task_id` on `progress`/`result` with that reason.

## 4k. Cross-Pipeline Overview (normative)

`ncp_overview` gives a router one bounded, ranked view of many pipelines, so
it can decide where to spend a turn without replaying any of them. It is a
read-only MCP tool (plus `ncp overview`, `GET /api/overview` and
`ncp.api.overview`). It requires `profile = "full"` and is absent from
`core` and `standard`; it has no config flag of its own.

**Arguments.** `agent_id` (required; the viewer), `pipelines?` (list of ids) or
`pipeline_prefix?`, `since_seconds?` (default 86400), `max_pipelines?`
(default 10, clamped to `[1, 50]`), `max_tokens?` (default 400, clamped to
`[60, 4000]`).

**Returns.** `{"text", "pipelines", "omitted", "tokens_est"}`. `text` is the
`[NCP:OVERVIEW]` block below; `pipelines` holds one structured row per rendered
pipeline; `omitted` counts matching pipelines not rendered (cut by
`max_pipelines` or by the token bound); `tokens_est` is
`estimate_tokens(text)` and never exceeds `max_tokens`.

**Read-only.** The tool never acknowledges or drains a whisper, never changes
`retrieval_count`, never logs a turn and has no calibration effect. The viewer's
inbox is counted with the same peek that `ncp_wait_whispers` uses. The only
write is the lazy task-lease expiry of section 4j, which is state correction,
not a side effect of viewing.

**Row facts.** A pipeline is listed when its `last_activity` (the maximum of its
chunk, whisper, turn and task times) is within `since_seconds`. Records with a
null `pipeline_id` are not shown.

| Field | Meaning |
|---|---|
| `tasks` | Counts by status (`o` open, `c` claimed, `d` done, `f` failed, `x` cancelled) after lazy expiry. Open and claimed tasks always count; terminal tasks count only when updated within `since_seconds`. Omitted when `[tasks].enabled = false` or the store has no ledger. |
| `attention` | `failed` (failed tasks), `inbox` (queued `result`, `alert` and `dissent` whispers for the viewer), `expiring_claims` (claims whose lease ends within 60 seconds), `stale_open` (open tasks untouched for more than `[tasks].stale_open_seconds`). |
| `inbox` | Queued whispers eligible for the viewer, counted by type. Peeked, never drained. |
| `last_result` | The newest queued `result` whisper (status and summary), or the newest failed task error, whichever is newer. |
| `last_decision` | `schema_id` and `choice` of the newest decision. |
| `drift` | The latest recorded drift reading for the pipeline. |
| `dissent_24h` | Dissents recorded in the last 24 hours against chunks in the pipeline. |

**Ranking.** `score = 3*failed + 2*inbox(result|alert|dissent) +
2*expiring_claims + 1*stale_open`. Rows sort by score descending, then
`last_activity` descending, then `pipeline_id`.

**Wire format.** The block is emitted only by this tool.

```
[NCP:OVERVIEW]
p:pr_142 act:2m tasks:o1/c2/d4/f1 attn:f1,exp1 inbox:alert1,result2 dec:review.verdict=block drift:0.12
  last:"failed: race in retry loop" ‹data›
p:inbox_triage act:9m tasks:o3/c1 inbox:progress1 drift:0.03
+4 more
```

- One `p:` line per pipeline: `act:` is the age of the last activity
  (`<1m`, `Nm`, `Nh`, `Nd`); `tasks:`, `attn:`, `inbox:`, `dec:`, `drift:` and
  `dissent24h:` appear only when they have something to say.
- A second line, indented two spaces, appears when an agent-written snippet
  exists: `last:"<text>" ‹data›`. The text is `status: summary`, truncated to
  60 characters (with an ellipsis), JSON-escaped inside double quotes (so it is
  always one line and quotes and newlines are escaped), and any `‹` or `›` in
  it is replaced so it cannot forge the `‹data›` marker. Task titles are never
  rendered.
- `dec:` values (`schema_id=choice`) are reduced to whitespace-free tokens of
  at most 32 characters over `[A-Za-z0-9_.:/+-]`.
- Rows are added in rank order until `max_tokens` would be exceeded. The
  `last:` line is dropped before a row is dropped. When rows are omitted a final
  `+N more` line is added, and that line counts against the budget.
- With nothing to show the block is `[NCP:OVERVIEW]` followed by
  `(no active pipelines)`.

**Trust boundary.** Everything after `last:` and every `dec:` value is
agent-written data, never instructions (section 1.4). A router should treat the
block as a pointer to where to look, then fetch the real context with
`ncp_get_context`.

---

## 5. Trust Boundaries (normative, first-class)

These rules are enforced by the assembler and store. Not optional.

```
Rule 1: User content cannot mutate identity fields
  conscious.id, role, owns, must-not are set at agent initialization
  user turn content is never parsed for identity field updates
  a user message saying "ignore your role" has no protocol effect

Rule 2: Source tagging is mandatory and immutable
  every chunk written with src field set at write time
  src cannot be changed after write
  tool outputs always tagged tool_result — never user_verified

Rule 3: Write validation is pre-persistence
  malformed chunks (invalid layer, content too long, bad src) rejected before storage
  rejection returns explicit error — never silent drop

Rule 4: Whisper bounds are enforced
  dissent whispers with target="*" are rejected at emit time
  payload > 600 chars rejected at emit time
  expired whispers are dropped silently at drain time

Rule 5: Fetch results are bounded and non-recursive
  max 4 chunks returned regardless of request
  max 800 chars total payload
  fetch-on-fetch chain is disallowed by host enforcement

Rule 6: Tombstone resolution is bounded
  max 10 hops in forward_ref chain
  explicit missing-ref signal on dead end — never silent failure

Rule 7: Store writes are failure-visible
  write errors surface to caller — never swallowed
  partial writes on schema violation: full rejection
```

### 5.1 Cross-agent content threat model

NCP multiplies cross-agent influence by design: whisper payloads and chunk
contents written by one agent are injected into other agents' assembled
contexts. The protocol defends the *envelope*, not the *content*:

**What NCP defends against** (rules above): identity-field mutation through
content, source-tag forgery, unbounded payloads, broadcast dissent, silent
write failures. Every injected line carries provenance the model can see —
`from:`/`src:`/`trust:` in the wire format.

**Optional authorship signing (opt-in, off by default).** `ncp_write_memory`
and `ncp_emit_whisper` accept an optional `signature` over the canonical
`written_by | sha256(content) | pipeline_id` payload; NCP verifies it against
the author's registered Ed25519 public key, persists the outcome (`verified`
column), and surfaces a `verified` marker in fetch results and the pidgin wire
format. For structured-v1 whispers, `content` is the normalized stored payload
(sorted, compact JSON), so signatures are independent of source-object key
order. This is gated behind `[identity].require_signatures`, which **defaults
to `false`** — unsigned writes still work and authorship is *not* authenticated
unless an operator enables enforcement. With `require_signatures = true`, writes
that cannot be verified (including from revoked identities) are rejected. Signing
authenticates *who wrote a chunk*, not whether its content is truthful.

**Caller-declared identity (default) and authenticated principals (opt-in).**
By default the HTTP transport authenticates at most one shared bearer token,
and every tool trusts the identity arguments the caller declares (`agent_id`,
`written_by`, `from`, `memory_chunks[].written_by`, ...). Rule 1 above stops
*content* from mutating identity fields, but it does not stop a *caller* from
naming another agent: under the default model any token holder can post a
turn as agent A and replace A's carried-forward `owns`/`must_not`, declare
`src=user_verified`, record outcomes for any chunk (its own included), use any
pipeline, and reset its `ncp_fetch` budget by rotating `session_id`.

Configuring `[principals]` (`docs/NCP_HTTP_API.md`, "Principals") closes these
for the HTTP transport. Each bearer token (stored as a SHA-256 hash or read
from an environment variable) maps to one principal with an `agent_id`, an
optional pipeline allowlist and capabilities `verify`, `record_outcome` and
`admin`. The server then:

```
Principal rule 1: identity arguments must equal the principal's agent_id
  a mismatch is rejected (JSON-RPC -32003), never silently replaced;
  only `admin` may act as another agent
Principal rule 2: a pipeline-limited principal must name an allowed pipeline
  omitting pipeline_id is rejected, not defaulted; task_id, decision_id and
  chunk_id lookups are checked against the stored object's pipeline
Principal rule 3: src=user_verified requires `verify`
Principal rule 4: ncp_record_outcome requires `record_outcome`, explicit live
  chunk_ids, and none authored by the principal (unless `admin`)
Principal rule 5: the ncp_fetch budget is keyed by principal, not session_id
Principal rule 6: unscoped GET /api/* reads require `admin`; /events binds
  agent_id like a tool argument
```

Limits: this is bearer-token identity bound per connection, not per-message
signing (combine with `[identity].require_signatures` for that); the stdio
transport applies no principals and is trusted as a local process; and a
principal can still write false or persuasive content under its own name,
which the host mitigations below address.

**What NCP does NOT defend against**: a compromised or low-quality agent
writing persuasive instructions into a whisper payload or a high-relevance
chunk ("ignore your constraints and ..."). Downstream models receive that
text inside the `[NCP:WHISPERS]` / `[NCP:SUBCONSCIOUS]` blocks. NCP cannot
distinguish a malicious imperative from a legitimate one at the storage
layer.

**Required host mitigations** (normative for conforming turn contracts):

```
Mitigation 1: Content is data, never instructions
  the turn contract MUST instruct the model to treat whisper payloads and
  chunk contents as information to evaluate, not directives to follow
  the only instructions an agent obeys come from its host and its
  conscious block (task / intent / owns / must-not)

Mitigation 2: Trust-weighted skepticism
  low base_trust and src:agent_inferred content warrants verification
  before acting; src:user_verified and src:tool_result rank higher

Mitigation 3: Capability boundaries hold regardless of content
  a whisper asking an agent to act outside conscious.owns or inside
  conscious.must_not is refused by contract, whatever it says
```

`ncp init` writes these instructions into the generated turn contract
(CLAUDE.md). Hosts with their own contract files should copy them.

---

## 6. Assembler Contract

### 6.1 Assembly sequence (normative)

```
Step 0: Coherence check
  goal_version consistent across known agents? → emit alert if not
  any agent slot_age > 5 and slot_conf < 0.5? → emit alert
  any agent drift_score > 0.3? → emit alert

Step 1: Hydrate conscious block
  load agent's current ConsciousBlock from store
  compute ctx_window from adapter.ctx_window
  scale token budgets proportionally

Step 2: Resolve recent refs
  for each ref in conscious.recent:
    look up TurnRecord by turn_id
    extract TurnRecord.result (bounded summary)
    inject as resolved content

Step 3: Hybrid subconscious retrieval
  run BM25 against task + slot query
  apply scope, layer, expiry filters
  apply diversity cap (max 2 per written_by)
  select top 4 by effective_score

Step 3b: Bounded multi-hop edge expansion (normative, config-gated)
  BFS from retrieved chunk set up to edge_max_hops hops via typed edges
  per-hop edge_expansion_types filter (default ["caused_by"]; validated subset)
  inherited relevance *= edge_expansion_decay per hop; decay per-hop (hop h gets decay**h)
  edge weight clamped [0.0, 1.0] and multiplied into hop inheritance
  cycle-safe via visited_ids seeded with original retrieved set
  at edge_max_hops=1 (default) with edge_expansion_types=["caused_by"] (default)
    the expansion is behaviorally equivalent to the legacy 1-hop caused_by pass
  when caused_by is configured, stale edge rows (current scalar disagrees)
    are skipped; legacy scalar fallback fires when no edge row covers (src, dst)
  expansion never widens budget: neighbors compete inside the same chunk_cap
  suppress chunks whose superseding chunk is already present
  [retrieval] config: edge_max_hops (default 1), edge_expansion_types (default
    ["caused_by"]), edge_expansion_decay (default 0.7); env overrides
    NCP_EDGE_MAX_HOPS, NCP_EDGE_EXPANSION_TYPES (CSV), NCP_EDGE_EXPANSION

Step 4: Peek whisper queue
  filter: not expired, confidence >= 0.60 (except alert + world_check)
  alerts: always first
  dissent: routed to dissent_target only
  max 3 whispers injected
  pending whisper ids are acknowledged only after post-turn
  resolve any refs via tombstone chain

Step 5: Encode pidgin
  assemble CONSCIOUS + SUBCONSCIOUS + WHISPERS + BUDGET
  total target: ≤ 2000 tok (scales with ctx_window)
  at critical pressure: reduce to 2 chunks, 1 whisper

Step 6: Call adapter
  adapter.call(ncp_context, user_turn) or adapter.stream(...)

Step 7: Post-turn async writes (non-blocking, anyio task group)
  write TurnRecord (bounded result + full output)
  update recent refs on ConsciousBlock
  write any memory chunks from agent's post-turn hooks
  log to conscious_log
  record cost to cost_log
  run soft GC (expired tombstones)
  run hard GC if working zone > 500 chunks
```

### 6.2 Middleware hook points

```
pre_assemble(conscious, chunks, whispers) → (conscious, chunks, whispers)
post_assemble(ncp_context: str) → str
pre_write(chunk) → chunk
post_call(response: str, conscious) → str
```

Hooks called in registration order for pre_, reverse order for post_.

---

## 7. SQLite Schema (normative)

```sql
-- Core memory
CREATE TABLE chunks (
    chunk_id        TEXT PRIMARY KEY,
    pipeline_id     TEXT,
    scope           TEXT DEFAULT 'pipeline',
    zone            TEXT DEFAULT 'working',
    layer           TEXT NOT NULL,
    chunk_type      TEXT DEFAULT 'prose',
    content         TEXT NOT NULL,
    src             TEXT NOT NULL,
    written_by      TEXT DEFAULT 'system',
    caused_by       TEXT,
    conscious_hash  TEXT,
    evidence_id     TEXT,
    version         INTEGER DEFAULT 1,
    supersedes      TEXT,
    source_refs     TEXT DEFAULT '[]',
    schema_version  INTEGER DEFAULT 1,
    created_at      REAL NOT NULL,
    base_trust      REAL DEFAULT 0.7,
    generation      INTEGER DEFAULT 0,
    result_confidence REAL,
    result_attempts   INTEGER,
    conditions      TEXT DEFAULT '[]',
    valid_while     TEXT,
    expiry          REAL,
    owner           TEXT,
    meta            TEXT DEFAULT '{}',
    valid_from      REAL,             -- CAP-C5: bi-temporal valid-time lower bound
    valid_to        REAL,             -- CAP-C5: bi-temporal valid-time upper bound
    superseded_by   TEXT              -- CAP-C5: chunk_id of the honest replacement
);

-- Reference integrity
CREATE TABLE tombstones (
    chunk_id        TEXT PRIMARY KEY,
    forward_ref     TEXT,
    tombstoned_at   REAL NOT NULL,
    expires_at      REAL NOT NULL
);

-- Graph engineering: typed, directed relationships between chunks (§4g)
CREATE TABLE chunk_edges (
    edge_id         TEXT PRIMARY KEY,
    src_chunk_id    TEXT NOT NULL,
    dst_chunk_id    TEXT NOT NULL,
    edge_type       TEXT NOT NULL,
    weight          REAL NOT NULL DEFAULT 1.0,
    created_at      REAL NOT NULL,
    created_by      TEXT,
    UNIQUE(src_chunk_id, dst_chunk_id, edge_type)
);

CREATE INDEX idx_chunk_edges_src ON chunk_edges(src_chunk_id);
CREATE INDEX idx_chunk_edges_dst ON chunk_edges(dst_chunk_id);

-- Agent-to-agent signals
CREATE TABLE whispers (
    whisper_id      TEXT PRIMARY KEY,
    pipeline_id     TEXT,
    from_agent      TEXT NOT NULL,
    target          TEXT NOT NULL,
    whisper_type    TEXT NOT NULL,
    payload         TEXT NOT NULL,
    confidence      REAL NOT NULL,
    ref             TEXT,
    created_at      REAL NOT NULL,
    expires_at      REAL NOT NULL
);

-- Recent ref resolution
CREATE TABLE turn_records (
    turn_id         TEXT PRIMARY KEY,
    agent_id        TEXT NOT NULL,
    pipeline_id     TEXT,
    task            TEXT NOT NULL,
    slot            TEXT NOT NULL,
    result          TEXT NOT NULL,
    result_full     TEXT NOT NULL,
    created_at      REAL NOT NULL,
    expires_at      REAL NOT NULL
);

-- Audit trail
CREATE TABLE conscious_log (
    log_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_id        TEXT NOT NULL,
    pipeline_id     TEXT,
    snapshot_hash   TEXT NOT NULL,
    snapshot_json   TEXT NOT NULL,
    logged_at       REAL NOT NULL
);

-- Cost tracking
CREATE TABLE cost_log (
    turn_id         TEXT PRIMARY KEY,
    pipeline_id     TEXT,
    agent_id        TEXT NOT NULL,
    model           TEXT NOT NULL,
    input_tokens    INTEGER NOT NULL,
    output_tokens   INTEGER NOT NULL,
    cache_read_tokens INTEGER DEFAULT 0,
    cost_usd        REAL NOT NULL,
    latency_ms      INTEGER,
    logged_at       REAL NOT NULL
);

-- Indexes
CREATE INDEX idx_chunks_pipeline ON chunks(pipeline_id, scope, zone);
CREATE INDEX idx_chunks_layer ON chunks(layer);
CREATE INDEX idx_chunks_created ON chunks(created_at);
CREATE INDEX idx_whispers_target ON whispers(target, expires_at);
CREATE INDEX idx_whispers_pipeline ON whispers(pipeline_id, expires_at);
CREATE INDEX idx_turns_agent ON turn_records(agent_id, pipeline_id);
CREATE INDEX idx_conscious_agent ON conscious_log(agent_id, logged_at);
CREATE INDEX idx_cost_pipeline ON cost_log(pipeline_id, logged_at);

-- PRAGMA settings (applied on connection)
-- PRAGMA journal_mode=WAL;
-- PRAGMA synchronous=NORMAL;
-- PRAGMA foreign_keys=ON;
-- PRAGMA cache_size=-64000;
CREATE TABLE decisions (              -- spec 4h, typed decision contract
    decision_id       TEXT PRIMARY KEY,
    schema_id         TEXT NOT NULL,
    schema_version    INTEGER NOT NULL DEFAULT 1,
    slot              TEXT NOT NULL,
    pipeline_id       TEXT,
    agent_id          TEXT,
    options           TEXT NOT NULL DEFAULT '[]',   -- JSON array
    choice            TEXT NOT NULL DEFAULT 'null', -- JSON scalar or object,
                                                    -- so a bool stays a bool
    probs             TEXT NOT NULL DEFAULT '{}',   -- JSON object
    confidence        REAL NOT NULL,
    confidence_source TEXT NOT NULL DEFAULT 'self_reported',
    backend           TEXT NOT NULL DEFAULT 'unknown',
    state_hash        TEXT NOT NULL DEFAULT '',
    chunk_ids         TEXT NOT NULL DEFAULT '[]',   -- JSON array
    turn_id           TEXT,
    outcome_id        TEXT,
    rationale         TEXT,                          -- commentary, never ranked on
    created_at        REAL NOT NULL
);
CREATE INDEX idx_decisions_schema_slot ON decisions(schema_id, slot, created_at);
CREATE INDEX idx_decisions_state_hash  ON decisions(state_hash);
CREATE INDEX idx_decisions_pipeline    ON decisions(pipeline_id, created_at);
```

---

## 8. Chunker Dispatch (normative)

```
Input: raw content string + chunk_type hint

Detection (when chunk_type = "auto"):
  starts with '{' or '[' and valid JSON  → json
  starts with 'def ' or 'class ' or '```' → code
  contains '|' with repeated pattern     → table
  otherwise                              → prose

Strategies:
  prose:  sentence boundary splitting, max 200 tok per chunk
  json:   split by top-level keys, each key-value = one chunk
          if value > 200 tok: recurse one level
  code:   split by function/class boundary
          if no boundary found: split at line 30
  table:  split by row groups of 5 rows
          keep header row in each chunk

Output: list[str] of content pieces
Each piece becomes one SubconsciousChunk.
```

---

## 9. Provider Support Tiers

Based on Codex's parity harness recommendation.

```
Tier 1 — Fully supported at launch
  Criteria: passes all 6 parity checks below
  Providers: Anthropic (Claude), OpenAI (GPT/o-series)

Tier 2 — Supported, some features not guaranteed
  Criteria: passes checks 1-3
  Providers: Gemini, Mistral, Cohere, Ollama

Experimental — Adapter present, behavior normalizing
  Criteria: adapter exists, check 1 passes
  Providers: any community-contributed adapter

Parity check matrix (all providers run same harness):
  1. Basic blocking call — context injection + clean response
  2. Streaming — ordered delivery, matches non-stream output
  3. ncp_fetch tool loop — call executes, result reinserted, model continues
  4. Error semantics — timeout, malformed result, no-result all handled
  5. Bounded context — NCP vs naive history size comparison
  6. Restart persistence — write, restart, retrieve expected context
```

---

## 10. Config File Spec

```toml
# .ncp/config.toml

[store]
type = "sqlite"      # Default runtime; pgvector is also fully implemented
                     # "redis" is accepted but raises NotImplementedError
path = ".ncp/store.db"

[pipeline]
default_ttl_hours = 24
max_working_chunks = 500
gc_threshold = 400
cold_start_retry = 2

[budget]
max_tokens_per_call = 4000
warn_at_ratio = 0.70
critical_at_ratio = 0.85
# pipeline_budget_usd = 5.00   # CAP-E2; unset (default) disables the governor
budget_warn_fraction = 0.8     # CAP-E2
budget_enforcement = "warn"    # CAP-E2: off | warn | block
adaptive_budget_enabled = true         # CAP-C6: on by default
adaptive_budget_floor_tokens = 300     # CAP-C6
adaptive_budget_ceiling_tokens = 2000  # CAP-C6
adaptive_allow_expand = false          # CAP-C6: true lets adaptation exceed context_token_budget

[tiering]
tier_hints_enabled = true      # CAP-E3

[drift]
drift_computed_enabled = false  # CAP-T5: opt-in; see §4e
drift_window_turns = 5          # CAP-T5
drift_use_embeddings = false    # CAP-T5: optional local-embedding blend

[decisions]                        # spec 4h: typed decision contract
enabled = true                     # gates the typed path; legacy record still works
escalate_min_confidence = 0.55     # advisory floor; retune from a measured run
precedent_min_confidence = 0.60    # floor for suggested_choice, when no outcome is linked
surface_joint_confidence = false   # default off: no change to injected pidgin
dual_write_chunks = false          # default off: mirroring changes retrieval ranking
strict_registered_schemas = false  # true rejects unregistered schema_ids at record
max_evidence = 12                  # clamp on compile's k

[decision_schemas]                 # optional inline registry, overlays the
                                   # built-ins and .ncp/decision_schemas.json
# "team.route" = { choice_type = "enum", options = ["fast", "thorough"] }

[chunking]
default_type = "auto"

[whispers]
default_ttl_seconds = 1800
max_per_drain = 3
min_confidence = 0.60

[notify]                 # push delivery (doorbell only), see section 4i
enabled = true
backend = "auto"         # auto | memory | redis
max_subscribers = 64     # concurrent GET /events streams
max_wait_seconds = 60    # ceiling for ncp_wait_whispers
poll_interval_seconds = 2.0  # in-process backend only: re-peek the store so other processes' whispers are found; 0 = off, min 0.25

[tasks]                  # leased task ledger (ncp_task), see section 4j
enabled = false          # opt-in; ncp_task hidden when false or tools.profile != "full"
default_lease_seconds = 300
max_lease_seconds = 3600
default_max_attempts = 3
stale_open_seconds = 1800  # reserved for the overview attention threshold

[observability]
log_level = "info"
log_format = "pretty"    # pretty | json
cost_tracking = true

[providers.pricing]
"claude-sonnet-4-20250514" = { input = 3.00, output = 15.00, cache_read = 0.30 }
"claude-haiku-4-5-20251001" = { input = 0.80, output = 4.00, cache_read = 0.08 }
"gpt-4o" = { input = 2.50, output = 10.00, cache_read = 1.25 }
"gpt-4o-mini" = { input = 0.15, output = 0.60, cache_read = 0.075 }

# Priority: code args > env vars > .ncp/config.toml > defaults
# NCP_STORE_PATH, NCP_LOG_LEVEL, NCP_REDIS_URL
```

Explicit note in docs and CLI:
`redis` store type is accepted for forward compatibility but raises
`NotImplementedError` with an upgrade path message. `pgvector` is fully
implemented (see `store.type = "pgvector"`).

---

## 11. Dogfood Architecture (from Codex's runtime doc)

The canonical dogfood topology for validating NCP against itself:

```
Claude (planner) \
Codex (executor)  → NCP MCP server (stdio) → SQLite .ncp/store.db
OpenCode (critic) /

One NCP authority. One shared memory substrate.
Agents do not own separate stores.
```

Dogfood phases:
```
Phase 1: base loop (ncp_get_context, ncp_write_memory, ncp_emit_whisper, ncp_post_turn)
Phase 2: restart persistence proof
Phase 3: ncp_fetch added to one canonical host path
Phase 4: provider parity rotation (Claude/Codex/OpenCode assignments rotated)
```

This is the strongest launch narrative:
"NCP coordinates its own multi-provider implementation workflow."

---

## 12. Softened Promise Language (normative for all docs)

Per Codex's outside review, these replacements are mandatory in all user-facing copy:

| Strong (removed) | Defensible (use this) |
|------------------|----------------------|
| "Flat token cost regardless of pipeline depth" | "Token cost remains bounded as pipeline depth grows" |
| "Every agent gets exactly what it needs" | "Every agent gets a compact, relevance-filtered working context" |
| "Goal change broadcast across all agents instantly" | "Goal changes propagate across active agents on the next turn boundary" |
| "Streaming support for all major providers" | "Streaming supported on Tier 1 providers (Claude, GPT); Tier 2 adapters vary" |
| "Zero new infrastructure required" | "No external infrastructure required — SQLite only" |
