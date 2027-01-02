# intelligence_v1

The contract between NCP and its orchestrator (Sarathi) for phases 7 to 9, as
files both sides test against. [docs/intelligence](../../../docs/intelligence/README.md)
says how the records travel and what each field means.

| File | What it holds |
|---|---|
| `manifest.json` | the kinds with their versions, the scenarios, and the SHA-256 of every other data file |
| `retrieval.v1.schema.json`, `outcome.v1.schema.json` | JSON Schema of the two records |
| `records.json` | single records: accepted, refused by the schema or the scope, and refused by rules a schema cannot express |
| `f01_baseline.json` | F01: one attempt, its duplicates, and what contradicts it |
| `f02_missing_input.json` | F02: a declared input never fills in for one that was not recorded |
| `f03_replacement.json` | F03: a contract is replaced by another with the same revision number |
| `finding.v1.schema.json`, `verification.v1.schema.json` | JSON Schema of the two records of phase 8 |
| `findings.json` | requests and answers: authorized, denied, expired, unresolved, stale, and what a verification is refused for |
| `f04_conflict.json` | F04: two reports of one source, 250 against 500, and who may settle it |
| `f05_revocation.json` | F05: a finding is withdrawn after a client has cached it; another workspace |
| `proposal.v1.schema.json`, `decision.v1.schema.json`, `policy_event.v1.schema.json` | JSON Schema of the three records of phase 9 |
| `f06_policy_change.json` | F06: three independent incidents give one draft; an edit while its first version runs, the rollback of that one, a refused activation, and lost evidence |
| `proposals.json` | test vectors of the digest, and what a decision or an event is refused for |

## How to use them

Copy the folder at a commit of this repository, note that commit, and check the
hashes in `manifest.json`. All ids, numbers and texts are made up.

- `records.json`: `error` is the code to answer with. `scope` is that of the
  connection that hands the record in.
  A reader may split `invalid_record` into finer codes of its own.
- F01: hand in `deliveries` in that order to an empty ledger.
- F02: `null` in `live_inputs` means that nobody could read the value.
- F03: `S1` and `S2` stand for the `contract_set_id` at that point. They are
  opaque; compare them for equality only.

- `findings.json`, F04 and F05: `steps`, in order. One with a `request` is what a client
  sends as `principal` and what NCP answers, over the
  [lifecycle contract](../../../docs/intelligence/findings.md); one without says what
  happened meanwhile. `then` is what the client may do after it: `verify` (check the sources
  itself), `use`, or `stop`. To test a client, answer its requests with the responses.
  Tests here run the same steps against the service; ids and times are replaced by
  readable ones. `python tests/lifecycle/finding_scenarios.py` writes them.
- F06: `steps`, in order. Each is a `call` of the [policy service](../../../docs/intelligence/policy.md)
  by `principal`, with what it was `given` and its `answer`. `then` is what may run after it.
- `proposals.json`: every vector has the `payload`, the exact `canonical` text, and its
  `sha256`. Every case is one `record` that is sent after what `given` says; `then` is what may run
  after it. `python tests/policy/policy_scenarios.py` writes this file and F06.

## Versions

A file in this folder changes only until the first release that contains it.
After that:

- a new optional field raises `fixture_version`; readers ignore what they do
  not know, so `schema_version` stays 1;
- anything else gets a new `schema_version`, a new schema file beside the old
  one, and a new folder for the scenarios. A reader refuses a version it does
  not know with `unsupported_major_version`.

| `fixture_version` | Change |
|---|---|
| 1 | `retrieval.v1`, `outcome.v1`, F01, F02, F03 |
| 2 | `finding.v1`, `verification.v1`, `findings.json`, F04, F05. The case `reserved_kind` in `records.json` is now about `proposal`. Nothing else in version 1 changed |
| 3 | `proposal.v1`, `decision.v1`, `policy_event.v1`, `proposals.json`, F06. Nothing is reserved any more; `reserved_kind` in `records.json` and `findings.json` is now about `not_a_kind` |

A record of a kind that is not in the manifest is refused with `unknown_kind`.
