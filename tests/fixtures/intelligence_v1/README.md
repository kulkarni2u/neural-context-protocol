# intelligence_v1

The contract between NCP and its orchestrator (Sarathi) for phases 7 to 9, as
files both sides test against. [docs/intelligence](../../../docs/intelligence/README.md)
says how the records travel and what each field means.

| File | What it holds |
|---|---|
| `manifest.json` | the kinds with their versions, the scenarios, what is reserved, and the SHA-256 of every other data file |
| `retrieval.v1.schema.json`, `outcome.v1.schema.json` | JSON Schema of the two records |
| `records.json` | single records: accepted, refused by the schema or the scope, and refused by rules a schema cannot express |
| `f01_baseline.json` | F01: one attempt, its duplicates, and what contradicts it |
| `f02_missing_input.json` | F02: a declared input never fills in for one that was not recorded |
| `f03_replacement.json` | F03: a contract is replaced by another with the same revision number |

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

`finding`, `verification` (phase 8), `proposal` and `decision` (phase 9), and
the scenarios F04 to F06 are reserved names. Until they have a schema, a record
of such a kind is refused with `unknown_kind`.
