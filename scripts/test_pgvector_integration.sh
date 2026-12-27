#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/compose.yaml"
ENGINE="${NCP_CONTAINER_ENGINE:-auto}"
DSN="${NCP_PGVECTOR_DSN:-postgresql://postgres:postgres@127.0.0.1:5432/ncp}"

cd "$ROOT_DIR"

resolve_compose() {
  if [[ "$ENGINE" == "docker" ]]; then
    echo "docker compose"
    return
  fi
  if [[ "$ENGINE" == "podman" ]]; then
    echo "podman compose"
    return
  fi
  if command -v podman >/dev/null 2>&1 && podman info >/dev/null 2>&1; then
    echo "podman compose"
    return
  fi
  if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    echo "docker compose"
    return
  fi
  echo ""
}

COMPOSE_CMD="$(resolve_compose)"
if [[ -z "$COMPOSE_CMD" ]]; then
  echo "No supported container engine found. Install docker or podman, or set NCP_CONTAINER_ENGINE." >&2
  exit 1
fi

STARTED_POSTGRES=0

cleanup() {
  local status=$?
  if [[ "$STARTED_POSTGRES" -eq 1 && "${NCP_KEEP_INFRA:-0}" != "1" ]]; then
    $COMPOSE_CMD -f "$COMPOSE_FILE" down -v >/dev/null 2>&1 || true
  fi
  exit "$status"
}

trap cleanup EXIT

if [[ -x "$ROOT_DIR/.venv/bin/python" ]]; then
  PYTHON="$ROOT_DIR/.venv/bin/python"
else
  PYTHON="python3"
fi

"$PYTHON" - <<'PY'
import importlib.util
import sys

if importlib.util.find_spec("psycopg") is None:
    print("psycopg is not installed. Install neural-context-protocol[pgvector] first.", file=sys.stderr)
    raise SystemExit(1)
PY

echo "Using: $COMPOSE_CMD"
$COMPOSE_CMD -f "$COMPOSE_FILE" down -v >/dev/null 2>&1 || true
$COMPOSE_CMD -f "$COMPOSE_FILE" up -d postgres redis
STARTED_POSTGRES=1

export NCP_RUN_PGVECTOR_INTEGRATION=1
export NCP_PGVECTOR_DSN="$DSN"
export NCP_REDIS_URL="${NCP_REDIS_URL:-redis://127.0.0.1:6379/0}"
export NCP_TASKS_PG_DSN="${NCP_TASKS_PG_DSN:-$DSN}"
export NCP_TASKS_REDIS_URL="${NCP_TASKS_REDIS_URL:-$NCP_REDIS_URL}"

"$PYTHON" - <<'PY'
import os
import sys
import time

import psycopg
import redis

dsn = os.environ.get("NCP_PGVECTOR_DSN", "postgresql://postgres:postgres@127.0.0.1:5432/ncp")
redis_url = os.environ.get("NCP_REDIS_URL", "redis://127.0.0.1:6379/0")
deadline = time.time() + 45
last_errors: list[str] = []
while time.time() < deadline:
    try:
        with psycopg.connect(dsn):
            pass
        redis.from_url(redis_url, decode_responses=True).ping()
        print("pgvector + redis integration targets are ready.")
        raise SystemExit(0)
    except Exception as exc:  # pragma: no cover - readiness loop only
        last_errors = [str(exc)]
        time.sleep(1.5)
print(f"Timed out waiting for Postgres/pgvector + Redis: {last_errors[-1] if last_errors else 'unknown'}", file=sys.stderr)
raise SystemExit(1)
PY

if [[ "$#" -gt 0 ]]; then
  "$PYTHON" -m pytest -p no:cacheprovider "$@"
else
  "$PYTHON" -m pytest -p no:cacheprovider -rs \
    tests/consistency/test_consistency_backends.py \
    tests/insights/test_review_findings.py \
    tests/integration \
    tests/test_async_auto_embed_retrieval.py \
    tests/test_async_calibrate.py \
    tests/test_async_consolidate.py \
    tests/test_async_memoization.py \
    tests/test_async_pgvector_dedup_gc.py \
    tests/test_async_pgvector_store.py \
    tests/test_async_redis_coordination.py \
    tests/test_async_reputation_weighted_retrieval.py \
    tests/test_async_retrieval_mode_validation.py \
    tests/test_async_vector_mode.py \
    tests/test_calibration_concurrency.py \
    tests/test_claim_conflict_dedup.py \
    tests/test_consolidation_versions.py \
    tests/test_decision_pgvector_regressions.py \
    tests/test_dissent_feedback.py \
    tests/test_diversity_limit.py \
    tests/test_improvement_pgvector.py \
    tests/test_is_duplicate_fix.py \
    tests/test_memo_correctness.py \
    tests/test_migrations.py \
    tests/test_ontology_parity.py \
    tests/test_outcome_consolidation_alias.py \
    tests/test_outcome_turn_resolution.py \
    tests/test_overview_postgres.py \
    tests/test_pgvector_bitemporal.py \
    tests/test_pgvector_integration.py \
    tests/test_pgvector_pool.py \
    tests/test_pgvector_recent_turns.py \
    tests/test_psycopg3_upgrade.py \
    tests/test_query_k_semantics.py \
    tests/test_retrieval_feedback.py \
    tests/test_review_stores_and_parity.py \
    tests/test_store_forget_postgres.py \
    tests/test_store_lifecycle_postgres.py \
    tests/test_task_ledger.py \
    tests/test_value_correction_dedup.py
fi
