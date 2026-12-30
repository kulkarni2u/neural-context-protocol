"""Records that NCP and Sarathi exchange about retrieval and its results (experimental).

Off unless ``[intelligence]`` is enabled. ``docs/intelligence/README.md`` is the
contract; ``tests/fixtures/intelligence_v1/`` has its JSON schemas and examples.
"""

from ncp.intelligence.records import (
    KINDS,
    RESERVED_KINDS,
    SCHEMA_VERSION,
    Outcome,
    OutcomeRecord,
    RecordError,
    Retrieval,
    RetrievalRecord,
    RetrievedItem,
    parse_record,
)

__all__ = [
    "KINDS", "RESERVED_KINDS", "SCHEMA_VERSION", "Outcome", "OutcomeRecord", "RecordError", "Retrieval",
    "RetrievalRecord", "RetrievedItem", "parse_record",
]
