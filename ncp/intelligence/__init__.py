"""Records that NCP and Sarathi exchange about retrieval, its results and findings (experimental).

The first two need ``[intelligence]``, the other two ``[lifecycle] verified_findings``.
``docs/intelligence`` is the contract; ``tests/fixtures/intelligence_v1/`` has its JSON schemas and examples.
"""

from ncp.intelligence.records import (
    KINDS,
    RESERVED_KINDS,
    SCHEMA_VERSION,
    AnyRecord,
    FindingRecord,
    FindingState,
    Outcome,
    OutcomeRecord,
    RecordError,
    Retrieval,
    RetrievalRecord,
    RetrievedItem,
    Verification,
    VerificationRecord,
    parse_record,
)

__all__ = [
    "KINDS", "RESERVED_KINDS", "SCHEMA_VERSION", "AnyRecord", "FindingRecord", "FindingState", "Outcome",
    "OutcomeRecord", "RecordError", "Retrieval", "RetrievalRecord", "RetrievedItem", "Verification", "VerificationRecord", "parse_record",
]
