"""Records that NCP and Sarathi exchange about retrieval, its results, findings and policies (experimental).

The first two need ``[intelligence]``, the next two ``[lifecycle] verified_findings``, the last three ``[policy]``.
``docs/intelligence`` is the contract; ``tests/fixtures/intelligence_v1/`` has its JSON schemas and examples.
"""

from ncp.intelligence.records import (
    KINDS,
    RESERVED_KINDS,
    SCHEMA_VERSION,
    AnyRecord,
    Decision,
    DecisionRecord,
    FindingRecord,
    FindingState,
    Outcome,
    OutcomeRecord,
    PolicyEvent,
    PolicyEventRecord,
    Proposal,
    ProposalRecord,
    RecordError,
    Retrieval,
    RetrievalRecord,
    RetrievedItem,
    Verification,
    VerificationRecord,
    content_digest,
    parse_record,
)

__all__ = [
    "KINDS", "RESERVED_KINDS", "SCHEMA_VERSION", "AnyRecord", "Decision", "DecisionRecord", "FindingRecord",
    "FindingState", "Outcome", "OutcomeRecord", "PolicyEvent", "PolicyEventRecord", "Proposal", "ProposalRecord", "RecordError",
    "Retrieval", "RetrievalRecord", "RetrievedItem", "Verification", "VerificationRecord", "content_digest", "parse_record",
]
