"""Message schemas for each Kafka topic.

chunks       -> Chunk
raw-facts    -> RawFactsMessage   (LLM output, not validated yet)
valid-facts  -> ValidFact         (validated + normalized, ready for Neo4j)
dlq          -> RejectedFact      (failed validation, with a reason)
"""
from typing import Literal

from pydantic import BaseModel, Field

EntityType = Literal[
    "ThreatActor", "Malware", "Tool", "Technique", "Vulnerability", "Sector", "Country",
]
Predicate = Literal["USES", "EXPLOITS", "TARGETS", "ATTRIBUTED_TO"]

# Allowed (subject_type, object_type) pairs for each predicate.
# Shared by the prompt (so the LLM knows the rules) and the validator (which enforces them).
ALLOWED_TYPES: dict[str, set[tuple[str, str]]] = {
    "USES": {(s, o) for s in ("ThreatActor", "Malware", "Tool") for o in ("Malware", "Tool", "Technique")},
    "EXPLOITS": {(s, "Vulnerability") for s in ("ThreatActor", "Malware", "Tool")},
    "TARGETS": {(s, o) for s in ("ThreatActor", "Malware") for o in ("Sector", "Country")},
    "ATTRIBUTED_TO": {("ThreatActor", "Country"), ("Malware", "ThreatActor"), ("Tool", "ThreatActor")},
}


class Chunk(BaseModel):
    report_id: str
    chunk_id: str
    seq: int
    source_url: str
    title: str = ""
    text: str


class ExtractedFact(BaseModel):
    """One fact as returned by the LLM. Also used as the JSON schema we force the LLM to follow."""
    subject: str
    subject_type: EntityType
    predicate: Predicate
    object: str
    object_type: EntityType
    evidence_quote: str = Field(description="Exact sentence or phrase copied verbatim from the text")
    confidence: float = Field(ge=0.0, le=1.0)


class ExtractionResult(BaseModel):
    facts: list[ExtractedFact]


class RawFactsMessage(BaseModel):
    report_id: str
    chunk_id: str
    source_url: str
    title: str = ""
    model: str
    prompt_version: str
    chunk_text: str              # needed by the validator to check evidence quotes
    facts: list[ExtractedFact] = []
    parse_error: str | None = None   # set when the LLM output could not be parsed
    raw_output: str | None = None    # original LLM output, only kept when parsing failed
    from_cache: bool
    llm_latency_ms: float | None = None


class ValidFact(BaseModel):
    fact_id: str
    evidence_id: str
    subject_id: str
    subject_name: str
    subject_type: EntityType
    subject_attack_id: str | None = None
    predicate: Predicate
    object_id: str
    object_name: str
    object_type: EntityType
    object_attack_id: str | None = None
    quote: str
    confidence: float
    # provenance
    report_id: str
    report_title: str = ""
    chunk_id: str
    source_url: str
    model: str
    prompt_version: str
    rules_version: str


class RejectedFact(BaseModel):
    reason: str                  # machine-readable code, e.g. "quote_not_found"
    detail: str
    report_id: str
    chunk_id: str
    model: str
    prompt_version: str
    rules_version: str
    fact: dict                   # the original (possibly malformed) fact
