"""Deterministic identifiers.

Every ID is a hash of the content that defines the object. Processing the same input twice
therefore produces the same IDs, which makes Neo4j MERGE idempotent.
"""
import hashlib
import re

_SEP = "\x1f"  # unit separator, cannot appear in normal text


def _hash(*parts: str) -> str:
    return hashlib.sha256(_SEP.join(parts).encode("utf-8")).hexdigest()


def normalize_name(name: str) -> str:
    """Lowercase, trim and collapse whitespace. Used as a lookup key, not for display."""
    return re.sub(r"\s+", " ", name).strip().casefold()


def report_id(source_url: str) -> str:
    return _hash("report", source_url)[:16]


def chunk_id(report_id_: str, seq: int) -> str:
    return f"{report_id_}:{seq:04d}"


def cache_key(report_id_: str, chunk_id_: str, model: str, prompt_version: str) -> str:
    """Key of the stored LLM output. Same chunk + model + prompt => same stored answer."""
    return "llm:" + _hash(report_id_, chunk_id_, model, prompt_version)


def entity_id(entity_type: str, canonical_name: str) -> str:
    return _hash("entity", entity_type, normalize_name(canonical_name))[:24]


def fact_id(subject_id: str, predicate: str, object_id: str) -> str:
    return _hash("fact", subject_id, predicate, object_id)[:24]


def evidence_id(fact_id_: str, report_id_: str, chunk_id_: str, model: str, prompt_version: str) -> str:
    return _hash("evidence", fact_id_, report_id_, chunk_id_, model, prompt_version)[:24]
