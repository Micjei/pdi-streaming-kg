"""Validator: checks raw facts, normalizes entity names, routes to `valid-facts` or `dlq`.

Checks, in order (the first failing check is the rejection reason):
  unparseable_output     the LLM output was not valid JSON for the schema
  generic_entity         subject/object is a generic phrase ("threat actors") or a report author
  type_pair_not_allowed  e.g. Malware -EXPLOITS-> Technique
  quote_not_found        the evidence quote is not in the chunk text (likely hallucinated)
  technique_not_in_attack, invalid_cve, sector_not_in_list   object/subject failed normalization
  self_reference         subject and object resolve to the same entity

Rules r2 (RULES_VERSION=r2) add what the hand-labelled sample showed r1 misses:
  descriptive_name       an actor described instead of named ("Chinese MSS-affiliated actors",
                         "Iranian Government-Sponsored APT", the type name "ThreatActor")
  api_or_command         a Windows API function or command line given as a Tool/Malware
  file_name              a bare file name given as a Tool/Malware ("update.dll", "ld.txt")
  ...and, before alias lookup, a file extension of a known tool is dropped ("AnyDesk.exe" -> AnyDesk)

The rules version is chosen by the RULES_VERSION environment variable (default r1) and is stored
with every fact and rejection; the reprocessing experiment replays `raw-facts` with r2.
"""
import os
import re
from collections import Counter

from .checks import (canonical_country, canonical_sector, is_cve, is_generic, quote_in_text,
                     resolve_alias)
from .config import settings
from .ids import entity_id, evidence_id, fact_id
from .kafka_utils import decode, make_consumer, make_producer, produce_model, run_consumer
from .observability import incr, setup_logging
from .schemas import ALLOWED_TYPES, ExtractedFact, RawFactsMessage, RejectedFact, ValidFact

log = setup_logging("validator")
RULES_VERSION = os.environ.get("RULES_VERSION", "r1")
R2 = RULES_VERSION >= "r2"

# --- r2 helpers ---------------------------------------------------------------------------------
_DESCRIPTIVE = re.compile(r"\b(actors?|hackers?|operators?|affiliates?|apt|threat ?actor|group of)\b", re.I)
_API = re.compile(r"^(Get|Set|Create|Open|Read|Write|Reg|Nt|Zw|Virtual|Load|Find|Invoke)[A-Z]\w*[WA]?$|^[a-z]+\.exe\s+/|^cmd\s+/c", re.I)
_FILE = re.compile(r"^[\w\-. ]+\.(dll|txt|xml|msi|bat|ps1|vbs|js|zip|rar|log|tmp|dat|cfg)$", re.I)
_EXE = re.compile(r"\.(exe|dll)$", re.I)


def _r2_name_checks(name: str, etype: str) -> str:
    """Return the name to normalize (extension dropped for a known tool) or raise Rejected."""
    if etype == "ThreatActor" and not resolve_alias(name, etype) and (
            _DESCRIPTIVE.search(name) or name.replace(" ", "").lower() == "threatactor"):
        raise Rejected("descriptive_name", name)
    if etype in ("Tool", "Malware"):
        if _API.search(name):
            raise Rejected("api_or_command", name)
        stem = _EXE.sub("", name)
        if stem != name and resolve_alias(stem, etype):
            return stem                       # "AnyDesk.exe" -> "AnyDesk"
        if _FILE.match(name):
            raise Rejected("file_name", name)
    return name


class Rejected(Exception):
    def __init__(self, reason: str, detail: str):
        super().__init__(reason)
        self.reason, self.detail = reason, detail


def normalize_entity(name: str, etype: str) -> tuple[str, str, str | None]:
    """Return (entity_id, display_name, attack_id) or raise Rejected."""
    name = name.strip()
    if R2:
        name = _r2_name_checks(name, etype)
    if etype in ("ThreatActor", "Malware", "Tool"):
        hit = resolve_alias(name, etype)
        if hit:   # known to ATT&CK -> canonical name, so all aliases map to one node
            return entity_id(etype, hit["canonical"]), hit["canonical"], hit["attack_id"]
        return entity_id(etype, name), name, None   # unknown names are allowed (new entity)
    if etype == "Technique":
        hit = resolve_alias(name, etype)
        if not hit:
            raise Rejected("technique_not_in_attack", name)
        return entity_id(etype, hit["attack_id"]), hit["canonical"], hit["attack_id"]
    if etype == "Vulnerability":
        if not is_cve(name):
            raise Rejected("invalid_cve", name)
        return entity_id(etype, name.upper()), name.upper(), None
    if etype == "Sector":
        sector = canonical_sector(name)
        if not sector:
            raise Rejected("sector_not_in_list", name)
        return entity_id(etype, sector), sector, None
    country = canonical_country(name)   # Country: normalized, never rejected
    return entity_id(etype, country), country, None


def validate(fact: ExtractedFact, raw: RawFactsMessage) -> ValidFact:
    for name in (fact.subject, fact.object):
        if is_generic(name):
            raise Rejected("generic_entity", name)
    if (fact.subject_type, fact.object_type) not in ALLOWED_TYPES[fact.predicate]:
        raise Rejected("type_pair_not_allowed", f"{fact.subject_type} -{fact.predicate}-> {fact.object_type}")
    if not quote_in_text(fact.evidence_quote, raw.chunk_text):
        raise Rejected("quote_not_found", fact.evidence_quote[:200])

    s_id, s_name, s_attack = normalize_entity(fact.subject, fact.subject_type)
    o_id, o_name, o_attack = normalize_entity(fact.object, fact.object_type)
    if s_id == o_id:
        raise Rejected("self_reference", s_name)

    f_id = fact_id(s_id, fact.predicate, o_id)
    return ValidFact(
        fact_id=f_id,
        evidence_id=evidence_id(f_id, raw.report_id, raw.chunk_id, raw.model, raw.prompt_version),
        subject_id=s_id, subject_name=s_name, subject_type=fact.subject_type, subject_attack_id=s_attack,
        predicate=fact.predicate,
        object_id=o_id, object_name=o_name, object_type=fact.object_type, object_attack_id=o_attack,
        quote=fact.evidence_quote, confidence=fact.confidence,
        report_id=raw.report_id, report_title=raw.title, chunk_id=raw.chunk_id, source_url=raw.source_url,
        model=raw.model, prompt_version=raw.prompt_version, rules_version=RULES_VERSION,
    )


def main() -> None:
    producer = make_producer()
    consumer = make_consumer(settings.group_validator, [settings.topic_raw_facts])
    totals: Counter = Counter()
    log.info("rules=%s", RULES_VERSION)

    def reject(raw: RawFactsMessage, reason: str, detail: str, fact: dict) -> None:
        produce_model(producer, settings.topic_dlq, raw.report_id, RejectedFact(
            reason=reason, detail=detail, report_id=raw.report_id, chunk_id=raw.chunk_id,
            model=raw.model, prompt_version=raw.prompt_version, rules_version=RULES_VERSION, fact=fact))
        totals[reason] += 1
        incr(f"rejected_{reason}")

    def handle(msg) -> None:
        raw = RawFactsMessage.model_validate(decode(msg))
        if raw.parse_error:
            reject(raw, "unparseable_output", raw.parse_error, {"raw_output": raw.raw_output})
            return
        ok = 0
        for fact in raw.facts:
            try:
                valid = validate(fact, raw)
            except Rejected as r:
                reject(raw, r.reason, r.detail, fact.model_dump())
                continue
            # key = subject_id: all facts about one entity go to one partition, in order
            produce_model(producer, settings.topic_valid_facts, valid.subject_id, valid)
            ok += 1
        totals["valid"] += ok
        incr("facts_valid", ok)
        log.info("%s valid=%d rejected=%d | totals %s", raw.chunk_id, ok, len(raw.facts) - ok, dict(totals))

    run_consumer(consumer, handle, producer, stage="validator")


if __name__ == "__main__":
    main()
