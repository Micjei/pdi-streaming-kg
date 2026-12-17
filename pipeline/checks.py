"""Fact checks shared by the validator and the prompt-tuning tool."""
import json
import re
from functools import lru_cache
from pathlib import Path

from .ids import normalize_name

ALIASES_PATH = Path(__file__).resolve().parent.parent / "data" / "aliases.json"
_QUOTE_CHARS = str.maketrans({"’": "'", "‘": "'", "“": '"', "”": '"', "–": "-", "—": "-"})
_CVE = re.compile(r"^CVE-\d{4}-\d{4,}$", re.I)


def _canon_text(s: str) -> str:
    """Normalize whitespace and typographic quotes so trivial differences do not fail the check."""
    return re.sub(r"\s+", " ", s.translate(_QUOTE_CHARS)).strip().casefold()


def quote_in_text(quote: str, text: str) -> bool:
    q = _canon_text(quote).rstrip(".")
    return len(q) >= 10 and q in _canon_text(text)


@lru_cache(maxsize=1)
def load_aliases() -> dict[str, dict[str, dict]]:
    """{entity_type: {normalized_alias: {"canonical", "type", "attack_id"}}}"""
    return json.loads(ALIASES_PATH.read_text(encoding="utf-8"))["aliases"]


def resolve_alias(name: str, entity_type: str) -> dict | None:
    """Look up a name among ATT&CK entities of the same type only.

    The type matters: "Snake" is both a malware and an alias of the Turla group.
    Types not covered by ATT&CK (Sector, Country, Vulnerability) always return None.
    """
    return load_aliases().get(entity_type, {}).get(normalize_name(name))


def is_cve(name: str) -> bool:
    return bool(_CVE.match(name.strip()))


# CISA critical infrastructure sectors + a few sectors that appear often in advisories.
SECTORS = [
    "Chemical", "Commercial Facilities", "Communications", "Critical Manufacturing", "Dams",
    "Defense Industrial Base", "Emergency Services", "Energy", "Financial Services",
    "Food and Agriculture", "Government Facilities", "Healthcare and Public Health",
    "Information Technology", "Nuclear", "Transportation Systems", "Water and Wastewater",
    "Education", "Legal", "Non-profit", "Retail", "Telecommunications",
]
_SECTORS = {s.casefold(): s for s in SECTORS}

# Names the LLM must not use as entities: generic descriptions and the report authors.
GENERIC_NAMES = {
    "threat actor", "threat actors", "actor", "actors", "cyber actor", "cyber actors",
    "malicious actor", "malicious actors", "attacker", "attackers", "adversary", "adversaries",
    "hacker", "hackers", "apt", "apt actors", "ransomware actors", "state-sponsored actors",
    "the malware", "malware", "ransomware", "the ransomware", "the tool", "tool", "implant",
    "victim", "victims", "organizations", "unknown",
    "fbi", "cisa", "nsa", "ms-isac", "dc3", "the authoring agencies", "authoring agencies",
}


def canonical_sector(name: str) -> str | None:
    return _SECTORS.get(name.strip().casefold())


def is_generic(name: str) -> bool:
    return normalize_name(name) in GENERIC_NAMES
