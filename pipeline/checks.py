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


_SECTOR_SYNONYMS = {
    "government": "Government Facilities", "government facility": "Government Facilities",
    "healthcare": "Healthcare and Public Health", "health care": "Healthcare and Public Health",
    "healthcare and public health sector": "Healthcare and Public Health",
    "financial": "Financial Services", "finance": "Financial Services", "banking": "Financial Services",
    "it": "Information Technology", "technology": "Information Technology",
    "manufacturing": "Critical Manufacturing", "defense": "Defense Industrial Base",
    "transportation": "Transportation Systems", "water": "Water and Wastewater",
    "telecommunication": "Telecommunications", "telecom": "Telecommunications",
}

_COUNTRY_SYNONYMS = {
    "prc": "China", "people's republic of china": "China",
    "russian federation": "Russia",
    "dprk": "North Korea", "democratic people's republic of korea": "North Korea",
    "islamic republic of iran": "Iran",
    "us": "United States", "u.s.": "United States", "usa": "United States",
    "united states of america": "United States",
    "uk": "United Kingdom", "u.k.": "United Kingdom",
}


def canonical_sector(name: str) -> str | None:
    key = name.strip().casefold().removesuffix(" sector").removesuffix(" sectors")
    return _SECTORS.get(key) or _SECTOR_SYNONYMS.get(key)


def canonical_country(name: str) -> str:
    key = name.strip().translate(_QUOTE_CHARS).casefold()
    return _COUNTRY_SYNONYMS.get(key, name.strip())


def is_generic(name: str) -> bool:
    return normalize_name(name) in GENERIC_NAMES
