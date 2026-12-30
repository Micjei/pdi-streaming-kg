"""LLM client and extraction prompt.

Talks to the Ollama /api/chat endpoint. The mock LLM (step 6) exposes the same endpoint,
so switching between them only changes LLM_BASE_URL.

The prompt is versioned: any change to SYSTEM_PROMPT or build_user_prompt() must bump
PROMPT_VERSION, because the version is part of the cache key and of the provenance.
"""
import hashlib
import json
import time
from dataclasses import dataclass

import httpx
from pydantic import ValidationError

from .checks import SECTORS
from .config import settings
from .schemas import ALLOWED_TYPES, ExtractionResult

PROMPT_VERSION = "v2"

_RULES = "\n".join(
    f"- {pred}: " + ", ".join(sorted(f"{s} -> {o}" for s, o in pairs))
    for pred, pairs in ALLOWED_TYPES.items()
)

SYSTEM_PROMPT = f"""You extract facts from cyber threat intelligence reports for a knowledge graph.

Entity types:
- ThreatActor: a NAMED threat group (e.g. APT28, Lazarus Group, Volt Typhoon, Scattered Spider)
- Malware: NAMED malicious software, including ransomware families (e.g. LummaC2, LockBit, Snake)
- Tool: NAMED legitimate or dual-use software used by attackers (e.g. Cobalt Strike, Mimikatz, PsExec)
- Technique: a MITRE ATT&CK technique ID written in the TEXT (e.g. T1566.001). Only use IDs that appear in the TEXT.
- Vulnerability: a CVE identifier written in the TEXT (e.g. CVE-2023-4966)
- Sector: exactly one of: {", ".join(SECTORS)}
- Country: a country name (e.g. China, Russia, Iran, North Korea, United States)

Relations and the ONLY allowed (subject type -> object type) pairs:
{_RULES}

Meaning of relations:
- USES: the actor/malware/tool uses a malware, tool or technique.
- EXPLOITS: the object is ALWAYS a CVE identifier. Never use EXPLOITS with a technique.
- TARGETS: the actor/malware attacks organizations in a sector or country.
- ATTRIBUTED_TO: only when the TEXT explicitly attributes the actor to a country or the malware/tool to an actor.

Rules:
1. Extract only facts explicitly stated in the TEXT. Do not use outside knowledge.
2. Subject and object must be specific NAMES. If the TEXT only says "threat actors", "cyber actors",
   "the actors", "the malware" or similar without a name, do not use that phrase as an entity.
   When unnamed actors use a technique to deploy or run a named malware, use the malware as the subject.
3. FBI, CISA, NSA and other agencies that wrote the report are NOT entities.
4. Do not extract indicators of compromise (hashes, IP addresses, domains, file names).
5. Use a Sector only if the TEXT names that specific sector. Skip generic phrases like
   "critical infrastructure", "private sector" or "organizations".
6. evidence_quote: copy the shortest exact span of the TEXT (at most 30 words) that states the fact.
   Copy it character by character, do not paraphrase.
7. confidence: 0.9-1.0 if stated directly with both names, 0.5-0.8 if it requires combining two sentences.
8. If the TEXT contains no such facts, return {{"facts": []}}.
"""

# One worked example (few-shot). Small models follow an example much better than rules alone.
_EXAMPLE_TEXT = (
    "Volt Typhoon actors exploited CVE-2023-27997 in FortiGate devices to gain access to networks in the "
    "Energy and Water and Wastewater sectors. Threat actors frequently use spearphishing links [T1566.002]. "
    "The actors used PsExec for lateral movement [T1570]. The authoring agencies assess that Volt Typhoon "
    "is sponsored by the People's Republic of China."
)
_EXAMPLE_ANSWER = ExtractionResult.model_validate({"facts": [
    {"subject": "Volt Typhoon", "subject_type": "ThreatActor", "predicate": "EXPLOITS",
     "object": "CVE-2023-27997", "object_type": "Vulnerability",
     "evidence_quote": "Volt Typhoon actors exploited CVE-2023-27997 in FortiGate devices", "confidence": 1.0},
    {"subject": "Volt Typhoon", "subject_type": "ThreatActor", "predicate": "TARGETS",
     "object": "Energy", "object_type": "Sector",
     "evidence_quote": "to gain access to networks in the Energy and Water and Wastewater sectors", "confidence": 1.0},
    {"subject": "Volt Typhoon", "subject_type": "ThreatActor", "predicate": "TARGETS",
     "object": "Water and Wastewater", "object_type": "Sector",
     "evidence_quote": "to gain access to networks in the Energy and Water and Wastewater sectors", "confidence": 1.0},
    {"subject": "Volt Typhoon", "subject_type": "ThreatActor", "predicate": "USES",
     "object": "PsExec", "object_type": "Tool",
     "evidence_quote": "The actors used PsExec for lateral movement [T1570].", "confidence": 0.7},
    {"subject": "Volt Typhoon", "subject_type": "ThreatActor", "predicate": "USES",
     "object": "T1570", "object_type": "Technique",
     "evidence_quote": "The actors used PsExec for lateral movement [T1570].", "confidence": 0.7},
    {"subject": "Volt Typhoon", "subject_type": "ThreatActor", "predicate": "ATTRIBUTED_TO",
     "object": "China", "object_type": "Country",
     "evidence_quote": "Volt Typhoon is sponsored by the People's Republic of China", "confidence": 1.0},
]}).model_dump_json()
# Note: "Threat actors frequently use spearphishing links [T1566.002]" yields no fact: the subject is unnamed.


def build_user_prompt(title: str, text: str) -> str:
    return f"REPORT TITLE (context only, do not quote): {title}\n\nTEXT:\n{text}"


# ---------------------------------------------------------------------------------------------
# Prompt v1 (superseded by v2, kept for documentation and the v1 vs v2 comparison).
# v1 sent only [system, user] messages, without the few-shot example.
# Trial outputs: experiments/prompt_trials/v1_*.jsonl
#
# SYSTEM_PROMPT_V1 = f"""You extract facts from cyber threat intelligence reports for a knowledge graph.
#
# Entity types:
# - ThreatActor: a named threat group or actor (e.g. APT28, Lazarus Group, Volt Typhoon, a named ransomware affiliate group)
# - Malware: named malicious software, including ransomware families (e.g. LummaC2, LockBit, Emotet)
# - Tool: named legitimate or dual-use software used by attackers (e.g. Cobalt Strike, Mimikatz, PsExec, AnyDesk)
# - Technique: a MITRE ATT&CK technique; use the technique ID if the text gives one (e.g. T1566.001), otherwise its name
# - Vulnerability: a CVE identifier (e.g. CVE-2023-4966)
# - Sector: a targeted industry or sector (e.g. healthcare, energy, government)
# - Country: a country name (e.g. China, United States)
#
# Relations and allowed (subject type -> object type) pairs:
# {_RULES}
#
# Rules:
# 1. Extract only facts explicitly stated in the TEXT. Do not use outside knowledge.
# 2. Subjects and objects must be specific named entities. Never use generic phrases such as
#    "threat actors", "the malware", "attackers" or "victims".
# 3. Do not extract indicators of compromise (hashes, IP addresses, domains, file names).
# 4. evidence_quote must be copied verbatim from the TEXT (a single sentence or shorter).
# 5. confidence is your certainty between 0 and 1 that the fact is stated in the TEXT.
# 6. If the TEXT contains no such facts, return an empty list.
# """
#
# messages_v1 = [
#     {"role": "system", "content": SYSTEM_PROMPT_V1},
#     {"role": "user", "content": build_user_prompt(title, text)},
# ]
# ---------------------------------------------------------------------------------------------


def build_messages(title: str, text: str) -> list[dict]:
    return [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": build_user_prompt("Example advisory", _EXAMPLE_TEXT)},
        {"role": "assistant", "content": _EXAMPLE_ANSWER},
        {"role": "user", "content": build_user_prompt(title, text)},
    ]


def request_key(model: str, messages: list[dict]) -> str:
    """Identifies one LLM request. The recorder stores responses under this key and the mock LLM
    looks them up by it, so any change of model, prompt or chunk text gives a different key."""
    canonical = json.dumps({"model": model, "messages": messages}, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class LLMError(Exception):
    """HTTP error, timeout or rate limit."""

    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status

    @property
    def retryable(self) -> bool:
        """Network errors, timeouts, 429 and 5xx are worth retrying; other 4xx will fail again."""
        return self.status is None or self.status == 429 or self.status >= 500


@dataclass
class LLMResponse:
    content: str                         # raw text returned by the model (stored/recorded as-is)
    result: ExtractionResult | None      # parsed result, None if the output was invalid
    parse_error: str | None
    latency_ms: float
    prompt_tokens: int | None = None
    output_tokens: int | None = None


class LLMClient:
    def __init__(self, base_url: str | None = None, model: str | None = None, timeout: float = 300):
        self.base_url = (base_url or settings.llm_base_url).rstrip("/")
        self.model = model or settings.llm_model
        self._http = httpx.Client(timeout=timeout)

    def extract(self, title: str, text: str) -> LLMResponse:
        payload = {
            "model": self.model,
            "messages": build_messages(title, text),
            "format": ExtractionResult.model_json_schema(),   # structured output: forces this JSON shape
            "stream": False,
            "options": {"temperature": 0.1, "num_ctx": 8192, "num_predict": settings.llm_max_tokens},
        }
        start = time.perf_counter()
        try:
            resp = self._http.post(f"{self.base_url}/api/chat", json=payload)
        except httpx.HTTPError as e:
            raise LLMError(f"{e.__class__.__name__}: {e}") from e
        latency_ms = (time.perf_counter() - start) * 1000
        if resp.status_code != 200:
            raise LLMError(f"HTTP {resp.status_code}: {resp.text[:200]}", status=resp.status_code)

        body = resp.json()
        content = body.get("message", {}).get("content", "")
        try:
            result, error = ExtractionResult.model_validate_json(content), None
        except (ValidationError, json.JSONDecodeError) as e:
            result, error = None, str(e)[:500]
        return LLMResponse(content, result, error, latency_ms,
                           body.get("prompt_eval_count"), body.get("eval_count"))
