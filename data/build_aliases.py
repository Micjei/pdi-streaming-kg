"""Builds the alias table from MITRE ATT&CK (Enterprise) STIX data.

The table maps every known name/alias (normalized) to one canonical entity:
  "fancy bear" -> {"canonical": "APT28", "type": "ThreatActor", "attack_id": "G0007"}
  "t1059.001"  -> {"canonical": "PowerShell", "type": "Technique", "attack_id": "T1059.001"}

Output: data/aliases.json
Raw download is cached in data/raw/ (gitignored, ~50 MB).

Usage (from the project root):
  .venv/bin/python data/build_aliases.py
"""
import json
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline.ids import normalize_name  # noqa: E402

STIX_URL = ("https://raw.githubusercontent.com/mitre-attack/attack-stix-data/"
            "master/enterprise-attack/enterprise-attack.json")
DATA = Path(__file__).resolve().parent
RAW = DATA / "raw" / "enterprise-attack.json"
OUT = DATA / "aliases.json"

# STIX object type -> our entity type, and which fields carry aliases
TYPE_MAP = {
    "intrusion-set": ("ThreatActor", "aliases"),
    "malware": ("Malware", "x_mitre_aliases"),
    "tool": ("Tool", "x_mitre_aliases"),
    "attack-pattern": ("Technique", None),
}


def download() -> dict:
    if not RAW.exists():
        RAW.parent.mkdir(parents=True, exist_ok=True)
        print(f"Downloading {STIX_URL} ...")
        with httpx.stream("GET", STIX_URL, timeout=120, follow_redirects=True) as r:
            r.raise_for_status()
            with RAW.open("wb") as f:
                for chunk in r.iter_bytes():
                    f.write(chunk)
    return json.loads(RAW.read_text(encoding="utf-8"))


def attack_id(obj: dict) -> str | None:
    for ref in obj.get("external_references", []):
        if ref.get("source_name") == "mitre-attack":
            return ref.get("external_id")
    return None


def build(bundle: dict) -> tuple[dict, list, Counter, str]:
    aliases: dict[str, dict] = {}
    conflicts: list[dict] = []
    counts: Counter = Counter()
    version = ""

    for obj in bundle["objects"]:
        if obj.get("type") == "x-mitre-collection":
            version = obj.get("x_mitre_version", "")
        if obj.get("type") not in TYPE_MAP or obj.get("revoked") or obj.get("x_mitre_deprecated"):
            continue
        etype, alias_field = TYPE_MAP[obj["type"]]
        canonical = obj["name"]
        aid = attack_id(obj)
        entry = {"canonical": canonical, "type": etype, "attack_id": aid}
        counts[etype] += 1

        names = {canonical, *(obj.get(alias_field, []) if alias_field else [])}
        if aid:
            names.add(aid)  # e.g. "G0007", "S0154", "T1059.001"
        for name in names:
            key = normalize_name(name)
            existing = aliases.get(key)
            if existing is None:
                aliases[key] = entry
            elif existing["attack_id"] != aid:
                # same alias used for two different entities -> keep the first, report it
                conflicts.append({"alias": name, "kept": existing, "dropped": entry})
    return aliases, conflicts, counts, version


def main() -> None:
    bundle = download()
    aliases, conflicts, counts, version = build(bundle)
    OUT.write_text(json.dumps({
        "source": STIX_URL,
        "attack_version": version,
        "built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "aliases": aliases,
        "conflicts": conflicts,
    }, indent=1, ensure_ascii=False), encoding="utf-8")

    print(f"ATT&CK version {version}")
    print("entities:", dict(counts))
    print(f"aliases: {len(aliases)}, conflicts: {len(conflicts)}")
    for key in ["apt28", "fancy bear", "lazarus group", "cobalt strike", "powershell", "t1059.001"]:
        print(f"  {key!r:>16} -> {aliases.get(key)}")
    print(f"written to {OUT}")


if __name__ == "__main__":
    main()
