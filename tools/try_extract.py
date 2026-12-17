"""Prompt-tuning tool: runs the LLM on a few chunks of one report and shows what it extracted.

For every fact it checks whether the evidence quote really is in the text and whether the
entity names are known to MITRE ATT&CK. Results are saved to experiments/prompt_trials/.

Usage (from the project root):
  .venv/bin/python tools/try_extract.py --report AA25-141B --chunks 3
  .venv/bin/python tools/try_extract.py --report AA25-141B --start 4 --chunks 2
"""
import argparse
import csv
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from pipeline.checks import canonical_sector, is_cve, is_generic, quote_in_text, resolve_alias  # noqa: E402
from pipeline.chunking import chunk_text  # noqa: E402
from pipeline.llm import PROMPT_VERSION, LLMClient, LLMError  # noqa: E402
from pipeline.schemas import ALLOWED_TYPES  # noqa: E402

CORPUS = ROOT / "data" / "corpus"
OUT_DIR = ROOT / "experiments" / "prompt_trials"
CHECKED_TYPES = {"ThreatActor", "Malware", "Tool", "Technique"}


def entity_status(name: str, etype: str) -> str:
    """Label shown next to an entity. Labels in capitals would be rejected by the validator."""
    if is_generic(name):
        return "GENERIC"
    if etype == "Vulnerability":
        return "cve" if is_cve(name) else "BAD-CVE"
    if etype == "Sector":
        return "sector" if canonical_sector(name) else "NOT-IN-LIST"
    if etype not in CHECKED_TYPES:
        return "-"
    hit = resolve_alias(name, etype)
    if hit:
        return f"={hit['canonical']}"
    return "NOT-IN-ATTACK" if etype == "Technique" else "new"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--report", required=True, help="alert code, e.g. AA25-141B")
    ap.add_argument("--start", type=int, default=0, help="first chunk index")
    ap.add_argument("--chunks", type=int, default=3, help="number of chunks to process")
    ap.add_argument("--show-text", action="store_true", help="print the chunk text too")
    args = ap.parse_args()

    code = args.report.upper()
    with (CORPUS / "manifest.csv").open(encoding="utf-8") as f:
        title = next((r["title"] for r in csv.DictReader(f) if r["alert_code"] == code), code)
    chunks = chunk_text((CORPUS / f"{code}.txt").read_text(encoding="utf-8"), title=title)
    selected = list(enumerate(chunks))[args.start:args.start + args.chunks]
    print(f"{code}: {title}\n{len(chunks)} chunks, processing {[i for i, _ in selected]} "
          f"with prompt {PROMPT_VERSION}\n")

    client = LLMClient()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out_path = OUT_DIR / f"{PROMPT_VERSION}_{code}.jsonl"
    stats = {"facts": 0, "quote_ok": 0, "type_ok": 0, "entities": 0, "known": 0, "latency": 0.0, "invalid": 0}

    with out_path.open("a", encoding="utf-8") as out:
        for idx, text in selected:
            print(f"── chunk {idx} ({len(text)} chars) " + "─" * 40)
            if args.show_text:
                print(text, "\n")
            try:
                r = client.extract(title, text)
            except LLMError as e:
                print(f"LLM error: {e}\n")
                continue
            stats["latency"] += r.latency_ms
            print(f"latency {r.latency_ms / 1000:.1f}s, tokens in/out {r.prompt_tokens}/{r.output_tokens}")
            if r.result is None:
                stats["invalid"] += 1
                print(f"INVALID OUTPUT: {r.parse_error}\n{r.content[:500]}\n")
                continue

            for fact in r.result.facts:
                q_ok = quote_in_text(fact.evidence_quote, text)
                t_ok = (fact.subject_type, fact.object_type) in ALLOWED_TYPES[fact.predicate]
                s_st = entity_status(fact.subject, fact.subject_type)
                o_st = entity_status(fact.object, fact.object_type)
                stats["facts"] += 1
                stats["quote_ok"] += q_ok
                stats["type_ok"] += t_ok
                for st in (s_st, o_st):
                    stats["entities"] += 1
                    stats["known"] += not st.isupper()  # capitals = would be rejected
                print(f"  {fact.subject} ({fact.subject_type} {s_st}) -{fact.predicate}-> "
                      f"{fact.object} ({fact.object_type} {o_st})  conf={fact.confidence:.2f}")
                print(f"      quote {'OK ' if q_ok else 'MISSING'} types {'OK' if t_ok else 'NOT ALLOWED'}: "
                      f"\"{fact.evidence_quote[:110]}\"")
            if not r.result.facts:
                print("  (no facts)")
            print()
            out.write(json.dumps({"report": code, "chunk": idx, "prompt_version": PROMPT_VERSION,
                                  "model": client.model, "latency_ms": r.latency_ms,
                                  "content": r.content}, ensure_ascii=False) + "\n")

    n, done = stats["facts"], len(selected) - stats["invalid"]
    print("═" * 60)
    print(f"facts: {n}   invalid outputs: {stats['invalid']}   "
          f"avg latency: {stats['latency'] / max(len(selected), 1) / 1000:.1f}s/chunk")
    if n:
        print(f"quote found in text: {stats['quote_ok']}/{n} ({stats['quote_ok'] / n:.0%})")
        print(f"allowed type pair:   {stats['type_ok']}/{n} ({stats['type_ok'] / n:.0%})")
    if stats["entities"]:
        print(f"entities passing checks: {stats['known']}/{stats['entities']} "
              f"({stats['known'] / stats['entities']:.0%})")
    print(f"saved to {out_path.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
