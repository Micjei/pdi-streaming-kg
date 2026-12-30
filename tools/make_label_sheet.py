"""Builds the hand-labelling sheet for the quality evaluation.

For every chunk of the sample reports it takes the recorded LLM output, runs the validator rules
on each extracted fact (offline, no Kafka) and writes:

  data/labels/label_sheet.csv        one row per raw fact; fill in the columns `label` and `norm_ok`
  data/labels/context/<CODE>.md      chunk texts with the fact ids under each chunk (to judge in context)

Re-running is safe: labels already filled in are kept (matched by fact id).
See data/labels/README.md for the labelling rules.

Usage (from the project root):
  .venv/bin/python tools/make_label_sheet.py
  .venv/bin/python tools/make_label_sheet.py --reports AA25-141B,AA25-163A
"""
import argparse
import csv
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from pydantic import ValidationError  # noqa: E402

from pipeline.config import settings  # noqa: E402
from pipeline.llm import PROMPT_VERSION, build_messages, request_key  # noqa: E402
from pipeline.loader import report_chunks, select_reports  # noqa: E402
from pipeline.schemas import ExtractionResult, RawFactsMessage  # noqa: E402
from pipeline.validator import RULES_VERSION, Rejected, validate  # noqa: E402

LABELS = ROOT / "data" / "labels"
SHEET = LABELS / "label_sheet.csv"
SAMPLE = LABELS / "sample.txt"
RECORDINGS = ROOT / "recordings" / "recordings.jsonl"
COLUMNS = ["fact_id", "alert_code", "chunk_id", "subject", "subject_type", "predicate", "object",
           "object_type", "evidence_quote", "confidence", "validator", "normalized", "label", "norm_ok", "note",
           "suggested", "suggested_norm", "reason"]
# Columns filled by people (label, norm_ok, note) or by the LLM-assisted pre-annotation
# (suggested, suggested_norm, reason) are kept when the sheet is rebuilt.
KEEP = ("label", "norm_ok", "note", "suggested", "suggested_norm", "reason")
# Hidden in a blind sheet: anything that could steer the annotator (LLM suggestion, validator verdict).
SUGGESTION_COLUMNS = ("suggested", "suggested_norm", "reason", "validator", "normalized", "norm_ok")


def read_sheet(path: Path) -> list[dict]:
    """Read the sheet whatever the delimiter: Numbers/Excel with a Czech locale export ';' instead of ','."""
    text = path.read_text(encoding="utf-8-sig")
    try:
        delim = csv.Sniffer().sniff(text[:5000], delimiters=",;").delimiter
    except csv.Error:
        delim = ","
    return list(csv.DictReader(text.splitlines(), delimiter=delim))


def load_recordings() -> dict[str, dict]:
    out = {}
    if RECORDINGS.exists():
        for line in RECORDINGS.open(encoding="utf-8"):
            try:
                r = json.loads(line)
                out[r["key"]] = r
            except (json.JSONDecodeError, KeyError):
                pass
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reports", help="comma-separated alert codes (default: data/labels/sample.txt)")
    ap.add_argument("--sheet", type=Path, default=SHEET, help="output sheet (default: data/labels/label_sheet.csv)")
    ap.add_argument("--keep-from", type=Path, help="take existing labels from this sheet (default: --sheet)")
    ap.add_argument("--blind", action="store_true",
                    help="leave out the LLM suggestion columns, for labelling without any pre-annotation")
    ap.add_argument("--no-context", action="store_true", help="do not (re)write data/labels/context/*.md")
    args = ap.parse_args()
    codes = args.reports or ",".join(SAMPLE.read_text().split())
    sheet, columns = args.sheet, [c for c in COLUMNS if not (args.blind and c in SUGGESTION_COLUMNS)]

    existing = {}
    source = args.keep_from or sheet
    if source.exists():
        existing = {r["fact_id"]: r for r in read_sheet(source)}

    recordings = load_recordings()
    rows, missing, parse_errors = [], [], 0
    (LABELS / "context").mkdir(parents=True, exist_ok=True)

    for report in select_reports(codes):
        code = report["alert_code"]
        chunks = report_chunks(report)
        md = [f"# {code}: {report['title']}\n", f"Source: {report['url']}\n"]
        recorded = 0
        for chunk in chunks:
            rec = recordings.get(request_key(settings.llm_model, build_messages(chunk.title, chunk.text)))
            md.append(f"\n---\n\n## chunk {chunk.seq} (`{chunk.chunk_id}`)\n\n{chunk.text}\n")
            if rec is None:
                md.append("\n_(not recorded yet)_\n")
                continue
            recorded += 1
            try:
                facts = ExtractionResult.model_validate_json(rec["content"]).facts
            except ValidationError:
                parse_errors += 1
                md.append("\n**LLM output could not be parsed.**\n")
                continue
            raw = RawFactsMessage(report_id=chunk.report_id, chunk_id=chunk.chunk_id, source_url=chunk.source_url,
                                  title=chunk.title, model=rec["model"], prompt_version=rec["prompt_version"],
                                  chunk_text=chunk.text, facts=facts, from_cache=True)
            md.append("\n**Extracted facts:**\n")
            for i, fact in enumerate(facts):
                fid = f"{code}:{chunk.seq:03d}:{i:02d}"
                try:
                    v = validate(fact, raw)
                    verdict, normalized = "valid", f"{v.subject_name} -{v.predicate}-> {v.object_name}"
                except Rejected as r:
                    verdict, normalized = r.reason, ""
                row = {"fact_id": fid, "alert_code": code, "chunk_id": chunk.chunk_id,
                       "subject": fact.subject, "subject_type": fact.subject_type, "predicate": fact.predicate,
                       "object": fact.object, "object_type": fact.object_type,
                       "evidence_quote": fact.evidence_quote, "confidence": fact.confidence,
                       "validator": verdict, "normalized": normalized}
                for k in KEEP:   # keep what was already labelled
                    if k in columns:
                        row[k] = existing.get(fid, {}).get(k, "")
                rows.append(row)
                shown = "" if args.blind else f" — validator: `{verdict}`"
                md.append(f"- `{fid}` {fact.subject} ({fact.subject_type}) **-{fact.predicate}->** "
                          f"{fact.object} ({fact.object_type}){shown}\n"
                          f"  > {fact.evidence_quote}\n")
            if not facts:
                md.append("\n_(no facts)_\n")
        if not args.no_context:
            (LABELS / "context" / f"{code}.md").write_text("".join(md), encoding="utf-8")
        if recorded < len(chunks):
            missing.append(f"{code} ({recorded}/{len(chunks)} chunks recorded)")

    with sheet.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)

    labelled = sum(1 for r in rows if r["label"].strip())
    print(f"prompt {PROMPT_VERSION}, rules {RULES_VERSION}")
    print(f"{len(rows)} facts written to {sheet.resolve().relative_to(ROOT)} ({labelled} already labelled), "
          f"{parse_errors} unparseable outputs")
    print(f"context files in {(LABELS / 'context').relative_to(ROOT)}/")
    if missing:
        print("not fully recorded yet (re-run later to add them):\n  " + "\n  ".join(missing))


if __name__ == "__main__":
    main()
