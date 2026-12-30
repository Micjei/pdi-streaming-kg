"""Quality evaluation from the hand-labelled sheet (data/labels/label_sheet.csv).

Stages of the pipeline and what is measured at each:
  1. raw LLM output          precision = correct facts / all extracted facts
  2. after validation        precision = correct / facts accepted by the validator
  3. after normalization     precision = correct AND correctly normalized / accepted facts
Plus the validator viewed as a filter: how many wrong facts it removed (true rejections) and how
many correct facts it threw away (false rejections), per rejection reason.

Recall cannot be computed: that would need every fact in the text annotated, not only the
extracted ones. This is a known limitation of the evaluation.

Usage:  .venv/bin/python tools/eval_quality.py   (writes experiments/results/quality.json)
"""
import argparse
import csv
import json
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SHEET = ROOT / "data" / "labels" / "label_sheet.csv"
OUT = ROOT / "experiments" / "results" / "quality.json"


def read_sheet(path: Path) -> list[dict]:
    """Read the sheet whatever the delimiter: Numbers/Excel with a Czech locale export ';' instead of ','."""
    text = path.read_text(encoding="utf-8-sig")
    try:
        delim = csv.Sniffer().sniff(text[:5000], delimiters=",;").delimiter
    except csv.Error:
        delim = ","
    return list(csv.DictReader(text.splitlines(), delimiter=delim))


def as_bool(v: str) -> bool | None:
    v = (v or "").strip().lower()
    return {"1": True, "y": True, "yes": True, "0": False, "n": False, "no": False}.get(v)


def ratio(a: int, b: int) -> float | None:
    return round(a / b, 3) if b else None


def evaluate(rows: list[dict]) -> dict:
    rows = [r for r in rows if as_bool(r["label"]) is not None]
    valid = [r for r in rows if r["validator"] == "valid"]
    rejected = [r for r in rows if r["validator"] != "valid"]
    correct = lambda rs: sum(as_bool(r["label"]) for r in rs)  # noqa: E731

    # norm_ok is only filled in for correct facts: a wrong fact (label 0) is wrong at stage 3 too,
    # a correct fact counts as right only if its normalization is right. Correct facts whose
    # norm_ok is still empty are left out of stage 3.
    for r in rows:
        r.setdefault("norm_ok", "")
    norm_rows = [r for r in valid if not as_bool(r["label"]) or as_bool(r["norm_ok"]) is not None]
    norm_good = sum(bool(as_bool(r["label"]) and as_bool(r["norm_ok"])) for r in norm_rows)

    by_reason = defaultdict(lambda: {"rejected": 0, "of_which_correct": 0})
    for r in rejected:
        by_reason[r["validator"]]["rejected"] += 1
        by_reason[r["validator"]]["of_which_correct"] += as_bool(r["label"])

    per_report = {}
    for code in sorted({r["alert_code"] for r in rows}):
        rs = [r for r in rows if r["alert_code"] == code]
        vs = [r for r in rs if r["validator"] == "valid"]
        per_report[code] = {"facts": len(rs), "raw_precision": ratio(correct(rs), len(rs)),
                            "accepted": len(vs), "validated_precision": ratio(correct(vs), len(vs))}

    # Agreement of the human labels with the LLM-assisted pre-annotation (column `suggested`)
    both = [r for r in rows if as_bool(r.get("suggested", "")) is not None]
    agree = sum(as_bool(r["label"]) == as_bool(r["suggested"]) for r in both)
    changed = [r["fact_id"] for r in both if as_bool(r["label"]) != as_bool(r["suggested"])]

    tp, fp = correct(valid), len(valid) - correct(valid)
    fn, tn = correct(rejected), len(rejected) - correct(rejected)
    return {
        "labelled_facts": len(rows), "reports": len(per_report),
        "stage_1_raw": {"facts": len(rows), "correct": correct(rows), "precision": ratio(correct(rows), len(rows))},
        "stage_2_validated": {"facts": len(valid), "correct": tp, "precision": ratio(tp, len(valid))},
        "stage_3_normalized": {"facts": len(norm_rows), "correct_and_normalized": norm_good,
                               # no norm_ok filled in at all -> stage 3 was not labelled
                               "precision": ratio(norm_good, len(norm_rows))
                               if any(as_bool(r["norm_ok"]) is not None for r in valid) else None},
        "validator_as_filter": {
            "accepted_correct": tp, "accepted_wrong": fp, "rejected_wrong": tn, "rejected_correct": fn,
            "wrong_facts_removed": ratio(tn, tn + fp),        # share of wrong facts the validator caught
            "correct_facts_kept": ratio(tp, tp + fn),         # share of correct facts that survived
        },
        "pre_annotation_agreement": {"compared": len(both), "agreed": agree, "rate": ratio(agree, len(both)),
                                     "changed_by_human": changed},
        "rejections_by_reason": dict(sorted(by_reason.items(), key=lambda kv: -kv[1]["rejected"])),
        "per_report": per_report,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sheet", type=Path, default=SHEET)
    ap.add_argument("--out", type=Path, default=OUT)
    args = ap.parse_args()
    if not args.sheet.exists():
        sys.exit(f"label sheet {args.sheet} not found, run tools/make_label_sheet.py first")
    all_rows = read_sheet(args.sheet)
    res = evaluate(all_rows)
    res["sheet"] = str(args.sheet.resolve().relative_to(ROOT))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(res, indent=2))

    print(f"labelled {res['labelled_facts']}/{len(all_rows)} facts from {res['reports']} reports\n")
    for name in ("stage_1_raw", "stage_2_validated", "stage_3_normalized"):
        s = res[name]
        print(f"{name:<20} facts={s['facts']:<5} precision={s['precision']}")
    v = res["validator_as_filter"]
    print(f"\nvalidator removed {v['wrong_facts_removed']} of wrong facts and kept {v['correct_facts_kept']} "
          f"of correct ones (accepted wrong={v['accepted_wrong']}, rejected correct={v['rejected_correct']})")
    a = res["pre_annotation_agreement"]
    if a["compared"]:
        print(f"\nhuman label vs LLM suggestion: {a['agreed']}/{a['compared']} agree ({a['rate']}), "
              f"{len(a['changed_by_human'])} changed by the annotator")
    print(f"\n{'rejection reason':<26}{'rejected':>9}{'but correct':>13}")
    for reason, c in res["rejections_by_reason"].items():
        print(f"{reason:<26}{c['rejected']:>9}{c['of_which_correct']:>13}")
    print(f"\nsaved to {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
