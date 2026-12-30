"""Loader: reads the corpus, splits reports into chunks and publishes them to the `chunks` topic.

Usage (from the project root):
  .venv/bin/python -m pipeline.loader --reports AA25-141B,AA23-129A
  .venv/bin/python -m pipeline.loader --limit 10      # first 10 reports from the manifest
  .venv/bin/python -m pipeline.loader                 # whole corpus
"""
import argparse
import csv
from pathlib import Path

from .chunking import chunk_text
from .config import settings
from .ids import chunk_id
from .kafka_utils import make_producer, produce_model
from .schemas import Chunk

CORPUS = Path(__file__).resolve().parent.parent / "data" / "corpus"


def load_manifest() -> list[dict]:
    with (CORPUS / "manifest.csv").open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def select_reports(reports: str | None = None, limit: int | None = None) -> list[dict]:
    rows = load_manifest()
    if reports:
        wanted = {c.strip().upper() for c in reports.split(",")}
        rows = [r for r in rows if r["alert_code"] in wanted]
    return rows[:limit] if limit else rows


def report_chunks(row: dict) -> list[Chunk]:
    """All chunks of one report. Shared with tools/record_llm.py so both produce identical chunks."""
    text = (CORPUS / f"{row['alert_code']}.txt").read_text(encoding="utf-8")
    return [Chunk(report_id=row["report_id"], chunk_id=chunk_id(row["report_id"], seq), seq=seq,
                  source_url=row["url"], title=row["title"], text=chunk)
            for seq, chunk in enumerate(chunk_text(text, title=row["title"]))]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reports", help="comma-separated alert codes, e.g. AA25-141B,AA23-129A")
    ap.add_argument("--limit", type=int, help="only the first N reports of the manifest")
    ap.add_argument("--max-chunks", type=int, help="stop after N chunks in total (experiments)")
    ap.add_argument("--key-by", choices=["report", "chunk"], default="report",
                    help="message key: 'report' keeps a report's chunks in order in one partition; "
                         "'chunk' spreads them over all partitions (backpressure experiment)")
    args = ap.parse_args()

    rows = select_reports(args.reports, args.limit)
    producer = make_producer()
    total = 0
    for row in rows:
        chunks = report_chunks(row)
        if args.max_chunks:
            chunks = chunks[:max(args.max_chunks - total, 0)]
        for msg in chunks:
            # key = report_id: all chunks of one report land in the same partition (kept in order)
            key = row["report_id"] if args.key_by == "report" else msg.chunk_id
            produce_model(producer, settings.topic_chunks, key, msg)
        total += len(chunks)
        print(f"{row['alert_code']}: {len(chunks)} chunks")
        if args.max_chunks and total >= args.max_chunks:
            break

    producer.flush()
    print(f"\npublished {total} chunks from {len(rows)} reports to '{settings.topic_chunks}'")


if __name__ == "__main__":
    main()
