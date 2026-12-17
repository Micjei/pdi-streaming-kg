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


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reports", help="comma-separated alert codes, e.g. AA25-141B,AA23-129A")
    ap.add_argument("--limit", type=int, help="only the first N reports of the manifest")
    args = ap.parse_args()

    rows = load_manifest()
    if args.reports:
        wanted = {c.strip().upper() for c in args.reports.split(",")}
        rows = [r for r in rows if r["alert_code"] in wanted]
    if args.limit:
        rows = rows[:args.limit]

    producer = make_producer()
    total = 0
    for row in rows:
        text = (CORPUS / f"{row['alert_code']}.txt").read_text(encoding="utf-8")
        chunks = chunk_text(text, title=row["title"])
        for seq, chunk in enumerate(chunks):
            msg = Chunk(report_id=row["report_id"], chunk_id=chunk_id(row["report_id"], seq), seq=seq,
                        source_url=row["url"], title=row["title"], text=chunk)
            # key = report_id: all chunks of one report land in the same partition (kept in order)
            produce_model(producer, settings.topic_chunks, row["report_id"], msg)
        total += len(chunks)
        print(f"{row['alert_code']}: {len(chunks)} chunks")

    producer.flush()
    print(f"\npublished {total} chunks from {len(rows)} reports to '{settings.topic_chunks}'")


if __name__ == "__main__":
    main()
