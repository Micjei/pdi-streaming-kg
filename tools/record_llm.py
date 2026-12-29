"""Records real LLM responses for every chunk of the corpus (input of the mock LLM).

Each line of recordings/recordings.jsonl holds one response together with its request key, the
chunk it belongs to and the measured latency. The run can be interrupted at any time and resumed:
chunks that are already recorded are skipped. Chunks are produced by the same code as the loader,
so the recorded requests are exactly the requests the extractor will send.

Usage (from the project root):
  .venv/bin/python tools/record_llm.py --limit-chunks 20            # quick speed test
  caffeinate -i .venv/bin/python tools/record_llm.py                # whole corpus, Mac stays awake
  .venv/bin/python tools/record_llm.py --workers 2                  # 2 parallel requests to Ollama
"""
import argparse
import json
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from pipeline.llm import PROMPT_VERSION, LLMClient, LLMError, build_messages, request_key  # noqa: E402
from pipeline.loader import report_chunks, select_reports  # noqa: E402

OUT = ROOT / "recordings" / "recordings.jsonl"


def already_recorded() -> set[str]:
    if not OUT.exists():
        return set()
    keys = set()
    with OUT.open(encoding="utf-8") as f:
        for line in f:
            try:
                keys.add(json.loads(line)["key"])
            except (json.JSONDecodeError, KeyError):
                pass   # a line cut off by an interrupted run
    return keys


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reports", help="comma-separated alert codes (default: whole corpus)")
    ap.add_argument("--limit-reports", type=int)
    ap.add_argument("--limit-chunks", type=int, help="stop after N new recordings (speed test)")
    ap.add_argument("--workers", type=int, default=1, help="parallel requests to the LLM")
    args = ap.parse_args()

    client = LLMClient()
    done = already_recorded()
    todo = []
    for row in select_reports(args.reports, args.limit_reports):
        for chunk in report_chunks(row):
            key = request_key(client.model, build_messages(chunk.title, chunk.text))
            if key not in done:
                todo.append((row["alert_code"], chunk, key))
    if args.limit_chunks:
        todo = todo[:args.limit_chunks]
    print(f"model={client.model} prompt={PROMPT_VERSION}: {len(done)} already recorded, "
          f"{len(todo)} to record with {args.workers} worker(s)\n")
    if not todo:
        return

    OUT.parent.mkdir(parents=True, exist_ok=True)
    lock = threading.Lock()
    start, finished, failed = time.time(), 0, 0

    def record(item):
        code, chunk, key = item
        for attempt in range(3):
            try:
                return item, client.extract(chunk.title, chunk.text)
            except LLMError as e:
                if attempt == 2 or not e.retryable:
                    return item, e
                time.sleep(5 * (attempt + 1))

    with OUT.open("a", encoding="utf-8") as out, ThreadPoolExecutor(args.workers) as pool:
        for fut in as_completed(pool.submit(record, it) for it in todo):
            (code, chunk, key), r = fut.result()
            with lock:
                if isinstance(r, LLMError):
                    failed += 1
                    print(f"  FAILED {code} {chunk.chunk_id}: {r}")
                    continue
                out.write(json.dumps({
                    "key": key, "alert_code": code, "report_id": chunk.report_id, "chunk_id": chunk.chunk_id,
                    "seq": chunk.seq, "model": client.model, "prompt_version": PROMPT_VERSION,
                    "content": r.content, "latency_ms": round(r.latency_ms, 1),
                    "prompt_tokens": r.prompt_tokens, "output_tokens": r.output_tokens,
                    "parse_ok": r.result is not None,
                    "recorded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                }, ensure_ascii=False) + "\n")
                out.flush()   # every response is on disk immediately; an interrupted run loses nothing
                finished += 1
                elapsed = time.time() - start
                rate = finished / elapsed
                eta = (len(todo) - finished - failed) / rate if rate else 0
                print(f"[{finished + failed}/{len(todo)}] {code} {chunk.chunk_id} {r.latency_ms / 1000:5.1f}s  "
                      f"avg {elapsed / finished:4.1f}s/chunk  ETA {eta / 3600:4.1f}h")

    print(f"\ndone: {finished} recorded, {failed} failed (re-run to retry them), "
          f"{(time.time() - start) / 60:.1f} min, file {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
