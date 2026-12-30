"""Failure-injection test: process reports while workers are being killed, then check the graph.

Two kinds of failures can be combined:
  --interval S     every S seconds `docker kill` (SIGKILL) a random worker container, then start it again
  --crash-prob P   each worker crashes by itself with probability P per message, right after writing
                   its outputs and before committing the offset (the worst moment)

Protections can be switched off to measure what they are worth:
  --no-cache        extractor does not reuse stored LLM outputs (redelivered chunks call the LLM again)
  --no-idempotent   writer uses random ids + CREATE instead of deterministic ids + MERGE

LLM:
  --mock            use the mock LLM (recorded responses) instead of Ollama
  --env K=V         extra setting for the containers, e.g. --env MOCK_VARIATION=0.3 --env MOCK_RPM=60

Examples (from the project root):
  .venv/bin/python experiments/kill_test.py --interval 4
  .venv/bin/python experiments/kill_test.py --crash-prob 0.2 --no-idempotent
  .venv/bin/python experiments/kill_test.py --interval 0                 # baseline, no failures

The pipeline is reset first (topics + graph; stored LLM outputs are kept unless --flush-cache).
A JSON result is written to experiments/results/kill_test/.
"""
import argparse
import json
import os
import random
import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tools"))

from check_consistency import check  # noqa: E402
from dlq_summary import summarize  # noqa: E402
from status import collect  # noqa: E402

WORKERS = ["extractor", "validator", "writer"]
PY = str(ROOT / ".venv" / "bin" / "python")


def sh(cmd: list[str], env: dict | None = None, quiet: bool = True) -> str:
    res = subprocess.run(cmd, cwd=ROOT, env=env, text=True, capture_output=quiet)
    if res.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} failed:\n{res.stdout}\n{res.stderr}")
    return res.stdout or ""


MOCK_URL = "http://mock-llm:11500"


def compose_env(args) -> dict:
    env = os.environ.copy()
    env.update({
        "USE_CACHE": "0" if args.no_cache else "1",
        "IDEMPOTENT_WRITES": "0" if args.no_idempotent else "1",
        "CRASH_PROB": str(args.crash_prob),
    })
    if args.mock:
        env["LLM_BASE_URL"] = MOCK_URL
    for kv in args.env:
        k, _, v = kv.partition("=")
        env[k] = v
    return env


def start_workers(env: dict, extractors: int, mock: bool = False) -> None:
    services = WORKERS + (["mock-llm"] if mock else [])
    sh(["docker", "compose", "up", "-d", "--build", "--force-recreate",
        "--scale", f"extractor={extractors}", *services], env=env)


def kill_random(services: list[str]) -> str | None:
    svc = random.choice(services)
    ids = sh(["docker", "compose", "ps", "-q", svc]).split()
    if not ids:
        return None
    cid = random.choice(ids)
    sh(["docker", "kill", cid])
    time.sleep(1.0)
    subprocess.run(["docker", "start", cid], cwd=ROOT, capture_output=True)  # may already be restarting
    return svc


def done(d: dict, expected_chunks: int) -> bool:
    st = d["stages"]
    return st["chunks"]["messages"] >= expected_chunks and all(v["lag"] == 0 for v in st.values())


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--reports", default="AA25-141B,AA25-163A")
    ap.add_argument("--interval", type=float, default=4.0, help="seconds between kills, 0 = no kills")
    ap.add_argument("--kill", default=",".join(WORKERS), help="which services may be killed")
    ap.add_argument("--crash-prob", type=float, default=0.0)
    ap.add_argument("--no-cache", action="store_true")
    ap.add_argument("--no-idempotent", action="store_true")
    ap.add_argument("--extractors", type=int, default=1, help="number of extractor instances")
    ap.add_argument("--flush-cache", action="store_true", help="also forget stored LLM outputs before the run")
    ap.add_argument("--mock", action="store_true", help="use the mock LLM instead of Ollama")
    ap.add_argument("--env", action="append", default=[], metavar="K=V", help="extra container setting")
    ap.add_argument("--timeout", type=float, default=1800)
    ap.add_argument("--keep-config", action="store_true", help="do not restore default worker settings afterwards")
    args = ap.parse_args()

    print("1) reset pipeline")
    sh(["bash", "scripts/reset.sh"] + (["--with-cache"] if args.flush_cache else []))

    env = compose_env(args)
    print(f"2) start workers  cache={not args.no_cache} idempotent={not args.no_idempotent} "
          f"crash_prob={args.crash_prob} extractors={args.extractors} llm={'mock' if args.mock else 'ollama'} "
          f"{' '.join(args.env)}")
    start_workers(env, args.extractors, args.mock)
    time.sleep(5)   # let consumers join their groups

    print(f"3) load reports {args.reports}")
    out = sh([PY, "-m", "pipeline.loader", "--reports", args.reports])
    expected = int(re.search(r"published (\d+) chunks", out).group(1))

    print(f"4) processing {expected} chunks" + (f", killing a worker every {args.interval}s" if args.interval else ""))
    kill_services = [s.strip() for s in args.kill.split(",") if s.strip()]
    kills: dict[str, int] = {}
    start = last_kill = time.time()
    stable = 0
    while time.time() - start < args.timeout:
        time.sleep(2)
        d = collect()
        stable = stable + 1 if done(d, expected) else 0
        if stable >= 3:          # all lags 0 for ~6 s in a row
            break
        if args.interval and not done(d, expected) and time.time() - last_kill >= args.interval:
            svc = kill_random(kill_services)
            if svc:
                kills[svc] = kills.get(svc, 0) + 1
                print(f"   killed {svc} (total kills {sum(kills.values())})")
            last_kill = time.time()
        lags = {t: v["lag"] for t, v in d["stages"].items()}
        print(f"   {time.time() - start:5.0f}s lags={lags} graph={d['graph']}")
    duration = time.time() - start - 6

    d = collect()
    consistency = check()
    dlq = summarize()
    result = {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "config": {"reports": args.reports, "interval": args.interval, "kill": kill_services,
                   "crash_prob": args.crash_prob, "cache": not args.no_cache,
                   "idempotent": not args.no_idempotent, "extractors": args.extractors,
                   "llm": "mock" if args.mock else "ollama", "env": args.env},
        "expected_chunks": expected, "duration_s": round(duration, 1),
        "kills": kills, "status": d, "consistency": consistency, "dlq": dlq,
        "timed_out": stable < 3,
    }
    out_dir = ROOT / "experiments" / "results" / "kill_test"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / f"{datetime.now():%Y%m%d-%H%M%S}.json"
    out_file.write_text(json.dumps(result, indent=2))

    m = d["metrics"]
    crashes = {k.removeprefix("crashes_"): int(v) for k, v in m.items() if k.startswith("crashes_")}
    print("\n" + "=" * 64)
    print(f"duration {duration:.0f}s  kills={kills}  injected crashes={crashes}")
    print(f"LLM calls={int(m.get('llm_calls', 0))} for {expected} chunks, cache hits={int(m.get('cache_hits', 0))}, "
          f"chunks processed={int(m.get('chunks_processed', 0))} (>{expected} = redeliveries)")
    print(f"graph {d['graph']}  dlq={dlq['messages']} messages / {dlq['distinct']} distinct rejections")
    bad = {k: v for k, v in consistency.items() if v}
    print("consistency:", "OK, no duplicates" if not bad else f"VIOLATIONS {bad}")
    print(f"result saved to {out_file.relative_to(ROOT)}")

    if not args.keep_config:
        print("\nrestoring default worker settings...")
        defaults = {k: v for k, v in os.environ.items() if k != "LLM_BASE_URL"}
        start_workers(defaults | {"USE_CACHE": "1", "IDEMPOTENT_WRITES": "1", "CRASH_PROB": "0"}, 1)


if __name__ == "__main__":
    main()
