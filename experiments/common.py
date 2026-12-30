"""Shared helpers for the experiment scripts: reset the pipeline, start workers with a given
configuration, load chunks, wait until everything is processed while sampling metrics, and
export the resulting graph for comparisons.

All experiments run against the mock LLM (recorded responses), so they are repeatable.
"""
import json
import os
import re
import statistics
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tools"))

import httpx  # noqa: E402
from neo4j import GraphDatabase  # noqa: E402

from pipeline.config import settings as s  # noqa: E402
from status import collect  # noqa: E402

PY = str(ROOT / ".venv" / "bin" / "python")
RESULTS = ROOT / "experiments" / "results"
WORKERS = ["extractor", "validator", "writer"]
MOCK_URL_IN_DOCKER = "http://mock-llm:11500"
MOCK_URL_FROM_HOST = "http://localhost:11500"

# Defaults of every setting the experiments change; each run starts from these.
BASE_ENV = {
    "USE_CACHE": "1", "IDEMPOTENT_WRITES": "1", "CRASH_PROB": "0",
    "LLM_RATE_LIMIT_RPM": "0", "LLM_BURST": "1", "RULES_VERSION": "r1",
    "LLM_BASE_URL": MOCK_URL_IN_DOCKER,
    "MOCK_LATENCY_SCALE": "0.05", "MOCK_LATENCY_MS": "-1", "MOCK_JITTER": "0.2",
    "MOCK_CONCURRENCY": "1", "MOCK_RPM": "0", "MOCK_BURST": "1",
    "MOCK_ERROR_RATE": "0", "MOCK_VARIATION": "0", "MOCK_VARIATION_MODE": "always",
}
# Fast settings for runs over the whole corpus where only the result matters, not the timing.
FAST = {"MOCK_LATENCY_MS": "0", "MOCK_CONCURRENCY": "8", "USE_CACHE": "0"}


def sh(cmd: list[str], env: dict | None = None, check: bool = True) -> str:
    res = subprocess.run(cmd, cwd=ROOT, env=env, text=True, capture_output=True)
    if check and res.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} failed:\n{res.stdout}\n{res.stderr}")
    return res.stdout


def log(msg: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def reset(flush_cache: bool = False) -> None:
    sh(["bash", "scripts/reset.sh"] + (["--with-cache"] if flush_cache else []))


def start(config: dict, extractors: int = 1) -> dict:
    """(Re)create workers + mock LLM with BASE_ENV overridden by `config`."""
    env = os.environ.copy() | BASE_ENV | {k: str(v) for k, v in config.items()}
    sh(["docker", "compose", "up", "-d", "--build", "--force-recreate",
        "--scale", f"extractor={extractors}", *WORKERS, "mock-llm"], env=env)
    # wait for the mock LLM and give the consumers time to join their groups
    for _ in range(30):
        try:
            if httpx.get(f"{MOCK_URL_FROM_HOST}/admin/stats", timeout=2).status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(1)
    time.sleep(6)
    return env


def restore_defaults() -> None:
    """Workers back to the normal configuration (real Ollama, all protections on)."""
    env = {k: v for k, v in os.environ.items() if k != "LLM_BASE_URL"}
    sh(["docker", "compose", "up", "-d", "--force-recreate", "--scale", "extractor=1", *WORKERS],
       env=env | {"USE_CACHE": "1", "IDEMPOTENT_WRITES": "1", "CRASH_PROB": "0", "RULES_VERSION": "r1",
                  "LLM_RATE_LIMIT_RPM": "0"})
    sh(["docker", "compose", "stop", "mock-llm"], check=False)


def load(reports: str | None = None, limit: int | None = None, max_chunks: int | None = None,
         key_by: str = "report") -> int:
    cmd = [PY, "-m", "pipeline.loader", "--key-by", key_by]
    if reports:
        cmd += ["--reports", reports]
    if limit:
        cmd += ["--limit", str(limit)]
    if max_chunks:
        cmd += ["--max-chunks", str(max_chunks)]
    out = sh(cmd)
    return int(re.search(r"published (\d+) chunks", out).group(1))


def mock_stats() -> dict:
    try:
        return httpx.get(f"{MOCK_URL_FROM_HOST}/admin/stats", timeout=5).json()
    except httpx.HTTPError:
        return {}


def wait_done(expected_chunks: int, timeout: float = 3600, on_tick=None, interval: float = 2.0) -> dict:
    """Poll until every stage has lag 0 and all chunks were published, 3 polls in a row.

    Returns {"duration_s", "samples", "timed_out"}; duration ends at the first of the 3 polls.
    on_tick(elapsed, snapshot) is called every poll (e.g. to kill workers).
    """
    start_t = time.time()
    samples, stable, done_at = [], 0, None
    while time.time() - start_t < timeout:
        time.sleep(interval)
        d = collect()
        t = time.time() - start_t
        m = d["metrics"]
        samples.append({
            "t": round(t, 2),
            "lag": {k: v["lag"] for k, v in d["stages"].items()},
            "chunks_processed": m.get("chunks_processed", 0), "llm_calls": m.get("llm_calls", 0),
            "llm_errors": m.get("llm_errors", 0), "llm_429": m.get("llm_rejected_429", 0),
            "ratelimit_wait_ms": m.get("ratelimit_wait_ms", 0), "facts_written": m.get("facts_written", 0),
        })
        ok = d["stages"]["chunks"]["messages"] >= expected_chunks and all(v["lag"] == 0 for v in d["stages"].values())
        if ok:
            stable += 1
            done_at = done_at if done_at is not None else t
        else:
            stable, done_at = 0, None
        if stable >= 3:
            return {"duration_s": round(done_at, 2), "samples": samples, "timed_out": False}
        if on_tick:
            on_tick(t, d)
    return {"duration_s": round(time.time() - start_t, 2), "samples": samples, "timed_out": True}


def export_graph() -> dict:
    """Facts as (subject id, predicate, object id) with counts, and entities, for comparisons."""
    with GraphDatabase.driver(s.neo4j_uri, auth=(s.neo4j_user, s.neo4j_password)) as drv:
        facts = drv.execute_query("""
            MATCH (sub:Entity)<-[:SUBJECT]-(f:Fact)-[:OBJECT]->(obj:Entity)
            RETURN sub.id AS s, sub.name AS sn, f.predicate AS p, obj.id AS o, obj.name AS on, count(f) AS n""").records
        ents = drv.execute_query("MATCH (e:Entity) RETURN e.id AS id, e.name AS name, e.type AS type").records
    return {"facts": [dict(r) for r in facts], "entities": [dict(r) for r in ents]}


def compare_graphs(run: dict, ref: dict) -> dict:
    ref_f = {(f["s"], f["p"], f["o"]) for f in ref["facts"]}
    run_f = {(f["s"], f["p"], f["o"]) for f in run["facts"]}
    ref_e = {e["id"] for e in ref["entities"]}
    run_e = {e["id"] for e in run["entities"]}
    return {
        "extra_facts": len(run_f - ref_f), "missing_facts": len(ref_f - run_f),
        "extra_entities": len(run_e - ref_e), "missing_entities": len(ref_e - run_e),
        "identical": run_f == ref_f and run_e == ref_e,
    }


def summary(values: list[float]) -> dict:
    v = [x for x in values if x is not None]
    if not v:
        return {"mean": None, "sd": None, "min": None, "max": None, "n": 0}
    return {"mean": round(statistics.mean(v), 3), "sd": round(statistics.stdev(v), 3) if len(v) > 1 else 0.0,
            "min": round(min(v), 3), "max": round(max(v), 3), "n": len(v)}


def save(name: str, data) -> Path:
    RESULTS.mkdir(parents=True, exist_ok=True)
    path = RESULTS / f"{name}.json"
    path.write_text(json.dumps(data, indent=2, default=str))
    log(f"saved {path.relative_to(ROOT)}")
    return path


def hardware() -> dict:
    info = {"cpu": sh(["sysctl", "-n", "machdep.cpu.brand_string"], check=False).strip(),
            "cores": sh(["sysctl", "-n", "hw.ncpu"], check=False).strip(),
            "mem_bytes": sh(["sysctl", "-n", "hw.memsize"], check=False).strip()}
    try:
        info["docker"] = json.loads(sh(["docker", "info", "--format", "{{json .}}"], check=False) or "{}")
        info["docker"] = {k: info["docker"].get(k) for k in ("NCPU", "MemTotal", "ServerVersion", "OperatingSystem")}
    except json.JSONDecodeError:
        pass
    return info


# ---- failure injection and partial resets (duplicates, reprocessing) ----

def kill_random_worker(services: list[str]) -> str | None:
    """SIGKILL one random container of the given services, then start it again."""
    import random
    svc = random.choice(services)
    ids = sh(["docker", "compose", "ps", "-q", svc], check=False).split()
    if not ids:
        return None
    cid = random.choice(ids)
    sh(["docker", "kill", cid], check=False)
    time.sleep(1.0)
    sh(["docker", "start", cid], check=False)   # it may already be restarting (restart: on-failure)
    return svc


def kafka(*args: str) -> str:
    return sh(["docker", "compose", "exec", "-T", "kafka", *args], check=False)


def recreate_topics(topics: list[str]) -> None:
    for t in topics:
        kafka("/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--delete",
              "--topic", t, "--if-exists")
    time.sleep(3)
    sh(["bash", "scripts/init_topics.sh"])


def delete_groups(groups: list[str], timeout: float = 90) -> None:
    """Delete consumer groups so their consumers start again from the earliest offset.

    A stopped member stays registered until its session times out (static membership, 10 s), and
    Kafka refuses to delete a group that still has members, so retry until every group is gone.
    """
    deadline = time.time() + timeout
    pending = list(groups)
    while pending:
        listed = kafka("/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--list")
        pending = [g for g in pending if g in listed.split()]
        for g in pending:
            kafka("/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
                  "--delete", "--group", g)
        if not pending:
            return
        if time.time() > deadline:
            raise RuntimeError(f"consumer groups still present after {timeout} s: {pending}")
        time.sleep(3)


def clean_graph() -> None:
    pw = os.environ.get("NEO4J_PASSWORD", "pdipassword")
    sh(["docker", "compose", "exec", "-T", "neo4j", "cypher-shell", "-u", "neo4j", "-p", pw,
        "MATCH (n) CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS;"])
