"""Mock LLM: an Ollama-compatible HTTP server that replays recorded responses.

The extractor talks to it exactly like to Ollama (POST /api/chat), so switching is only a matter of
LLM_BASE_URL. Responses come from recordings/recordings.jsonl, looked up by the request key
(model + full message list). Its behaviour is configurable to emulate an LLM service:

  MOCK_LATENCY_SCALE  multiply the recorded latency (1 = real speed, 0.05 = 20x faster)   default 0.05
  MOCK_LATENCY_MS     fixed latency instead of the recorded one (overrides the scale)
  MOCK_JITTER         random +-fraction added to the latency                              default 0.2
  MOCK_CONCURRENCY    requests served at the same time; others wait in a queue,
                      like a local GPU that can only run N generations at once           default 1
  MOCK_RPM            requests per minute accepted; above that -> HTTP 429, like a hosted
                      API with a quota (0 = no limit)                                     default 0
  MOCK_BURST          bucket size of the RPM limit                                        default 1
  MOCK_ERROR_RATE     probability of HTTP 500                                             default 0
  MOCK_VARIATION      probability that a response is perturbed, emulating a
                      non-deterministic LLM (fact dropped or a name written differently)  default 0
  MOCK_VARIATION_MODE "always": any call may be perturbed; "retries": the first call for a request
                      returns the recorded answer, only repeated calls (redeliveries) may differ.
                      "retries" isolates what happens when a crashed worker asks again.  default always

Settings can also be changed at runtime:  curl -X POST localhost:11500/admin/config -d '{"rpm": 30}'
Statistics:                               curl localhost:11500/admin/stats
"""
import json
import logging
import os
import random
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from .llm import request_key

log = logging.getLogger("mock-llm")
RECORDINGS = Path(__file__).resolve().parent.parent / "recordings" / "recordings.jsonl"
PORT = int(os.environ.get("MOCK_PORT", "11500"))


def _f(name: str, default: str) -> float:
    return float(os.environ.get(name, default))


CONFIG = {
    "latency_scale": _f("MOCK_LATENCY_SCALE", "0.05"),
    "latency_ms": _f("MOCK_LATENCY_MS", "-1"),        # < 0 = use recorded latency
    "jitter": _f("MOCK_JITTER", "0.2"),
    "concurrency": int(_f("MOCK_CONCURRENCY", "1")),
    "rpm": _f("MOCK_RPM", "0"),
    "burst": int(_f("MOCK_BURST", "1")),
    "error_rate": _f("MOCK_ERROR_RATE", "0"),
    "variation": _f("MOCK_VARIATION", "0"),
    "variation_mode": os.environ.get("MOCK_VARIATION_MODE", "always"),
}
STATS = {"requests": 0, "served": 0, "misses": 0, "rejected_429": 0, "errors_500": 0, "varied": 0, "repeated": 0}
CALLS: dict[str, int] = {}   # served responses per request key (for variation_mode = retries)
_lock = threading.Lock()


class Bucket:
    """In-process token bucket for the RPM limit (the server is one process)."""

    def __init__(self):
        self.tokens, self.ts = 0.0, time.monotonic()

    def try_take(self, rpm: float, burst: int) -> bool:
        now = time.monotonic()
        self.tokens = min(burst, self.tokens + (now - self.ts) * rpm / 60.0)
        self.ts = now
        if self.tokens >= 1:
            self.tokens -= 1
            return True
        return False


_bucket = Bucket()
_bucket.tokens = 1.0
_slots = threading.BoundedSemaphore(CONFIG["concurrency"])


def load_recordings() -> dict[str, dict]:
    index = {}
    if RECORDINGS.exists():
        with RECORDINGS.open(encoding="utf-8") as f:
            for line in f:
                try:
                    r = json.loads(line)
                    index[r["key"]] = r
                except (json.JSONDecodeError, KeyError):
                    continue
    return index


# ---- non-determinism emulation ----
_SUFFIX = {"ThreatActor": " group", "Malware": " malware", "Tool": " tool"}


def _respell(name: str, etype: str) -> str:
    """Write the same entity differently, as an LLM run with sampling sometimes does."""
    options = [name.lower(), f"the {name}"]
    if etype in _SUFFIX and not name.lower().endswith(_SUFFIX[etype].strip()):
        options.append(name + _SUFFIX[etype])
    return random.choice(options)


def vary(content: str) -> str:
    try:
        data = json.loads(content)
        facts = data["facts"]
    except (json.JSONDecodeError, KeyError, TypeError):
        return content
    if not facts:
        return content
    if random.random() < 0.5 and len(facts) > 1:
        facts.pop(random.randrange(len(facts)))          # the model "forgot" a fact this time
    else:
        f = random.choice(facts)                          # ...or named an entity differently
        side = random.choice(["subject", "object"])
        if f.get(f"{side}_type") in ("ThreatActor", "Malware", "Tool"):
            f[side] = _respell(f[side], f[f"{side}_type"])
    return json.dumps(data, ensure_ascii=False)


class Handler(BaseHTTPRequestHandler):
    recordings: dict[str, dict] = {}

    def log_message(self, *_):   # silence the default per-request log line
        pass

    def _send(self, status: int, body: dict) -> None:
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _body(self) -> dict:
        length = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(length) or b"{}")

    def do_GET(self):
        if self.path == "/api/tags":    # used by tools/smoke_test.py
            models = sorted({r["model"] for r in self.recordings.values()})
            return self._send(200, {"models": [{"name": m} for m in models]})
        if self.path == "/admin/stats":
            with _lock:
                return self._send(200, {"recordings": len(self.recordings), "config": CONFIG, "stats": STATS})
        self._send(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/admin/config":
            global _slots
            with _lock:
                for k, v in self._body().items():
                    if k in CONFIG:
                        CONFIG[k] = type(CONFIG[k])(v)
                _slots = threading.BoundedSemaphore(CONFIG["concurrency"])
            log.info("config changed: %s", CONFIG)
            return self._send(200, CONFIG)
        if self.path != "/api/chat":
            return self._send(404, {"error": "not found"})

        req = self._body()
        with _lock:
            STATS["requests"] += 1
            if CONFIG["rpm"] > 0 and not _bucket.try_take(CONFIG["rpm"], CONFIG["burst"]):
                STATS["rejected_429"] += 1
                return self._send(429, {"error": "rate limit exceeded"})
            if random.random() < CONFIG["error_rate"]:
                STATS["errors_500"] += 1
                return self._send(500, {"error": "injected server error"})
            slots = _slots

        key = request_key(req.get("model", ""), req.get("messages", []))
        rec = self.recordings.get(key)
        if rec is None:
            with _lock:
                STATS["misses"] += 1
            log.warning("no recording for this request (model=%s)", req.get("model"))
            return self._send(404, {"error": "no recorded response for this request"})

        with slots:   # only CONCURRENCY requests "generate" at the same time, the rest queue here
            base = CONFIG["latency_ms"] if CONFIG["latency_ms"] >= 0 else rec["latency_ms"] * CONFIG["latency_scale"]
            delay = max(0.0, base * (1 + random.uniform(-CONFIG["jitter"], CONFIG["jitter"])))
            time.sleep(delay / 1000)

        content = rec["content"]
        with _lock:
            n_before = CALLS.get(key, 0)
            CALLS[key] = n_before + 1
            STATS["repeated"] += n_before > 0
        may_vary = CONFIG["variation_mode"] != "retries" or n_before > 0
        if may_vary and random.random() < CONFIG["variation"]:
            content = vary(content)
            with _lock:
                STATS["varied"] += 1
        with _lock:
            STATS["served"] += 1
        self._send(200, {
            "model": rec["model"], "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "message": {"role": "assistant", "content": content}, "done": True,
            "total_duration": int(delay * 1e6), "prompt_eval_count": rec.get("prompt_tokens"),
            "eval_count": rec.get("output_tokens"),
        })


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    Handler.recordings = load_recordings()
    log.info("loaded %d recordings from %s", len(Handler.recordings), RECORDINGS)
    log.info("config: %s", CONFIG)
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    server.daemon_threads = True
    server.serve_forever()


if __name__ == "__main__":
    main()
