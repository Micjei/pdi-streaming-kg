"""Extractor: consumes chunks, extracts candidate facts with the LLM, publishes to `raw-facts`.

For every chunk:
  1. look up the stored LLM output in Redis (key = report, chunk, model, prompt version)
  2. on a miss, call the LLM (retrying with backoff on errors/rate limits) and store the output
  3. publish a RawFactsMessage, then commit the chunk's offset

If the worker dies after step 2 but before the commit, the chunk is delivered again and the
stored output is reused: the LLM is not called twice and returns exactly the same facts.

Run several instances to scale out; Kafka spreads the partitions of `chunks` among them.
"""
import time

import redis
from pydantic import ValidationError

from .config import settings
from .ids import cache_key
from .kafka_utils import decode, make_consumer, make_producer, produce_model, run_consumer
from .llm import PROMPT_VERSION, LLMClient, LLMError
from .observability import incr, setup_logging
from .ratelimit import RateLimiter
from .schemas import Chunk, ExtractionResult, RawFactsMessage

log = setup_logging("extractor")
MAX_BACKOFF_S = 30.0


def call_llm_with_retry(client: LLMClient, limiter: RateLimiter, chunk: Chunk) -> tuple[str, float]:
    """Retry until the LLM answers. Blocking here is intentional: it is how backpressure
    propagates (the chunk stays unprocessed and the consumer lag grows)."""
    delay = 1.0
    while True:
        waited = limiter.acquire()          # shared rate limit across all extractor instances
        if waited:
            incr("ratelimit_wait_ms", waited)
        incr("llm_calls")
        try:
            r = client.extract(chunk.title, chunk.text)
            incr("llm_latency_ms", r.latency_ms)
            return r.content, r.latency_ms
        except LLMError as e:
            incr("llm_errors")
            if e.status == 429:
                incr("llm_rejected_429")
            if not e.retryable:
                raise
            log.warning("LLM error on %s (%s), retrying in %.0fs", chunk.chunk_id, e, delay)
            time.sleep(delay)
            delay = min(delay * 2, MAX_BACKOFF_S)


def main() -> None:
    client = LLMClient()
    cache = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    limiter = RateLimiter(cache, settings.llm_rate_limit_rpm, settings.llm_burst)
    producer = make_producer()
    consumer = make_consumer(settings.group_extractor, [settings.topic_chunks])
    log.info("model=%s prompt=%s llm=%s cache=%s rate_limit=%s rpm",
             client.model, PROMPT_VERSION, client.base_url, settings.use_cache,
             settings.llm_rate_limit_rpm or "off")

    def handle(msg) -> None:
        chunk = Chunk.model_validate(decode(msg))
        key = cache_key(chunk.report_id, chunk.chunk_id, client.model, PROMPT_VERSION)

        content = cache.get(key) if settings.use_cache else None
        from_cache, latency = content is not None, None
        if from_cache:
            incr("cache_hits")
        else:
            try:
                content, latency = call_llm_with_retry(client, limiter, chunk)
            except LLMError as e:   # non-retryable (e.g. 404 from the mock for an unknown request)
                content, latency = f"LLM request failed: {e}", None
                log.error("%s non-retryable LLM error: %s", chunk.chunk_id, e)
            else:
                if settings.use_cache:
                    cache.set(key, content)   # stored BEFORE publishing, so a crash after this point reuses it

        try:
            facts, parse_error = ExtractionResult.model_validate_json(content).facts, None
        except ValidationError as e:
            facts, parse_error = [], str(e)[:500]
            incr("llm_parse_errors")

        out = RawFactsMessage(
            report_id=chunk.report_id, chunk_id=chunk.chunk_id, source_url=chunk.source_url,
            title=chunk.title, model=client.model, prompt_version=PROMPT_VERSION,
            chunk_text=chunk.text, facts=facts, parse_error=parse_error,
            raw_output=content if parse_error else None,
            from_cache=from_cache, llm_latency_ms=latency,
        )
        produce_model(producer, settings.topic_raw_facts, chunk.report_id, out)
        incr("chunks_processed")
        took = "HIT " if from_cache else (f"MISS {latency / 1000:.1f}s" if latency is not None else "FAILED")
        log.info("%s %s facts=%d%s", chunk.chunk_id, took,
                 len(facts), " PARSE-ERROR" if parse_error else "")

    run_consumer(consumer, handle, producer, stage="extractor")


if __name__ == "__main__":
    main()
