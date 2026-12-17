"""Extractor: consumes chunks, extracts candidate facts with the LLM, publishes to `raw-facts`.

TODO (steps 3-5):
  * look up the stored LLM output in Redis by ids.cache_key(...)
  * on a miss: call the LLM (Ollama /api/chat with `format` = ExtractionResult JSON schema),
    respecting a shared rate limiter, then store the output
  * publish RawFactsMessage keyed by report_id
"""


def main() -> None:
    raise NotImplementedError("extractor: implemented in steps 3-5")


if __name__ == "__main__":
    main()
