"""Mock LLM: Ollama-compatible HTTP server that replays recorded responses.

TODO (step 6):
  * load recordings/*.jsonl, index by prompt hash
  * configurable latency, rate limit (HTTP 429), error rate (HTTP 500) and response variation
"""


def main() -> None:
    raise NotImplementedError("mock_llm: implemented in step 6")


if __name__ == "__main__":
    main()
