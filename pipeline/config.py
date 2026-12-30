"""Central configuration read from environment variables.

Defaults target local development on the host (services exposed by docker compose).
Inside containers, docker-compose.yml overrides them (e.g. kafka:9092 instead of localhost:29092).
"""
import os
from dataclasses import dataclass


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str = _env("KAFKA_BOOTSTRAP", "localhost:29092")
    neo4j_uri: str = _env("NEO4J_URI", "bolt://localhost:7687")
    neo4j_user: str = _env("NEO4J_USER", "neo4j")
    neo4j_password: str = _env("NEO4J_PASSWORD", "pdipassword")
    redis_url: str = _env("REDIS_URL", "redis://localhost:6379/0")

    llm_base_url: str = _env("LLM_BASE_URL", "http://localhost:11434")
    llm_model: str = _env("LLM_MODEL", "qwen2.5:7b")
    # Upper bound on generated tokens. With forced JSON output a model occasionally loops forever
    # (repeating whitespace or list items); the cap turns that into a truncated, invalid answer.
    llm_max_tokens: int = int(_env("LLM_MAX_TOKENS", "1536"))
    # The prompt version is defined in pipeline/llm.py (PROMPT_VERSION), next to the prompt itself.

    # Writer: max facts per Neo4j transaction
    writer_batch_size: int = int(_env("WRITER_BATCH_SIZE", "100"))

    # ---- Experiment switches (defaults = the reliable configuration) ----
    # Reuse stored LLM outputs on redelivery (extractor).
    use_cache: bool = _env("USE_CACHE", "1") == "1"
    # Deterministic ids + MERGE (writer). With 0: random ids + CREATE, i.e. no idempotency.
    idempotent_writes: bool = _env("IDEMPOTENT_WRITES", "1") == "1"
    # Probability that a worker crashes right after processing a message but BEFORE committing
    # its offset -- the worst moment, which forces redelivery (failure injection).
    crash_prob: float = float(_env("CRASH_PROB", "0"))
    # Shared LLM rate limit for all extractor instances together, requests per minute (0 = unlimited).
    llm_rate_limit_rpm: float = float(_env("LLM_RATE_LIMIT_RPM", "0"))
    llm_burst: int = int(_env("LLM_BURST", "1"))

    # Topic names
    topic_chunks: str = "chunks"
    topic_raw_facts: str = "raw-facts"
    topic_valid_facts: str = "valid-facts"
    topic_dlq: str = "dlq"

    # Consumer group names (one per pipeline stage)
    group_extractor: str = "extractor"
    group_validator: str = "validator"
    group_writer: str = "writer"


settings = Settings()
