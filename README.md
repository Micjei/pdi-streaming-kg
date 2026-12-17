# Streaming Knowledge-Graph Ingestion of LLM-Extracted Facts

PDI 2026/27, project 6. A reliable streaming pipeline that extracts facts from public threat
reports with an LLM, validates and normalizes them, and stores them in a Neo4j knowledge graph.

## Architecture

```
corpus -> [loader] -> chunks -> [extractor xN] -> raw-facts -> [validator] -> valid-facts -> [writer] -> Neo4j
                                     |  ^                            |
                                     v  |                            +-> dlq (rejected fact + reason)
                                 Redis (stored LLM outputs)
                                     |
                           Ollama (real) / mock-llm (replay)
```

Delivery: at-least-once (manual offset commits) + idempotent writes (deterministic IDs + `MERGE`
with uniqueness constraints) = effectively-once results in the graph.

## Requirements

* Docker (OrbStack or Docker Desktop)
* Python 3.11+
* [Ollama](https://ollama.com) running natively on the host (`ollama pull qwen2.5:7b`)

## Quick start

```bash
make venv     # local Python environment
make up       # Kafka, Neo4j, Redis, Kafka UI
make init     # topics + Neo4j constraints
make smoke    # connectivity check
```

* Kafka UI: http://localhost:8080
* Neo4j Browser: http://localhost:7474 (neo4j / pdipassword)

## Repository layout

| Path | Content |
|---|---|
| `pipeline/` | pipeline services and shared modules (config, IDs, schemas, Kafka helpers) |
| `data/` | corpus download, alias table, labelled sample |
| `recordings/` | recorded real LLM responses (input of the mock LLM) |
| `cypher/` | constraints and consistency queries |
| `experiments/` | benchmark, failure-injection and plotting scripts |
| `tools/` | utilities (smoke test) |
