# Streaming Knowledge-Graph Ingestion of LLM-Extracted Facts

PDI 2026/27, project 6. A reliable streaming pipeline that extracts facts from public threat
reports (CISA cybersecurity advisories) with an LLM, validates and normalizes them against
MITRE ATT&CK, and stores them with their provenance in a Neo4j knowledge graph.

**Technical report (Czech):** [`report/technicka_zprava.pdf`](report/technicka_zprava.pdf), LaTeX source in `report/main.tex`.

## Architecture

```
corpus -> [loader] -> chunks -> [extractor xN] -> raw-facts -> [validator] -> valid-facts -> [writer] -> Neo4j
                         |  ^                                       |
         rate limiter -> |  | <- stored LLM outputs                 +-> dlq (rejected fact + reason)
                         v  |
                        Redis
                         |
          Ollama qwen2.5:7b (real)  /  mock-llm (replays recordings/)
```

* **Kafka** (KRaft, 12 partitions per topic): one consumer group per stage, manual offset commit
  after the output is flushed (at-least-once), idempotent producers, static group membership.
* **Neo4j**: deterministic SHA-256 ids for entities, facts and evidence, `MERGE` + uniqueness
  constraints, so a reprocessed message never creates a second node or edge.
* **Redis**: LLM output cache (a redelivered chunk does not call the LLM again), token-bucket
  rate limiter shared by all extractors, pipeline metrics.
* Every fact keeps its provenance: `Fact <-SUPPORTS- Evidence (quote) -FROM-> Chunk -PART_OF-> Report`.

## Versions used

| Component | Version |
|---|---|
| Kafka | `apache/kafka:3.9.0` (KRaft) |
| Neo4j | `neo4j:5-community` |
| Redis | `redis:7-alpine` |
| LLM | Ollama 0.40.23, `qwen2.5:7b`, temperature 0.1, prompt `v2` |
| MITRE ATT&CK | Enterprise 20.1 (STIX bundle, downloaded 2026-12-17) |
| Corpus | 150 CISA advisories AA20–AA26, downloaded 2026-12-17 (`data/corpus/manifest.csv`) |
| Python | 3.12 in the containers, 3.11+ on the host |

Experiments were run on a MacBook Air, Apple M5 (10 cores: 4 performance, 6 efficiency), 24 GB RAM,
OrbStack (Docker 29.8.2) with 10 CPUs and 12 GB memory. Ollama runs natively on the host (Metal GPU).

## Requirements

* Docker (OrbStack or Docker Desktop), `make`
* Python 3.11+
* [Ollama](https://ollama.com) on the host, only for live extraction and for recording new
  responses: `ollama pull qwen2.5:7b`. The experiments use the mock LLM and do not need Ollama.

## Quick start

```bash
make venv     # local Python environment (.venv)
make up       # Kafka, Neo4j, Redis, Kafka UI
make init     # Kafka topics + Neo4j constraints
make smoke    # connectivity check
```

* Kafka UI: http://localhost:8080
* Neo4j Browser: http://localhost:7474 (user `neo4j`, password `pdipassword`)

Start the pipeline and ingest reports:

```bash
docker compose --profile pipeline up -d --build --scale extractor=2 extractor validator writer
.venv/bin/python -m pipeline.loader --reports AA21-243A        # one report
.venv/bin/python -m pipeline.loader                             # the whole corpus
.venv/bin/python tools/status.py --watch                        # lag per stage, graph counts, metrics
.venv/bin/python tools/dlq_summary.py --examples 2              # rejected facts and their reasons
.venv/bin/python tools/check_consistency.py                     # duplicate checks (exit 1 on violation)
```

By default the extractors call Ollama on the host. To use the mock LLM instead:

```bash
LLM_BASE_URL=http://mock-llm:11500 docker compose --profile pipeline up -d --build extractor validator writer mock-llm
```

`make down` stops everything (data is kept), `make clean-graph` empties the graph,
`scripts/reset.sh` resets topics, consumer groups, graph and metrics (`--with-cache` also the LLM cache).

## Data

```bash
.venv/bin/python data/fetch_cisa.py --limit 150      # corpus: text, URL, release and download date, sha256
.venv/bin/python data/build_aliases.py               # alias table from the ATT&CK STIX bundle
.venv/bin/python -m pipeline.chunking                # chunk statistics
```

The corpus (`data/corpus/`, 150 of 177 advisories found in the CISA sitemap, the newest ones) and the
alias table (`data/aliases.json`, with ATT&CK version and build date) are committed, so the
experiments can be repeated even if the web pages change.

### Recorded LLM responses

`recordings/recordings.jsonl` holds the real Ollama response for every chunk of the corpus
(2323 chunks, with latency and token counts). The mock LLM (`pipeline/mock_llm.py`) replays them with
configurable latency, concurrency limit, requests-per-minute quota (HTTP 429), error rate and output
variation. To record again (about 12 hours on the hardware above; recorded chunks are skipped):

```bash
.venv/bin/python tools/record_llm.py --workers 1
```

## Reproducing the experiments

All experiments drive the pipeline through Docker Compose with the mock LLM and write raw
measurements to `experiments/results/*.json`. Every measurement is repeated 3 times.

```bash
make up && make init
caffeinate -i bash experiments/run_all.sh        # everything, about 2.5 hours (caffeinate: macOS only)
QUICK=1 bash experiments/run_all.sh              # 1 repetition and a reduced grid, as a check
```

or one by one:

| Result | Command | Output |
|---|---|---|
| 1. Graph statistics | `.venv/bin/python experiments/graph_stats.py --reps 3` | `graph_stats.json`, `reference_graph_full.json` |
| 2. Backpressure | `.venv/bin/python experiments/backpressure.py --chunks 60 --reps 3` | `backpressure.json` |
| 3. Duplicates | `.venv/bin/python experiments/duplicates.py --reps 3` | `duplicates.json` |
| 4. Reprocessing | `.venv/bin/python experiments/reprocessing.py --reps 3` | `reprocessing.json` |
| 5. Quality | see *Labelled samples* below | `quality*.json` |

Then build all tables and plots from the raw measurements:

```bash
.venv/bin/python experiments/plot.py
```

* `experiments/results/tables.md` – all result tables (mean ± standard deviation)
* `experiments/results/plots/backpressure_throughput.png` – throughput vs. number of workers
* `experiments/results/plots/backpressure_lag.png` – consumer lag over time

What the experiments vary:

* **Backpressure**: 1/2/4/8 extractors × three LLM modes – a local LLM with a concurrency limit
  (1/2/4 requests at once, the rest queue), an API with a quota (60/120/240 requests/min, HTTP 429
  above it, exponential backoff), and the same API with the shared client-side rate limiter.
  60 chunks per run, 600 ms mock latency, cache off.
* **Duplicates**: cache on/off × idempotent writes on/off, the first 12 reports (140 chunks); each worker crashes
  with probability 0.05 per message before committing its offset and a random worker is killed
  (`docker kill`) every 10 s; a repeated LLM request gets a perturbed answer with probability 0.5.
  Compared with a reference run without failures.
* **Reprocessing**: graph built with validator rules `r1`, then rebuilt with rules `r2` by replaying
  `raw-facts` from offset 0 (no LLM calls) and compared with a clean `r2` build from scratch.

An interactive failure test is `experiments/kill_test.py`
(e.g. `--mock --crash-prob 0.1 --interval 5 --no-idempotent`).

## Validator rules

* `r1`: allowed entity and relation types, evidence quote must appear verbatim in the chunk, generic
  entity names, ATT&CK techniques, CVE format, sector list, alias normalization to ATT&CK names.
* `r2`: `r1` plus checks of names – descriptive actor names ("Iranian APT actors"), Windows API
  calls and command lines as tools, file names as malware; `AnyDesk.exe` is normalized to `AnyDesk`.

Selected with `RULES_VERSION=r1|r2` (container environment and the label tools).

## Labelled samples

* `data/labels/label_sheet.csv` – 15 reports, 567 facts; labels pre-annotated with an LLM and
  checked by the author.
* `data/labels/manual_sheet.csv` – 10 further reports, 80 facts, labelled by hand blind (no
  pre-annotation, no validator verdict shown).

Labelling rules and the commands to build and evaluate both samples with `r1` and `r2` are in
`data/labels/README.md`.

## Repository layout

| Path | Content |
|---|---|
| `pipeline/` | services (loader, extractor, validator, writer, mock LLM) and shared modules |
| `data/` | corpus download, corpus, alias table, labelled samples |
| `recordings/` | recorded real LLM responses (input of the mock LLM) |
| `cypher/` | constraints and consistency queries (`make consistency`) |
| `experiments/` | experiment, failure-injection and plotting scripts, raw results |
| `tools/` | status, DLQ summary, consistency check, label tools, LLM recorder |
| `scripts/` | topic creation and reset |
| `demo/` | live demo script (`DEMO.md`) and Neo4j queries |
| `report/` | technical report (PDF and LaTeX source) |
