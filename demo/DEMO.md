# Live demo (about 6 minutes of the 15-minute presentation)

Shows the three required points: (1) a new report ingested live with provenance, (2) a worker
killed during processing without duplicates, (3) a rejected fact in the dead-letter queue.
Uses the real LLM (Ollama, `qwen2.5:7b`). Commands are run from the repository root.

## Before the presentation (5 minutes)

```bash
make up && make init
bash scripts/reset.sh --with-cache          # empty topics, graph, metrics and LLM cache
ollama run qwen2.5:7b "ok"                   # load the model into GPU memory
docker compose --profile pipeline up -d --build --force-recreate --scale extractor=2 extractor validator writer
```

Open three windows: a terminal with `.venv/bin/python tools/status.py --watch`, Kafka UI
(http://localhost:8080, topics) and Neo4j Browser (http://localhost:7474) with the queries from
`demo/queries.cypher` saved as favourites.

## 1. New report, live (about 2 minutes)

```bash
.venv/bin/python -m pipeline.loader --reports AA21-243A
```

* status window: lag of `chunks` goes up and back to 0, `raw-facts` / `valid-facts` / `dlq` grow
* Neo4j: query 1 (table: subject, predicate, object, quote, chunk) and query 2 (graph:
  Report → Chunk → Evidence → Fact → Entity) – DarkSide and REvil targeting Energy, Food and
  Agriculture, IT, U.S.

## 2. Kill a worker during processing (about 2 minutes)

```bash
.venv/bin/python -m pipeline.loader --reports AA22-181A
docker compose ps extractor                  # while the status window shows lag > 0
docker kill projekt-extractor-1              # name from the line above
docker compose ps extractor                  # restarted by Docker (restart: on-failure)
```

* the status window keeps going; the killed extractor's partitions are processed after its restart
  (static membership) – the chunk it was working on is delivered again (at-least-once)
* when the lag is 0:

```bash
.venv/bin/python tools/check_consistency.py  # all checks 0
```

* Neo4j: query 4 (facts = distinct facts, evidence not duplicated) and query 3 (MedusaLocker edges)
* explain: the redelivered chunk hits the LLM cache in Redis (no second LLM call) and the writer
  uses deterministic ids + `MERGE`, so repeating a message changes nothing

## 3. Rejected fact in the DLQ (about 1 minute)

```bash
.venv/bin/python tools/dlq_summary.py --examples 1
```

or Kafka UI → topic `dlq` → open a message: the fact, `reason` (e.g. `type_pair_not_allowed` for
`MedusaLocker -EXPLOITS-> T1133`, `sector_not_in_list`, `technique_not_in_attack`), detail, chunk id,
rules version.

## If something goes wrong

* Ollama slow or busy: `LLM_BASE_URL=http://mock-llm:11500 docker compose --profile pipeline up -d --force-recreate extractor validator writer mock-llm`
  replays the recorded answers instead – the demo is the same, only faster.
* Fallback: a screen recording of the whole demo made beforehand.
