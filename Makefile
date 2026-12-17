NEO4J_PASSWORD ?= pdipassword
CYPHER = docker compose exec -T neo4j cypher-shell -u neo4j -p $(NEO4J_PASSWORD)

.PHONY: venv up down init topics constraints smoke status consistency clean-graph nuke

venv:            ## Create local Python environment
	python3 -m venv .venv && .venv/bin/pip install -U pip && .venv/bin/pip install -r requirements.txt

up:              ## Start infrastructure (Kafka, Neo4j, Redis, Kafka UI)
	docker compose up -d
	@echo "Waiting for services to become healthy..."
	@until [ "$$(docker inspect -f '{{.State.Health.Status}}' kafka)" = "healthy" ]; do sleep 2; done
	@until [ "$$(docker inspect -f '{{.State.Health.Status}}' neo4j)" = "healthy" ]; do sleep 2; done
	@echo "Infrastructure is up."

down:            ## Stop everything (data is kept in volumes)
	docker compose --profile pipeline down

init: topics constraints   ## Create Kafka topics and Neo4j constraints

topics:
	bash scripts/init_topics.sh

constraints:
	$(CYPHER) < cypher/constraints.cypher
	@echo "Neo4j constraints created."

smoke:           ## Check that all components are reachable
	.venv/bin/python tools/smoke_test.py

status:
	docker compose ps

consistency:     ## Run graph consistency checks
	$(CYPHER) < cypher/consistency.cypher

clean-graph:     ## Delete all nodes and relationships (keeps constraints)
	$(CYPHER) "MATCH (n) CALL { WITH n DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS;"

nuke:            ## Stop everything and DELETE all data volumes
	docker compose --profile pipeline down -v
