"""Writer: consumes valid facts and writes them to Neo4j with idempotent MERGE.

TODO (steps 4-5):
  * batch messages, run one UNWIND ... MERGE transaction per batch
  * commit Kafka offsets only after the Neo4j transaction succeeded
"""


def main() -> None:
    raise NotImplementedError("writer: implemented in steps 4-5")


if __name__ == "__main__":
    main()
