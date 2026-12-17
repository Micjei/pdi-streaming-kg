"""Validator: checks raw facts, normalizes entity names, routes to `valid-facts` or `dlq`.

TODO (steps 4-5):
  * schema check (pydantic)
  * evidence quote must appear verbatim in chunk_text
  * allowed (subject_type, predicate, object_type) combinations
  * alias normalization using data/aliases.json (MITRE ATT&CK)
  * publish ValidFact keyed by subject_id, or RejectedFact to dlq with a reason
"""


def main() -> None:
    raise NotImplementedError("validator: implemented in steps 4-5")


if __name__ == "__main__":
    main()
