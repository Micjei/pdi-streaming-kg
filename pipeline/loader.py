"""Loader: reads the corpus, splits reports into chunks and publishes them to the `chunks` topic.

TODO (step 4):
  * read data/corpus/manifest.csv + text files
  * split text into overlapping chunks (~2000 chars, split on paragraph boundaries)
  * publish Chunk messages keyed by report_id
"""


def main() -> None:
    raise NotImplementedError("loader: implemented in step 4")


if __name__ == "__main__":
    main()
