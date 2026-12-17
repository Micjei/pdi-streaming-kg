"""Splits report text into small chunks for the LLM and drops noise (IOC lists, code, signatures).

Reports are stored one paragraph per line. Chunks are built from whole paragraphs up to
`max_chars`; a paragraph longer than that is split on sentence boundaries.

Run `python -m pipeline.chunking` to print chunk statistics for the whole corpus.
"""
import re
from pathlib import Path

MAX_CHARS = 2000

_HASH = re.compile(r"\b[0-9a-fA-F]{32,64}\b")
_IP = re.compile(r"\b\d{1,3}(?:\[?\.\]?\d{1,3}){3}\b")
_DEFANGED = re.compile(r"\[\.\]|hxxps?://", re.I)
_CODE = re.compile(r"[{};$]|->|\bsid:|\brule\b|\bstrings:|\bcondition:")
_SENTENCE_END = re.compile(r"(?<=[.!?])\s+(?=[A-Z(\[])")
_WORD = re.compile(r"[A-Za-z]{3,}")


def is_noise(line: str) -> bool:
    """Heuristic: lines that are mostly indicators or code carry no extractable facts."""
    tokens = line.split()
    if not tokens:
        return True
    indicators = len(_HASH.findall(line)) + len(_IP.findall(line)) + len(_DEFANGED.findall(line))
    if indicators >= 2 and indicators / len(tokens) > 0.15:
        return True
    if len(_CODE.findall(line)) >= 4:
        return True
    words = len(_WORD.findall(line))
    return words / len(tokens) < 0.4  # mostly numbers, paths, symbols


def _split_long(paragraph: str, max_chars: int) -> list[str]:
    if len(paragraph) <= max_chars:
        return [paragraph]
    parts, current = [], ""
    for sentence in _SENTENCE_END.split(paragraph):
        if current and len(current) + len(sentence) + 1 > max_chars:
            parts.append(current)
            current = ""
        current = f"{current} {sentence}".strip()
    if current:
        parts.append(current)
    # a single sentence longer than max_chars is hard-cut
    return [p[i:i + max_chars] for p in parts for i in range(0, len(p), max_chars)]


def chunk_text(text: str, max_chars: int = MAX_CHARS, title: str | None = None) -> list[str]:
    """Split text into chunks. If `title` is given and the text starts with it, that line is dropped:
    the title is passed to the LLM separately as context, and as a line of text it produces bogus facts."""
    lines = text.splitlines()
    if title and lines and lines[0].strip() == title.strip():
        lines = lines[1:]

    paragraphs = []
    for line in lines:
        line = line.strip()
        if line and not is_noise(line):
            paragraphs.extend(_split_long(line, max_chars))

    chunks, current = [], ""
    for p in paragraphs:
        if current and len(current) + len(p) + 1 > max_chars:
            chunks.append(current)
            current = ""
        current = f"{current}\n{p}" if current else p
    if current:
        chunks.append(current)
    return chunks


if __name__ == "__main__":
    corpus = Path(__file__).resolve().parent.parent / "data" / "corpus"
    sizes, kept_chars, raw_chars = [], 0, 0
    for path in sorted(corpus.glob("*.txt")):
        text = path.read_text(encoding="utf-8")
        chunks = chunk_text(text, title=text.split("\n", 1)[0])
        raw_chars += len(text)
        kept_chars += sum(len(c) for c in chunks)
        sizes.append(len(chunks))
    print(f"reports: {len(sizes)}")
    print(f"chunks:  {sum(sizes)} total, {min(sizes)}-{max(sizes)} per report, avg {sum(sizes) / len(sizes):.1f}")
    print(f"text kept after noise filter: {kept_chars:,} / {raw_chars:,} chars ({kept_chars / raw_chars:.0%})")
