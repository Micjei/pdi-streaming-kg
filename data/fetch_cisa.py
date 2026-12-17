"""Downloads CISA Cybersecurity Advisories (AAyy-nnnX) and stores them as plain text.

Output:
  data/corpus/<alert_code>.txt      extracted article text
  data/corpus/manifest.csv          alert_code, report_id, url, title, release_date, downloaded_at, sha256, n_chars

Usage (from the project root):
  .venv/bin/python data/fetch_cisa.py --limit 150
Already downloaded advisories are skipped, so the script can be re-run safely.
"""
import argparse
import csv
import hashlib
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx
import trafilatura

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline.ids import report_id  # noqa: E402

BASE = "https://www.cisa.gov"
# The HTML listing is filled by JavaScript, so advisory URLs are taken from the sitemap instead.
SITEMAP = BASE + "/sitemap.xml"
RSS = BASE + "/cybersecurity-advisories/cybersecurity-advisories.xml"   # fallback, latest items only
LOC_RE = re.compile(r"<loc>\s*([^<\s]+)\s*</loc>")
ADVISORY_RE = re.compile(r"/news-events/cybersecurity-advisories/(aa(\d{2})-(\d{3})([a-z]))\b", re.I)
TIME_RE = re.compile(r'<time[^>]*datetime="([^"]+)"')
H1_RE = re.compile(r"<h1[^>]*>(.*?)</h1>", re.S)
TAG_RE = re.compile(r"<[^>]+>")

CORPUS = Path(__file__).resolve().parent / "corpus"
MANIFEST = CORPUS / "manifest.csv"
FIELDS = ["alert_code", "report_id", "url", "title", "release_date", "downloaded_at", "sha256", "n_chars"]
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) PDI-student-project/1.0",
    "Accept": "text/html,application/xhtml+xml",
    "Accept-Language": "en-US,en;q=0.9",
}


def _codes_in(text: str) -> dict[str, tuple[int, int, str]]:
    """Find advisory codes in text; value is a sort key (year, day of year, letter)."""
    return {m[0].upper(): (int(m[1]), int(m[2]), m[3].lower()) for m in ADVISORY_RE.findall(text)}


def collect_links(client: httpx.Client, limit: int) -> list[tuple[str, str]]:
    """Collect (alert_code, url) from the sitemap, newest first. Falls back to the RSS feed."""
    found: dict[str, tuple[int, int, str]] = {}

    index = client.get(SITEMAP)
    index.raise_for_status()
    sub_sitemaps = LOC_RE.findall(index.text) if "<sitemapindex" in index.text else [SITEMAP]
    for url in sub_sitemaps:
        resp = client.get(url.replace("&amp;", "&"))
        if resp.status_code != 200:
            print(f"sitemap {url}: HTTP {resp.status_code}")
            continue
        new = _codes_in(resp.text)
        found.update(new)
        print(f"sitemap {url}: {len(new)} advisories (total {len(found)})")
        time.sleep(0.5)

    if not found:
        print("sitemap gave nothing, falling back to RSS (latest advisories only)")
        found = _codes_in(client.get(RSS).text)

    newest_first = sorted(found, key=found.get, reverse=True)[:limit]
    return [(code, f"{BASE}/news-events/cybersecurity-advisories/{code.lower()}") for code in newest_first]


def load_manifest() -> dict[str, dict]:
    if not MANIFEST.exists():
        return {}
    with MANIFEST.open(newline="", encoding="utf-8") as f:
        return {row["alert_code"]: row for row in csv.DictReader(f)}


def save_manifest(rows: dict[str, dict]) -> None:
    with MANIFEST.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        for code in sorted(rows):
            w.writerow(rows[code])


def fetch_one(client: httpx.Client, code: str, url: str) -> dict | None:
    resp = client.get(url)
    if resp.status_code != 200:
        print(f"  {code}: HTTP {resp.status_code}, skipped")
        return None
    html = resp.text
    text = trafilatura.extract(html, output_format="txt", include_tables=True, favor_recall=True)
    if not text or len(text) < 1000:
        print(f"  {code}: extracted text too short, skipped")
        return None

    h1 = H1_RE.search(html)
    title = TAG_RE.sub("", h1.group(1)).strip() if h1 else ""
    date = TIME_RE.search(html)

    (CORPUS / f"{code}.txt").write_text(text, encoding="utf-8")
    return {
        "alert_code": code,
        "report_id": report_id(url),
        "url": url,
        "title": title,
        "release_date": date.group(1)[:10] if date else "",
        "downloaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
        "n_chars": len(text),
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=150, help="number of advisories to download")
    ap.add_argument("--delay", type=float, default=1.0, help="seconds between requests (be polite)")
    args = ap.parse_args()

    CORPUS.mkdir(parents=True, exist_ok=True)
    rows = load_manifest()

    with httpx.Client(headers=HEADERS, timeout=30, follow_redirects=True) as client:
        links = collect_links(client, args.limit)
        print(f"\n{len(links)} advisories found, {len(rows)} already in manifest\n")
        for i, (code, url) in enumerate(links, 1):
            if code in rows and (CORPUS / f"{code}.txt").exists():
                continue
            print(f"[{i}/{len(links)}] {code} {url}")
            try:
                row = fetch_one(client, code, url)
            except httpx.HTTPError as e:
                print(f"  {code}: {e.__class__.__name__}, skipped")
                row = None
            if row:
                rows[code] = row
                save_manifest(rows)  # save after each report so an interrupted run loses nothing
            time.sleep(args.delay)

    total_chars = sum(int(r["n_chars"]) for r in rows.values())
    print(f"\nDone: {len(rows)} reports, {total_chars:,} characters, manifest: {MANIFEST}")


if __name__ == "__main__":
    main()
