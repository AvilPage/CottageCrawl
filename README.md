# Cottage Crawl

Free, monthly crawler for the [kagisearch/smallweb](https://github.com/kagisearch/smallweb)
feed list (~27k personal blog RSS/Atom feeds). Fetches every feed, tracks
crawl status in a local SQLite database, and archives every page's raw HTTP
response into standard [WARC](https://iipc.github.io/warc-specifications/)
files (one `.warc.gz` per domain) — no paid infra required.

## How it works

- **`cottagecrawl`** (installed from this repo) downloads `smallweb.txt` (the
  feed list), polls every feed concurrently (async `httpx` + `feedparser`),
  and upserts new entries into `data/cottage-crawl.db`. Re-running is
  idempotent: already-seen entries (deduped by feed + guid/link) are
  skipped, and per-feed health (last status, consecutive errors,
  ETag/Last-Modified) is tracked so future runs use conditional GETs and
  skip feeds checked too recently (`--recheck-hours`, default 6h).
- **`cottagecrawl crawl` also crawls each site's full pages by default.**
  After refreshing a feed's entries, it follows same-domain links from that
  site's homepage (depth-limited BFS, robots.txt respected) and archives the
  full raw HTTP response (status line, headers, body) of every page found
  into a per-domain WARC file under `data/warc/<first-letter>/<domain>.warc.gz`
  — the same archival format used by Common Crawl and the Internet Archive,
  readable with standard tools like `warcio`/`pywb`. Only lightweight
  metadata (URL, title, status code, byte offset/length into the WARC file)
  is kept in SQLite, which keeps the database itself small no matter how
  much page content is archived. This is scoped to the exact same set of
  sites the run just processed, so `--limit N` caps both the feed refresh
  *and* the page crawl to the first N sites. Pass `--skip-pages` to only
  refresh feed entries (the old behavior). Tune with `--depth`,
  `--max-pages-per-site`, `--no-archive` (skip archiving raw content, keep
  metadata only), `--warc-dir`, `--ignore-robots`, `--page-concurrency`,
  `--page-crawl-delay`.
- **One full crawl per calendar month**: `cottagecrawl crawl` records which
  month (`YYYY-MM`) each run belongs to and refuses to start a second full
  crawl in the same month (pass `--force` to override). Runs made with
  `--limit` (for testing) don't count against this — only unlimited, full
  crawls do. `cottagecrawl status` shows the crawl history/status per month.
- **`.github/workflows/crawl.yml`** runs the script on the 1st of every month
  via GitHub Actions cron, then commits the updated `data/cottage-crawl.db` back
  to the repository. On a **public** GitHub repo, Actions minutes are free
  and unlimited, so this costs nothing to run indefinitely. Because each
  domain's WARC file stays well under GitHub's 100MB per-file limit (pages
  are sharded by domain, not lumped into one giant archive), `data/warc/`
  can be committed directly too; for a full 40k-site crawl, consider
  publishing `data/warc/` via Git LFS or GitHub Releases instead of the
  normal working tree, since raw archived content will still add up to tens
  of GB over time even though the SQLite db itself stays small.
- **`cottagecrawl seed`** builds `index.txt` by fetching every source listed
  in `sources.txt` (one URL per line, e.g. smallweb's raw feed list or
  nownownow.txt) and merging/deduplicating the URLs found in each. By
  default it also collapses duplicate domains across sources (e.g. a blog
  listed both as its RSS feed in smallweb and its `/now` page in
  nownownow keeps only the first-seen URL for that domain, in source-file
  order) — use `--dedupe-by url` to disable and keep every distinct URL.
  Add a new source by adding a line to `sources.txt` — no code changes
  needed.
- **`cottagecrawl crawl` reads `index.txt` by default** (the file generated
  by `seed`) — run `seed` once before your first `crawl`. `--limit N`
  deterministically takes the first N URLs in `index.txt`, in file order
  (no rotation), so `--limit 1` always targets the same first site.
- **Page crawls don't repeat within the recheck window.** Each site's
  `pages_checked_at` is tracked separately from its feed's
  `last_checked_at`; by default (`--page-recheck-hours`, ~monthly) a site
  whose pages were already crawled recently is skipped entirely on
  subsequent `crawl`/`pages` runs — so re-running `cottagecrawl crawl
  --limit 1` repeatedly in the same month won't re-fetch that site's pages
  (pass `--page-recheck-hours 0` to force a re-crawl every time).
- **`cottagecrawl slashindex`** generates a CSV containing just the unique
  domain names found in `index.txt` (one domain per row, header `domain`),
  useful for quick domain-only exports/spreadsheets without any URL paths
  or scheme info.

## Setup

1. Push this directory to a new **public** GitHub repository (public repos
   get unlimited free Actions minutes; private repos get 2,000 free
   min/month, which is also enough for one monthly run).
2. That's it — the workflow runs automatically monthly. You can also trigger
   it manually from the Actions tab (`workflow_dispatch`).

## Local usage

```bash
# Install as a CLI (editable install picks up local changes)
pip install -e .
# or, with uv:
uv tool install --editable .

# 1. Build index.txt from sources.txt (run once, or whenever you edit sources.txt)
cottagecrawl seed                                        # reads sources.txt, writes index.txt
cottagecrawl seed --sources-file sources.txt --output index.txt
cottagecrawl seed --dedupe-by url                         # keep every URL, even if a domain repeats

# 2. Crawl -- reads index.txt by default
cottagecrawl crawl                                # crawls every site in index.txt
cottagecrawl crawl --concurrency 60 --timeout 15
cottagecrawl crawl --limit 10                     # first 10 sites in index.txt: entries + full site pages
cottagecrawl crawl --limit 1                      # always the same first site in index.txt
cottagecrawl crawl --limit 10 --skip-pages        # feed entries only, no page crawl (old behavior)
cottagecrawl crawl --force                        # re-run a full crawl even if this month's is done
cottagecrawl crawl --feeds-url other-list.txt     # crawl a different list instead of index.txt
cottagecrawl status                               # show feed/entry/page counts, health, status by month
cottagecrawl slashindex                           # writes domains.csv with unique domain names from index.txt
cottagecrawl slashindex --index index.txt --output domains.csv
cottagecrawl --version

# cottagecrawl crawl already does a full-site page crawl for every site it
# processes (see above), and skips a site's pages if they were crawled
# within --page-recheck-hours (default ~monthly), so repeated runs don't
# re-fetch the same pages. Use `cottagecrawl pages` standalone when you want
# to (re-)crawl pages for sites already in the database without re-fetching
# feeds -- e.g. a backfill pass with different depth/page limits, or after
# an earlier `--skip-pages` run.
cottagecrawl pages --limit 10 --depth 1 --max-pages 5   # quick test run
cottagecrawl pages                                       # depth=2, max 200 pages/site by default
cottagecrawl pages --no-archive                          # metadata only, skip writing WARC files
cottagecrawl pages --warc-dir /path/to/warc               # write archives somewhere other than data/warc
cottagecrawl pages --ignore-robots                       # not recommended
cottagecrawl export-warc                                  # one-off: migrate a legacy db with html/text
                                                            # columns into data/warc/, dropping those columns
```

You can also run it without installing, via `uv run`:

```bash
uv run cottagecrawl seed
uv run cottagecrawl crawl --limit 10
uv run cottagecrawl pages --limit 10 --depth 1 --max-pages 5
uv run cottagecrawl status
```

## Database schema

- `feeds` — one row per feed URL: title, site link, last check/success time,
  last status, consecutive error count, ETag/Last-Modified for conditional
  requests, and `pages_checked_at` (last time this site's full pages were
  crawled -- checked against `--page-recheck-hours` to skip re-crawling).
- `entries` — one row per post, deduplicated per feed by guid/link.
- `pages` — one row per crawled site page: url, title, status code,
  content length, link depth, and (unless `--no-archive`) a pointer
  (`warc_file`, `warc_offset`, `warc_length`) to that page's raw HTTP
  response record in a per-domain WARC file under `data/warc/`. The actual
  HTML/headers are *not* stored in SQLite -- only in the WARC files -- so
  the database stays small regardless of how much content is archived.
  Deduplicated per feed by url.
- `runs` — one row per crawl run: month (`YYYY-MM`), whether it was a limited
  test run, totals, successes, failures, new entries, pages fetched, new
  pages.

### Reading archived page content

Every page's raw response lives in `data/warc/<letter>/<domain>.warc.gz`, a
standard WARC file readable with [`warcio`](https://github.com/webrecorder/warcio)
or any other WARC-compatible tool. Random access via the stored pointer:

```python
import sqlite3, io
from warcio.archiveiterator import ArchiveIterator

con = sqlite3.connect("data/cottage-crawl.db")
url, warc_file, offset, length = con.execute(
    "SELECT url, warc_file, warc_offset, warc_length FROM pages WHERE id = ?", (123,)
).fetchone()[:4]
with open(f"data/warc/{warc_file}", "rb") as fh:
    fh.seek(offset)
    chunk = fh.read(length)
record = next(iter(ArchiveIterator(io.BytesIO(chunk))))
html = record.content_stream().read()
```

Or iterate every record in a domain's file sequentially with
`ArchiveIterator` directly on the open `.warc.gz` file, no offsets needed.

Query examples:

```sql
-- Newest posts across the whole smallweb, most recent first
SELECT f.title AS blog, e.title, e.link, e.published
FROM entries e JOIN feeds f ON f.id = e.feed_id
ORDER BY e.fetched_at DESC LIMIT 50;

-- Feeds that are consistently failing (candidates to drop)
SELECT url, last_status, consecutive_errors
FROM feeds WHERE consecutive_errors >= 3
ORDER BY consecutive_errors DESC;
```

## Scaling / cost notes

- ~27k feeds at concurrency 40 typically finishes well within GitHub Actions'
  6-hour job limit.
- SQLite committed to git works fine while the DB stays in the tens-to-low-
  hundreds of MB. If it grows much larger, switch the "Commit updated
  database" step to instead upload `data/cottage-crawl.db` to a free object store
  (Cloudflare R2 or Backblaze B2, both 10GB free) via their CLI/API instead
  of `git push`.
- Want continuous polling + a reading UI instead of a monthly batch job?
  Self-host [Miniflux](https://miniflux.app/) (open source, free) on an
  Oracle Cloud Free Tier VM and import `smallweb.txt` as an OPML feed list.
