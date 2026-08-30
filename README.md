# Cottage Crawl

Free, monthly crawler for the [kagisearch/smallweb](https://github.com/kagisearch/smallweb)
feed list (~27k personal blog RSS/Atom feeds). Fetches every feed, stores new
posts in a local SQLite database, and re-commits the database back to the
repo on each run — no paid infra required.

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
  site's homepage (depth-limited BFS, robots.txt respected) and stores raw
  HTML + extracted readable text for every page found. This is scoped to
  the exact same set of sites the run just processed, so `--limit N` caps
  both the feed refresh *and* the page crawl to the first N sites. Pass
  `--skip-pages` to only refresh feed entries (the old behavior). Tune with
  `--depth`, `--max-pages-per-site`, `--no-html`, `--ignore-robots`,
  `--page-concurrency`, `--page-crawl-delay`.
- **One full crawl per calendar month**: `cottagecrawl crawl` records which
  month (`YYYY-MM`) each run belongs to and refuses to start a second full
  crawl in the same month (pass `--force` to override). Runs made with
  `--limit` (for testing) don't count against this — only unlimited, full
  crawls do. `cottagecrawl status` shows the crawl history/status per month.
- **`.github/workflows/crawl.yml`** runs the script on the 1st of every month
  via GitHub Actions cron, then commits the updated `data/cottage-crawl.db` back
  to the repository. On a **public** GitHub repo, Actions minutes are free
  and unlimited, so this costs nothing to run indefinitely.
- **`cottagecrawl seed`** builds `index.txt` by fetching every source listed
  in `sources.txt` (one URL per line, e.g. smallweb's raw feed list or
  nownownow.txt) and merging/deduplicating the URLs found in each. By
  default it also collapses duplicate domains across sources (e.g. a blog
  listed both as its RSS feed in smallweb and its `/now` page in
  nownownow keeps only the first-seen URL for that domain, in source-file
  order) — use `--dedupe-by url` to disable and keep every distinct URL.
  Add a new source by adding a line to `sources.txt` — no code changes
  needed. The resulting `index.txt` can be passed straight to
  `cottagecrawl crawl --feeds-url index.txt` (or `cottagecrawl pages`,
  since entries that aren't real feeds still get recorded and can be
  full-site crawled by URL).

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

cottagecrawl crawl                                # uses defaults (data/cottage-crawl.db)
cottagecrawl crawl --concurrency 60 --timeout 15
cottagecrawl crawl --limit 10                     # crawls entries + full site pages for the first 10 sites
cottagecrawl crawl --limit 10 --skip-pages        # feed entries only, no page crawl (old behavior)
cottagecrawl crawl --force                        # re-run a full crawl even if this month's is done
cottagecrawl status                               # show feed/entry/page counts, health, status by month
cottagecrawl --version

# Build index.txt by merging feed/site URLs from every source listed in
# sources.txt (e.g. kagisearch/smallweb's smallweb.txt, nownownow.txt).
# Auto-detects each source's shape: a plain newline list of URLs, or a
# tab-separated table with a "url" column. Add more sources by adding a
# line to sources.txt.
cottagecrawl seed                                        # reads sources.txt, writes index.txt
cottagecrawl seed --sources-file sources.txt --output index.txt
cottagecrawl seed --dedupe-by url                         # keep every URL, even if a domain repeats
cottagecrawl crawl --feeds-url index.txt                 # crawl using the generated index

# cottagecrawl crawl already does a full-site page crawl for every site it
# processes (see above). Use `cottagecrawl pages` standalone when you want to
# (re-)crawl pages for sites already in the database without re-fetching
# feeds -- e.g. a backfill pass with different depth/page limits, or after
# an earlier `--skip-pages` run.
cottagecrawl pages --limit 10 --depth 1 --max-pages 5   # quick test run
cottagecrawl pages                                       # depth=2, max 200 pages/site by default
cottagecrawl pages --no-html                             # save space: store extracted text only
cottagecrawl pages --ignore-robots                       # not recommended
```

You can also run it without installing, via `uv run`:

```bash
uv run cottagecrawl seed
uv run cottagecrawl crawl --feeds-url index.txt --limit 10
uv run cottagecrawl pages --limit 10 --depth 1 --max-pages 5
uv run cottagecrawl status
```

## Database schema

- `feeds` — one row per feed URL: title, site link, last check/success time,
  last status, consecutive error count, ETag/Last-Modified for conditional
  requests.
- `entries` — one row per post, deduplicated per feed by guid/link.
- `pages` — one row per crawled site page: url, title, extracted text,
  raw HTML (unless `--no-html`), status code, link depth. Deduplicated per
  feed by url.
- `runs` — one row per crawl run: month (`YYYY-MM`), whether it was a limited
  test run, totals, successes, failures, new entries, pages fetched, new
  pages.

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
