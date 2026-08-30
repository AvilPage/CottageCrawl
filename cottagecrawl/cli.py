#!/usr/bin/env python3
"""
Cottage Crawl
----------------
`cottagecrawl seed` merges feed/site URLs from sources.txt into index.txt.
`cottagecrawl crawl` reads index.txt (by default) and, for each site,
polls its RSS/Atom feed concurrently (async httpx + feedparser), then
crawls the full site (same-domain pages, depth-limited BFS) and stores
raw HTML + extracted readable text for every page. --limit N always takes
the first N sites in index.txt, deterministically.

Designed to be run on a schedule (e.g. monthly via GitHub Actions). Safe to
re-run repeatedly: feeds, entries, and pages are upserted/deduplicated, and
a site's pages aren't re-crawled within --page-recheck-hours (~monthly by
default), so repeated runs don't refetch pages already crawled this month.

Usage:
    cottagecrawl seed [--sources-file PATH] [--output PATH] [--dedupe-by {domain,url}]
    cottagecrawl crawl [--feeds-url URL] [--db PATH] [--concurrency N] [--timeout SECONDS]
                       [--limit N] [--recheck-hours HOURS] [--skip-pages]
                       [--depth N] [--max-pages-per-site N] [--no-html] [--ignore-robots]
                       [--page-recheck-hours HOURS]
    cottagecrawl pages [--db PATH] [--depth N] [--max-pages N] [--limit N] [--recheck-hours HOURS]
    cottagecrawl status [--db PATH]
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from html.parser import HTMLParser
from urllib.parse import urljoin, urlparse, urldefrag
from urllib.robotparser import RobotFileParser

import feedparser
import httpx
import trafilatura

DEFAULT_FEEDS_URL = "https://raw.githubusercontent.com/kagisearch/smallweb/main/smallweb.txt"
DEFAULT_SOURCES_FILE = Path("sources.txt")   # list of source URLs to merge into the index
DEFAULT_INDEX_PATH = Path("index.txt")       # generated, deduplicated list of feed/site URLs
DEFAULT_DB_PATH = Path("data") / "cottage-crawl.db"  # relative to the current working directory
DEFAULT_CONCURRENCY = 40
DEFAULT_TIMEOUT = 20.0
DEFAULT_RECHECK_HOURS = 6.0  # skip re-fetching a feed checked more recently than this
DEFAULT_PAGE_RECHECK_HOURS = 24.0 * 30  # ~monthly: skip re-crawling a site's pages checked more recently than this
DEFAULT_PAGE_CONCURRENCY = 10   # concurrent sites being crawled at once
DEFAULT_PAGE_DEPTH = 2          # max link-follow depth from the site homepage
DEFAULT_MAX_PAGES_PER_SITE = 200
DEFAULT_PAGE_CRAWL_DELAY = 0.2  # polite delay between requests to the same site
SKIP_EXTENSIONS = (
    ".jpg", ".jpeg", ".png", ".gif", ".svg", ".webp", ".ico", ".bmp",
    ".pdf", ".zip", ".tar", ".gz", ".mp3", ".mp4", ".mov", ".avi", ".webm",
    ".css", ".js", ".json", ".xml", ".woff", ".woff2", ".ttf", ".eot",
)
USER_AGENT = "cottage-crawl/1.0 (+https://github.com/kagisearch/smallweb; personal archive bot)"


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("cottage-crawl")

SCHEMA = """
CREATE TABLE IF NOT EXISTS feeds (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    url             TEXT UNIQUE NOT NULL,
    title           TEXT,
    site_link       TEXT,
    last_checked_at TEXT,
    last_success_at TEXT,
    last_status     TEXT,       -- 'ok', 'http_error', 'parse_error', 'timeout', 'connection_error'
    consecutive_errors INTEGER NOT NULL DEFAULT 0,
    etag            TEXT,
    last_modified   TEXT,
    pages_checked_at TEXT       -- last time this site's full pages were crawled
);

CREATE TABLE IF NOT EXISTS entries (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    feed_id     INTEGER NOT NULL REFERENCES feeds(id),
    guid        TEXT NOT NULL,
    title       TEXT,
    link        TEXT,
    published   TEXT,
    summary     TEXT,
    fetched_at  TEXT NOT NULL,
    UNIQUE(feed_id, guid)
);

CREATE INDEX IF NOT EXISTS idx_entries_feed ON entries(feed_id);
CREATE INDEX IF NOT EXISTS idx_entries_published ON entries(published);

CREATE TABLE IF NOT EXISTS pages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    feed_id     INTEGER NOT NULL REFERENCES feeds(id),
    url         TEXT NOT NULL,
    title       TEXT,
    text        TEXT,           -- extracted readable article text
    html        TEXT,           -- raw page HTML (nullable if --no-html)
    status_code INTEGER,
    depth       INTEGER NOT NULL,
    fetched_at  TEXT NOT NULL,
    UNIQUE(feed_id, url)
);

CREATE INDEX IF NOT EXISTS idx_pages_feed ON pages(feed_id);

CREATE TABLE IF NOT EXISTS runs (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    month           TEXT,        -- 'YYYY-MM', the crawl period this run belongs to
    limited         INTEGER NOT NULL DEFAULT 0,  -- 1 if run with --limit (doesn't count as the month's full crawl)
    started_at      TEXT NOT NULL,
    finished_at     TEXT,
    feeds_total     INTEGER,
    feeds_ok        INTEGER,
    feeds_failed    INTEGER,
    new_entries     INTEGER,
    pages_fetched   INTEGER,     -- total site pages fetched this run (0 if --skip-pages)
    new_pages       INTEGER      -- newly-seen site pages this run
);
"""


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def current_month() -> str:
    """Current crawl period identifier, e.g. '2026-08'."""
    return datetime.now(timezone.utc).strftime("%Y-%m")


def hours_since(iso_str: str | None) -> float:
    """Return hours elapsed since iso_str, or infinity if unset/unparseable."""
    if not iso_str:
        return float("inf")
    try:
        then = datetime.fromisoformat(iso_str)
    except ValueError:
        return float("inf")
    return (datetime.now(timezone.utc) - then).total_seconds() / 3600.0


def init_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.executescript(SCHEMA)
    # Migrate older databases created before the `month` column existed.
    existing_cols = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
    if "month" not in existing_cols:
        conn.execute("ALTER TABLE runs ADD COLUMN month TEXT")
        conn.execute(
            "UPDATE runs SET month = substr(started_at, 1, 7) WHERE month IS NULL"
        )
    if "limited" not in existing_cols:
        conn.execute("ALTER TABLE runs ADD COLUMN limited INTEGER NOT NULL DEFAULT 0")
    if "pages_fetched" not in existing_cols:
        conn.execute("ALTER TABLE runs ADD COLUMN pages_fetched INTEGER")
    if "new_pages" not in existing_cols:
        conn.execute("ALTER TABLE runs ADD COLUMN new_pages INTEGER")
    feeds_cols = {row[1] for row in conn.execute("PRAGMA table_info(feeds)")}
    if "pages_checked_at" not in feeds_cols:
        conn.execute("ALTER TABLE feeds ADD COLUMN pages_checked_at TEXT")
    conn.commit()
    return conn


def dedupe_preserve_order(items: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            out.append(item)
    return out


async def fetch_feed_list(client: httpx.AsyncClient, feeds_url: str) -> list[str]:
    """Load a newline-delimited URL list from either an http(s) URL or a local file path."""
    if feeds_url.startswith("http://") or feeds_url.startswith("https://"):
        resp = await client.get(feeds_url, timeout=30.0)
        resp.raise_for_status()
        text = resp.text
    else:
        path = Path(feeds_url)
        if not path.exists():
            raise FileNotFoundError(
                f"Feed list not found: {path}. Run `cottagecrawl seed` first to generate it "
                f"(or pass --feeds-url to point at a different list)."
            )
        text = path.read_text()
    urls = [line.strip() for line in text.splitlines() if line.strip() and not line.startswith("#")]
    return dedupe_preserve_order(urls)


def parse_source_text(text: str) -> list[str]:
    """Extract URLs from raw source text.

    Auto-detects two shapes:
    - a tab-separated table with a header row containing a "url" column
      (e.g. nownownow.txt) -- only that column is extracted.
    - a plain newline-delimited list of URLs, one per line (e.g. smallweb.txt).
    """
    lines = [line for line in text.splitlines() if line.strip()]
    if not lines:
        return []

    header = lines[0].split("\t")
    if len(header) > 1:
        header_lower = [h.strip().lower() for h in header]
        if "url" in header_lower:
            col = header_lower.index("url")
            urls = []
            for line in lines[1:]:
                fields = line.split("\t")
                if col < len(fields):
                    url = fields[col].strip()
                    if url:
                        urls.append(url)
            return urls

    # Fall back to treating every non-comment line as a bare URL.
    return [line.strip() for line in lines if line.strip() and not line.strip().startswith("#")]


async def fetch_source(client: httpx.AsyncClient, source_url: str, timeout: float) -> list[str]:
    resp = await client.get(source_url, headers={"User-Agent": USER_AGENT}, timeout=timeout, follow_redirects=True)
    resp.raise_for_status()
    return parse_source_text(resp.text)


def load_sources_file(sources_file: Path) -> list[str]:
    if not sources_file.exists():
        raise FileNotFoundError(
            f"Sources file not found: {sources_file}. Create it with one source URL per line."
        )
    text = sources_file.read_text()
    return [
        line.strip()
        for line in text.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]


def normalize_domain(url: str) -> str:
    """Registrable-ish domain for dedup purposes: lowercased netloc, no 'www.', no port."""
    netloc = urlparse(url).netloc.lower()
    netloc = netloc.split("@")[-1]  # drop userinfo, if any
    netloc = netloc.split(":")[0]   # drop port
    if netloc.startswith("www."):
        netloc = netloc[4:]
    return netloc


def dedupe_by_domain(urls: list[str]) -> tuple[list[str], int]:
    """Keep only the first URL seen per domain (order = priority). Returns (kept, num_dropped)."""
    seen_domains: set[str] = set()
    kept: list[str] = []
    dropped = 0
    for url in urls:
        domain = normalize_domain(url)
        if not domain or domain in seen_domains:
            dropped += 1
            continue
        seen_domains.add(domain)
        kept.append(url)
    return kept, dropped


async def run_seed(sources_file: Path, output_path: Path, timeout: float, dedupe_by: str = "domain") -> None:
    """Fetch every source in `sources_file`, merge + dedupe the URLs, write to `output_path`."""
    sources = load_sources_file(sources_file)
    if not sources:
        log.warning("No sources found in %s", sources_file)
        return
    log.info("Fetching %d source(s) from %s", len(sources), sources_file)

    all_urls: list[str] = []
    async with httpx.AsyncClient(http2=False) as client:
        for source_url in sources:
            try:
                urls = await fetch_source(client, source_url, timeout)
            except httpx.HTTPError as exc:
                log.warning("Failed to fetch source %s: %s", source_url, exc)
                continue
            log.info("  %s -> %d URLs", source_url, len(urls))
            all_urls.extend(urls)

    valid = [u for u in all_urls if u.startswith("http://") or u.startswith("https://")]
    skipped = len(all_urls) - len(valid)
    if skipped:
        log.info("Skipped %d non-URL entries", skipped)

    # De-dupe by exact URL first (preserves source-priority order: earlier
    # sources in sources.txt win ties), then optionally collapse to one URL
    # per domain so the same site listed in multiple sources isn't crawled twice.
    exact_deduped = dedupe_preserve_order(valid)
    if dedupe_by == "domain":
        domain_deduped, dropped = dedupe_by_domain(exact_deduped)
        if dropped:
            log.info(
                "Collapsed %d duplicate-domain URL(s): %d unique URLs -> %d unique domains",
                dropped, len(exact_deduped), len(domain_deduped),
            )
        final_urls = domain_deduped
    else:
        final_urls = exact_deduped

    deduped = sorted(final_urls)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w") as f:
        f.write(f"# Generated by `cottagecrawl seed` on {now_iso()}\n")
        f.write(f"# Sources: {', '.join(sources)}\n")
        for url in deduped:
            f.write(url + "\n")

    log.info("Wrote %d unique URLs to %s", len(deduped), output_path)


def upsert_feed_id(conn: sqlite3.Connection, url: str) -> int:
    cur = conn.execute("SELECT id FROM feeds WHERE url = ?", (url,))
    row = cur.fetchone()
    if row:
        return row[0]
    cur = conn.execute("INSERT INTO feeds (url) VALUES (?)", (url,))
    return cur.lastrowid


async def process_feed(
    client: httpx.AsyncClient,
    conn: sqlite3.Connection,
    sem: asyncio.Semaphore,
    url: str,
    timeout: float,
    recheck_hours: float = DEFAULT_RECHECK_HOURS,
) -> tuple[str, int, int]:
    """Fetch + parse one feed, store new entries. Returns (status, new_entry_count, feed_id)."""
    async with sem:
        feed_id = upsert_feed_id(conn, url)
        conn.commit()

        cur = conn.execute(
            "SELECT etag, last_modified, last_checked_at FROM feeds WHERE id = ?", (feed_id,)
        )
        etag, last_modified, last_checked_at = cur.fetchone()

        if recheck_hours > 0 and hours_since(last_checked_at) < recheck_hours:
            return "skipped", 0, feed_id

        headers = {"User-Agent": USER_AGENT}
        if etag:
            headers["If-None-Match"] = etag
        if last_modified:
            headers["If-Modified-Since"] = last_modified

        status = "ok"
        new_count = 0
        try:
            resp = await client.get(url, headers=headers, timeout=timeout, follow_redirects=True)
            if resp.status_code == 304:
                status = "ok"  # not modified, nothing new
            elif resp.status_code >= 400:
                status = "http_error"
            else:
                parsed = feedparser.parse(resp.content)
                if parsed.bozo and not parsed.entries:
                    status = "parse_error"
                else:
                    feed_title = parsed.feed.get("title")
                    site_link = parsed.feed.get("link")
                    conn.execute(
                        "UPDATE feeds SET title = COALESCE(?, title), site_link = COALESCE(?, site_link), "
                        "etag = ?, last_modified = ? WHERE id = ?",
                        (feed_title, site_link, resp.headers.get("ETag"), resp.headers.get("Last-Modified"), feed_id),
                    )
                    fetched_at = now_iso()
                    for entry in parsed.entries:
                        guid = entry.get("id") or entry.get("link") or entry.get("title")
                        if not guid:
                            continue
                        published = entry.get("published") or entry.get("updated")
                        try:
                            cur = conn.execute(
                                "INSERT INTO entries (feed_id, guid, title, link, published, summary, fetched_at) "
                                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                                (
                                    feed_id,
                                    guid,
                                    entry.get("title"),
                                    entry.get("link"),
                                    published,
                                    entry.get("summary"),
                                    fetched_at,
                                ),
                            )
                            if cur.rowcount:
                                new_count += 1
                        except sqlite3.IntegrityError:
                            pass  # already have this entry
        except httpx.TimeoutException:
            status = "timeout"
        except httpx.HTTPError:
            status = "connection_error"
        except Exception:  # noqa: BLE001 - keep crawling regardless of per-feed failure
            log.exception("Unexpected error processing %s", url)
            status = "parse_error"

        checked_at = now_iso()
        if status == "ok":
            conn.execute(
                "UPDATE feeds SET last_checked_at = ?, last_success_at = ?, last_status = ?, "
                "consecutive_errors = 0 WHERE id = ?",
                (checked_at, checked_at, status, feed_id),
            )
        else:
            conn.execute(
                "UPDATE feeds SET last_checked_at = ?, last_status = ?, "
                "consecutive_errors = consecutive_errors + 1 WHERE id = ?",
                (checked_at, status, feed_id),
            )
        conn.commit()
        return status, new_count, feed_id


class _LinkExtractor(HTMLParser):
    """Minimal stdlib HTML parser that collects <a href> targets."""

    def __init__(self) -> None:
        super().__init__()
        self.links: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() != "a":
            return
        for name, value in attrs:
            if name.lower() == "href" and value:
                self.links.append(value)
                break


def extract_links(base_url: str, html: str) -> list[str]:
    """Return absolute, same-domain, http(s) links found in `html`, minus fragments/binaries."""
    parser = _LinkExtractor()
    try:
        parser.feed(html)
    except Exception:  # noqa: BLE001 - malformed HTML shouldn't crash the crawl
        return []
    base_netloc = urlparse(base_url).netloc
    out: list[str] = []
    seen: set[str] = set()
    for href in parser.links:
        absolute = urljoin(base_url, href)
        absolute, _frag = urldefrag(absolute)
        parsed = urlparse(absolute)
        if parsed.scheme not in ("http", "https"):
            continue
        if parsed.netloc != base_netloc:
            continue
        if parsed.path.lower().endswith(SKIP_EXTENSIONS):
            continue
        if absolute not in seen:
            seen.add(absolute)
            out.append(absolute)
    return out


class RobotsCache:
    """Fetches and caches robots.txt permissions per domain."""

    def __init__(self, client: httpx.AsyncClient, user_agent: str) -> None:
        self._client = client
        self._user_agent = user_agent
        self._parsers: dict[str, RobotFileParser] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    async def can_fetch(self, url: str) -> bool:
        parsed = urlparse(url)
        origin = f"{parsed.scheme}://{parsed.netloc}"
        lock = self._locks.setdefault(origin, asyncio.Lock())
        async with lock:
            if origin not in self._parsers:
                rp = RobotFileParser()
                try:
                    resp = await self._client.get(
                        urljoin(origin, "/robots.txt"),
                        headers={"User-Agent": self._user_agent},
                        timeout=10.0,
                    )
                    if resp.status_code >= 400:
                        rp.parse([])  # no robots.txt -> allow all
                    else:
                        rp.parse(resp.text.splitlines())
                except httpx.HTTPError:
                    rp.parse([])  # be permissive if robots.txt is unreachable
                self._parsers[origin] = rp
        return self._parsers[origin].can_fetch(self._user_agent, url)


def extract_title_text(html: str, url: str) -> tuple[str | None, str | None]:
    """Best-effort readable title/text extraction via trafilatura."""
    try:
        text = trafilatura.extract(html, url=url, include_comments=False, favor_recall=False)
    except Exception:  # noqa: BLE001 - never let extraction crash the crawl
        text = None
    title = None
    try:
        metadata = trafilatura.extract_metadata(html, default_url=url)
        if metadata:
            title = metadata.title
    except Exception:  # noqa: BLE001
        title = None
    return title, text


async def crawl_site(
    client: httpx.AsyncClient,
    conn: sqlite3.Connection,
    robots: RobotsCache,
    feed_id: int,
    start_url: str,
    max_depth: int,
    max_pages: int,
    timeout: float,
    store_html: bool,
    respect_robots: bool,
    crawl_delay: float,
    recheck_hours: float = DEFAULT_PAGE_RECHECK_HOURS,
) -> tuple[bool, int, int]:
    """BFS-crawl one site starting at start_url. Returns (skipped, pages_fetched, pages_new)."""
    cur = conn.execute("SELECT pages_checked_at FROM feeds WHERE id = ?", (feed_id,))
    row = cur.fetchone()
    pages_checked_at = row[0] if row else None
    if recheck_hours > 0 and hours_since(pages_checked_at) < recheck_hours:
        return True, 0, 0

    existing_urls = {
        row[0] for row in conn.execute("SELECT url FROM pages WHERE feed_id = ?", (feed_id,))
    }
    visited: set[str] = set()
    queue: list[tuple[str, int]] = [(start_url, 0)]
    fetched = 0
    new_pages = 0

    while queue and fetched < max_pages:
        url, depth = queue.pop(0)
        if url in visited:
            continue
        visited.add(url)

        if respect_robots and not await robots.can_fetch(url):
            continue

        try:
            resp = await client.get(
                url, headers={"User-Agent": USER_AGENT}, timeout=timeout, follow_redirects=True
            )
        except httpx.HTTPError:
            continue

        fetched += 1
        content_type = resp.headers.get("content-type", "")
        html = resp.text if "html" in content_type or content_type == "" else None
        title = text = None
        if html:
            title, text = extract_title_text(html, url)

        is_new = url not in existing_urls
        conn.execute(
            "INSERT INTO pages (feed_id, url, title, text, html, status_code, depth, fetched_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(feed_id, url) DO UPDATE SET title=excluded.title, text=excluded.text, "
            "html=excluded.html, status_code=excluded.status_code, fetched_at=excluded.fetched_at",
            (feed_id, url, title, text, html if store_html else None, resp.status_code, depth, now_iso()),
        )
        conn.commit()
        if is_new:
            new_pages += 1

        if html and depth < max_depth:
            for link in extract_links(url, html):
                if link not in visited:
                    queue.append((link, depth + 1))

        if crawl_delay:
            await asyncio.sleep(crawl_delay)

    conn.execute("UPDATE feeds SET pages_checked_at = ? WHERE id = ?", (now_iso(), feed_id))
    conn.commit()
    return False, fetched, new_pages


async def process_site_pages(
    client: httpx.AsyncClient,
    conn: sqlite3.Connection,
    robots: RobotsCache,
    sem: asyncio.Semaphore,
    feed_id: int,
    start_url: str,
    max_depth: int,
    max_pages: int,
    timeout: float,
    store_html: bool,
    respect_robots: bool,
    crawl_delay: float,
    recheck_hours: float = DEFAULT_PAGE_RECHECK_HOURS,
) -> tuple[str, int, int]:
    async with sem:
        try:
            skipped, fetched, new_pages = await crawl_site(
                client, conn, robots, feed_id, start_url, max_depth, max_pages,
                timeout, store_html, respect_robots, crawl_delay, recheck_hours,
            )
            return ("skipped" if skipped else "ok"), fetched, new_pages
        except Exception:  # noqa: BLE001 - keep crawling other sites regardless of per-site failure
            log.exception("Unexpected error crawling site %s", start_url)
            return "error", 0, 0


async def run_pages(
    db_path: Path,
    concurrency: int,
    timeout: float,
    max_depth: int,
    max_pages: int,
    limit: int | None,
    store_html: bool,
    respect_robots: bool,
    crawl_delay: float,
    recheck_hours: float = DEFAULT_PAGE_RECHECK_HOURS,
) -> None:
    conn = init_db(db_path)
    rows = conn.execute(
        "SELECT id, COALESCE(site_link, url) FROM feeds WHERE site_link IS NOT NULL OR url IS NOT NULL"
    ).fetchall()
    if limit is not None:
        rows = rows[:limit]
    log.info("Crawling pages for %d sites (depth=%d, max_pages_per_site=%d)", len(rows), max_depth, max_pages)

    async with httpx.AsyncClient(http2=False) as client:
        robots = RobotsCache(client, USER_AGENT)
        sem = asyncio.Semaphore(concurrency)
        tasks = [
            asyncio.create_task(
                process_site_pages(
                    client, conn, robots, sem, feed_id, start_url, max_depth, max_pages,
                    timeout, store_html, respect_robots, crawl_delay, recheck_hours,
                )
            )
            for feed_id, start_url in rows
        ]
        total = len(tasks)
        results: list[tuple[str, int, int]] = []
        t0 = time.monotonic()
        log_every = max(1, total // 100) if total else 1
        for completed, task in enumerate(asyncio.as_completed(tasks), start=1):
            result = await task
            results.append(result)
            if completed % log_every == 0 or completed == total:
                ok_so_far = sum(1 for status, _, _ in results if status == "ok")
                pages_so_far = sum(f for _, f, _ in results)
                new_so_far = sum(n for _, _, n in results)
                skipped_so_far = sum(1 for status, _, _ in results if status == "skipped")
                pct = completed / total * 100 if total else 100
                log.info(
                    "Progress: %d/%d sites (%.1f%%) | ok=%d skipped=%d pages_fetched=%d new_pages=%d",
                    completed, total, pct, ok_so_far, skipped_so_far, pages_so_far, new_so_far,
                )
        elapsed = time.monotonic() - t0

    ok = sum(1 for status, _, _ in results if status == "ok")
    skipped = sum(1 for status, _, _ in results if status == "skipped")
    total_pages = sum(f for _, f, _ in results)
    new_pages = sum(n for _, _, n in results)
    conn.close()
    log.info(
        "Done in %.1fs: %d sites, %d ok, %d skipped, %d pages fetched, %d new pages",
        elapsed, len(rows), ok, skipped, total_pages, new_pages,
    )


async def run(
    feeds_url: str,
    db_path: Path,
    concurrency: int,
    timeout: float,
    limit: int | None = None,
    recheck_hours: float = DEFAULT_RECHECK_HOURS,
    force: bool = False,
    skip_pages: bool = False,
    page_concurrency: int = DEFAULT_PAGE_CONCURRENCY,
    page_depth: int = DEFAULT_PAGE_DEPTH,
    max_pages_per_site: int = DEFAULT_MAX_PAGES_PER_SITE,
    store_html: bool = True,
    respect_robots: bool = True,
    page_crawl_delay: float = DEFAULT_PAGE_CRAWL_DELAY,
    page_recheck_hours: float = DEFAULT_PAGE_RECHECK_HOURS,
) -> None:
    conn = init_db(db_path)
    month = current_month()
    is_limited = limit is not None

    existing = conn.execute(
        "SELECT id, started_at, finished_at FROM runs "
        "WHERE month = ? AND limited = 0 AND finished_at IS NOT NULL ORDER BY id DESC LIMIT 1",
        (month,),
    ).fetchone()
    if existing and not force and not is_limited:
        _, prior_started_at, prior_finished_at = existing
        log.info(
            "Already completed a full crawl for %s (started %s, finished %s). "
            "Use --force to run again this month.",
            month, prior_started_at, prior_finished_at,
        )
        conn.close()
        return

    started_at = now_iso()
    run_cur = conn.execute(
        "INSERT INTO runs (month, limited, started_at) VALUES (?, ?, ?)",
        (month, int(is_limited), started_at),
    )
    run_id = run_cur.lastrowid
    conn.commit()

    async with httpx.AsyncClient(http2=False) as client:
        log.info("Fetching feed list from %s", feeds_url)
        urls = await fetch_feed_list(client, feeds_url)
        if limit is not None:
            # Deterministic: always the first N URLs in list order (e.g. index.txt
            # from `cottagecrawl seed`), not rotated/reordered by staleness.
            urls = urls[:limit]
        log.info("Loaded %d feed URLs", len(urls))

        sem = asyncio.Semaphore(concurrency)
        t0 = time.monotonic()
        total = len(urls)
        results: list[tuple[str, int, int]] = []
        tasks = [
            asyncio.create_task(process_feed(client, conn, sem, url, timeout, recheck_hours))
            for url in urls
        ]
        log_every = max(1, total // 100) if total else 1  # ~100 progress lines max
        for completed, task in enumerate(asyncio.as_completed(tasks), start=1):
            result = await task
            results.append(result)
            if completed % log_every == 0 or completed == total:
                ok_so_far = sum(1 for status, _, _ in results if status == "ok")
                skipped_so_far = sum(1 for status, _, _ in results if status == "skipped")
                failed_so_far = completed - ok_so_far - skipped_so_far
                new_so_far = sum(n for _, n, _ in results)
                pct = completed / total * 100 if total else 100
                log.info(
                    "Progress: %d/%d feeds (%.1f%%) | ok=%d skipped=%d failed=%d new_entries=%d",
                    completed, total, pct, ok_so_far, skipped_so_far, failed_so_far, new_so_far,
                )

        ok = sum(1 for status, _, _ in results if status == "ok")
        skipped = sum(1 for status, _, _ in results if status == "skipped")
        failed = len(results) - ok - skipped
        new_entries = sum(n for _, n, _ in results)

        pages_fetched_total = 0
        new_pages_total = 0
        if not skip_pages:
            # Full-site crawl of the exact same sites just processed above, so
            # --limit scopes both the feed refresh and the page crawl together.
            feed_ids = [feed_id for _, _, feed_id in results]
            placeholders = ",".join("?" * len(feed_ids)) if feed_ids else ""
            site_rows = (
                conn.execute(
                    f"SELECT id, COALESCE(site_link, url) FROM feeds WHERE id IN ({placeholders})",
                    feed_ids,
                ).fetchall()
                if feed_ids
                else []
            )
            log.info(
                "Crawling full site pages for %d sites (depth=%d, max_pages_per_site=%d)",
                len(site_rows), page_depth, max_pages_per_site,
            )
            robots = RobotsCache(client, USER_AGENT)
            page_sem = asyncio.Semaphore(page_concurrency)
            page_tasks = [
                asyncio.create_task(
                    process_site_pages(
                        client, conn, robots, page_sem, feed_id, start_url, page_depth, max_pages_per_site,
                        timeout, store_html, respect_robots, page_crawl_delay, page_recheck_hours,
                    )
                )
                for feed_id, start_url in site_rows
            ]
            page_total = len(page_tasks)
            page_results: list[tuple[str, int, int]] = []
            page_log_every = max(1, page_total // 100) if page_total else 1
            for completed, task in enumerate(asyncio.as_completed(page_tasks), start=1):
                page_results.append(await task)
                if completed % page_log_every == 0 or completed == page_total:
                    pages_skipped_so_far = sum(1 for status, _, _ in page_results if status == "skipped")
                    pages_so_far = sum(f for _, f, _ in page_results)
                    new_pages_so_far = sum(n for _, _, n in page_results)
                    pct = completed / page_total * 100 if page_total else 100
                    log.info(
                        "Pages progress: %d/%d sites (%.1f%%) | skipped=%d pages_fetched=%d new_pages=%d",
                        completed, page_total, pct, pages_skipped_so_far, pages_so_far, new_pages_so_far,
                    )
            pages_fetched_total = sum(f for _, f, _ in page_results)
            new_pages_total = sum(n for _, _, n in page_results)

        elapsed = time.monotonic() - t0

    conn.execute(
        "UPDATE runs SET finished_at = ?, feeds_total = ?, feeds_ok = ?, feeds_failed = ?, new_entries = ?, "
        "pages_fetched = ?, new_pages = ? WHERE id = ?",
        (now_iso(), len(urls), ok, failed, new_entries, pages_fetched_total, new_pages_total, run_id),
    )
    conn.commit()
    conn.close()

    log.info(
        "Done in %.1fs: %d feeds total, %d ok, %d skipped, %d failed, %d new entries, "
        "%d pages fetched, %d new pages",
        elapsed, len(urls), ok, skipped, failed, new_entries, pages_fetched_total, new_pages_total,
    )


def cmd_status(db_path: Path) -> None:
    """Print a summary of the crawl database: feed/entry counts, health, and last run."""
    if not db_path.exists():
        print(f"No database found at {db_path}. Run `cottagecrawl crawl` first.")
        return

    conn = sqlite3.connect(db_path)
    try:
        feeds_total = conn.execute("SELECT COUNT(*) FROM feeds").fetchone()[0]
        entries_total = conn.execute("SELECT COUNT(*) FROM entries").fetchone()[0]
        pages_total = conn.execute("SELECT COUNT(*) FROM pages").fetchone()[0]
        pages_sites = conn.execute("SELECT COUNT(DISTINCT feed_id) FROM pages").fetchone()[0]

        status_rows = conn.execute(
            "SELECT COALESCE(last_status, 'never_checked') AS status, COUNT(*) "
            "FROM feeds GROUP BY status ORDER BY COUNT(*) DESC"
        ).fetchall()

        failing_rows = conn.execute(
            "SELECT url, last_status, consecutive_errors FROM feeds "
            "WHERE consecutive_errors >= 3 ORDER BY consecutive_errors DESC LIMIT 10"
        ).fetchall()

        db_size_mb = db_path.stat().st_size / (1024 * 1024)

        print(f"Database: {db_path} ({db_size_mb:.1f} MB)")
        print(f"Feeds:    {feeds_total}")
        print(f"Entries:  {entries_total}")
        print(f"Pages:    {pages_total} (from {pages_sites} sites)")
        print()
        print("Feed status breakdown:")
        for status, count in status_rows:
            print(f"  {status:<18} {count}")

        if failing_rows:
            print()
            print("Top persistently failing feeds (>= 3 consecutive errors):")
            for url, status, errors in failing_rows:
                print(f"  {errors:>3} errors  {status:<16} {url}")

        monthly_rows = conn.execute(
            "SELECT month, limited, started_at, finished_at, feeds_total, feeds_ok, feeds_failed, new_entries "
            "FROM runs WHERE month IS NOT NULL ORDER BY month DESC, id DESC"
        ).fetchall()

        print()
        print("Crawl status by month:")
        if not monthly_rows:
            print("  No runs recorded yet.")
        else:
            seen_months: set[str] = set()
            for month, limited, started_at, finished_at, r_total, r_ok, r_failed, r_new in monthly_rows:
                # Only show the latest full crawl per month as the headline row,
                # plus a note about test/--limit runs in that same month.
                if month in seen_months:
                    continue
                if limited:
                    continue
                seen_months.add(month)
                state = "done" if finished_at else "in progress / interrupted"
                print(
                    f"  {month}  [{state:<24}] feeds: total={r_total} ok={r_ok} failed={r_failed}"
                    f"  new_entries={r_new}  (started {started_at}, finished {finished_at or '-'})"
                )
            this_month = current_month()
            if this_month not in seen_months:
                print(f"  {this_month}  [not yet crawled          ] run `cottagecrawl crawl` to fill this month")
    finally:
        conn.close()


def main() -> None:
    from cottagecrawl import __version__

    parser = argparse.ArgumentParser(prog="cottagecrawl", description=__doc__)
    parser.add_argument("--version", action="version", version=f"cottagecrawl {__version__}")
    subparsers = parser.add_subparsers(dest="command")

    seed_parser = subparsers.add_parser(
        "seed", help="Generate index.txt by merging feed/site URLs from sources.txt"
    )
    seed_parser.add_argument("--sources-file", default=str(DEFAULT_SOURCES_FILE), help="Path to newline-delimited list of source URLs")
    seed_parser.add_argument("--output", default=str(DEFAULT_INDEX_PATH), help="Path to write the merged, deduplicated URL list")
    seed_parser.add_argument("--timeout", type=float, default=30.0, help="Per-source HTTP timeout in seconds")
    seed_parser.add_argument(
        "--dedupe-by",
        choices=["domain", "url"],
        default="domain",
        help="'domain' (default) keeps only the first URL seen per domain across all sources, "
             "so the same site listed in multiple sources isn't crawled twice; "
             "'url' only removes exact-duplicate URLs",
    )

    crawl_parser = subparsers.add_parser("crawl", help="Fetch feeds and update the database")
    crawl_parser.add_argument(
        "--feeds-url",
        default=str(DEFAULT_INDEX_PATH),
        help="URL or local file of the newline-delimited feed/site list "
             f"(default: {DEFAULT_INDEX_PATH}, generated by `cottagecrawl seed`)",
    )
    crawl_parser.add_argument("--db", default=str(DEFAULT_DB_PATH), help="Path to SQLite database file")
    crawl_parser.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY, help="Max concurrent feed fetches")
    crawl_parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help="Per-feed HTTP timeout in seconds")
    crawl_parser.add_argument("--limit", type=int, default=None, help="Only process N feeds, prioritizing least-recently-checked (for testing)")
    crawl_parser.add_argument(
        "--recheck-hours",
        type=float,
        default=DEFAULT_RECHECK_HOURS,
        help="Skip feeds checked more recently than this many hours ago (0 disables skipping)",
    )
    crawl_parser.add_argument(
        "--force",
        action="store_true",
        help="Run a full crawl even if one already completed this month",
    )
    crawl_parser.add_argument(
        "--skip-pages",
        action="store_true",
        help="Only refresh RSS/Atom feed entries; don't also crawl each site's full pages",
    )
    crawl_parser.add_argument("--page-concurrency", type=int, default=DEFAULT_PAGE_CONCURRENCY, help="Max sites full-page-crawled concurrently")
    crawl_parser.add_argument("--depth", type=int, default=DEFAULT_PAGE_DEPTH, help="Max link-follow depth from each site's homepage")
    crawl_parser.add_argument("--max-pages-per-site", type=int, default=DEFAULT_MAX_PAGES_PER_SITE, help="Max pages to fetch per site")
    crawl_parser.add_argument("--no-html", action="store_true", help="Don't store raw page HTML, only extracted text")
    crawl_parser.add_argument("--ignore-robots", action="store_true", help="Don't respect robots.txt (not recommended)")
    crawl_parser.add_argument("--page-crawl-delay", type=float, default=DEFAULT_PAGE_CRAWL_DELAY, help="Delay in seconds between requests to the same site")
    crawl_parser.add_argument(
        "--page-recheck-hours",
        type=float,
        default=DEFAULT_PAGE_RECHECK_HOURS,
        help="Skip re-crawling a site's pages if they were checked more recently than this many "
             "hours ago (default ~monthly; 0 disables skipping and always re-crawls)",
    )

    pages_parser = subparsers.add_parser(
        "pages", help="Crawl the full site (same-domain pages) behind each feed and store page content"
    )
    pages_parser.add_argument("--db", default=str(DEFAULT_DB_PATH), help="Path to SQLite database file")
    pages_parser.add_argument("--concurrency", type=int, default=DEFAULT_PAGE_CONCURRENCY, help="Max sites crawled concurrently")
    pages_parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help="Per-page HTTP timeout in seconds")
    pages_parser.add_argument("--depth", type=int, default=DEFAULT_PAGE_DEPTH, help="Max link-follow depth from each site's homepage")
    pages_parser.add_argument("--max-pages", type=int, default=DEFAULT_MAX_PAGES_PER_SITE, help="Max pages to fetch per site")
    pages_parser.add_argument("--limit", type=int, default=None, help="Only crawl the first N sites (for testing)")
    pages_parser.add_argument("--no-html", action="store_true", help="Don't store raw page HTML, only extracted text")
    pages_parser.add_argument("--ignore-robots", action="store_true", help="Don't respect robots.txt (not recommended)")
    pages_parser.add_argument("--crawl-delay", type=float, default=DEFAULT_PAGE_CRAWL_DELAY, help="Delay in seconds between requests to the same site")
    pages_parser.add_argument(
        "--recheck-hours",
        type=float,
        default=DEFAULT_PAGE_RECHECK_HOURS,
        help="Skip re-crawling a site's pages if checked more recently than this many hours ago "
             "(default ~monthly; 0 disables skipping and always re-crawls)",
    )

    status_parser = subparsers.add_parser("status", help="Show database stats and last-run summary")
    status_parser.add_argument("--db", default=str(DEFAULT_DB_PATH), help="Path to SQLite database file")

    args = parser.parse_args()

    if args.command is None:
        parser.print_help()
        sys.exit(1)

    if args.command == "status":
        cmd_status(Path(args.db))
        return

    if args.command == "seed":
        try:
            asyncio.run(run_seed(Path(args.sources_file), Path(args.output), args.timeout, args.dedupe_by))
        except KeyboardInterrupt:
            sys.exit(130)
        return

    if args.command == "pages":
        try:
            asyncio.run(
                run_pages(
                    Path(args.db),
                    args.concurrency,
                    args.timeout,
                    args.depth,
                    args.max_pages,
                    args.limit,
                    not args.no_html,
                    not args.ignore_robots,
                    args.crawl_delay,
                    args.recheck_hours,
                )
            )
        except KeyboardInterrupt:
            sys.exit(130)
        return

    try:
        asyncio.run(
            run(
                args.feeds_url,
                Path(args.db),
                args.concurrency,
                args.timeout,
                args.limit,
                args.recheck_hours,
                args.force,
                args.skip_pages,
                args.page_concurrency,
                args.depth,
                args.max_pages_per_site,
                not args.no_html,
                not args.ignore_robots,
                args.page_crawl_delay,
                args.page_recheck_hours,
            )
        )
    except KeyboardInterrupt:
        sys.exit(130)


if __name__ == "__main__":
    main()
