#!/usr/bin/env python3
"""
Cottage Crawl
----------------
Fetches the feed list from kagisearch/smallweb (smallweb.txt), polls every
RSS/Atom feed concurrently, and stores new entries in a local SQLite database.

Designed to be run on a schedule (e.g. monthly via GitHub Actions). Safe to
re-run repeatedly: feeds and entries are upserted/deduplicated, so re-running
only adds genuinely new posts and refreshes feed health stats.

Usage:
    cottagecrawl crawl [--feeds-url URL] [--db PATH] [--concurrency N] [--timeout SECONDS]
                       [--limit N] [--recheck-hours HOURS]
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

import feedparser
import httpx

DEFAULT_FEEDS_URL = "https://raw.githubusercontent.com/kagisearch/smallweb/main/smallweb.txt"
DEFAULT_DB_PATH = Path("data") / "cottage-crawl.db"  # relative to the current working directory
DEFAULT_CONCURRENCY = 40
DEFAULT_TIMEOUT = 20.0
DEFAULT_RECHECK_HOURS = 6.0  # skip re-fetching a feed checked more recently than this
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
    last_modified   TEXT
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

CREATE TABLE IF NOT EXISTS runs (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    month           TEXT,        -- 'YYYY-MM', the crawl period this run belongs to
    limited         INTEGER NOT NULL DEFAULT 0,  -- 1 if run with --limit (doesn't count as the month's full crawl)
    started_at      TEXT NOT NULL,
    finished_at     TEXT,
    feeds_total     INTEGER,
    feeds_ok        INTEGER,
    feeds_failed    INTEGER,
    new_entries     INTEGER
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
    conn.commit()
    return conn


async def fetch_feed_list(client: httpx.AsyncClient, feeds_url: str) -> list[str]:
    resp = await client.get(feeds_url, timeout=30.0)
    resp.raise_for_status()
    urls = [line.strip() for line in resp.text.splitlines() if line.strip() and not line.startswith("#")]
    # de-duplicate while preserving order
    seen = set()
    deduped = []
    for u in urls:
        if u not in seen:
            seen.add(u)
            deduped.append(u)
    return deduped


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
) -> tuple[str, int]:
    """Fetch + parse one feed, store new entries. Returns (status, new_entry_count)."""
    async with sem:
        feed_id = upsert_feed_id(conn, url)
        conn.commit()

        cur = conn.execute(
            "SELECT etag, last_modified, last_checked_at FROM feeds WHERE id = ?", (feed_id,)
        )
        etag, last_modified, last_checked_at = cur.fetchone()

        if recheck_hours > 0 and hours_since(last_checked_at) < recheck_hours:
            return "skipped", 0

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
        return status, new_count


def sort_urls_by_staleness(conn: sqlite3.Connection, urls: list[str]) -> list[str]:
    """Order urls so never-checked / least-recently-checked feeds come first.

    This makes --limit rotate through the feed list across repeated runs
    instead of always re-processing the same leading URLs.
    """
    rows = conn.execute("SELECT url, last_checked_at FROM feeds").fetchall()
    checked_at = dict(rows)
    return sorted(urls, key=lambda u: checked_at.get(u) or "")


async def run(
    feeds_url: str,
    db_path: Path,
    concurrency: int,
    timeout: float,
    limit: int | None = None,
    recheck_hours: float = DEFAULT_RECHECK_HOURS,
    force: bool = False,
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
            urls = sort_urls_by_staleness(conn, urls)[:limit]
        log.info("Loaded %d feed URLs", len(urls))

        sem = asyncio.Semaphore(concurrency)
        t0 = time.monotonic()
        total = len(urls)
        results: list[tuple[str, int]] = []
        tasks = [
            asyncio.create_task(process_feed(client, conn, sem, url, timeout, recheck_hours))
            for url in urls
        ]
        log_every = max(1, total // 100) if total else 1  # ~100 progress lines max
        for completed, task in enumerate(asyncio.as_completed(tasks), start=1):
            result = await task
            results.append(result)
            if completed % log_every == 0 or completed == total:
                ok_so_far = sum(1 for status, _ in results if status == "ok")
                skipped_so_far = sum(1 for status, _ in results if status == "skipped")
                failed_so_far = completed - ok_so_far - skipped_so_far
                new_so_far = sum(n for _, n in results)
                pct = completed / total * 100 if total else 100
                log.info(
                    "Progress: %d/%d feeds (%.1f%%) | ok=%d skipped=%d failed=%d new_entries=%d",
                    completed, total, pct, ok_so_far, skipped_so_far, failed_so_far, new_so_far,
                )
        elapsed = time.monotonic() - t0

    ok = sum(1 for status, _ in results if status == "ok")
    skipped = sum(1 for status, _ in results if status == "skipped")
    failed = len(results) - ok - skipped
    new_entries = sum(n for _, n in results)

    conn.execute(
        "UPDATE runs SET finished_at = ?, feeds_total = ?, feeds_ok = ?, feeds_failed = ?, new_entries = ? "
        "WHERE id = ?",
        (now_iso(), len(urls), ok, failed, new_entries, run_id),
    )
    conn.commit()
    conn.close()

    log.info(
        "Done in %.1fs: %d feeds total, %d ok, %d skipped, %d failed, %d new entries",
        elapsed, len(urls), ok, skipped, failed, new_entries,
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

    crawl_parser = subparsers.add_parser("crawl", help="Fetch feeds and update the database")
    crawl_parser.add_argument("--feeds-url", default=DEFAULT_FEEDS_URL, help="URL of the newline-delimited feed list")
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

    status_parser = subparsers.add_parser("status", help="Show database stats and last-run summary")
    status_parser.add_argument("--db", default=str(DEFAULT_DB_PATH), help="Path to SQLite database file")

    args = parser.parse_args()

    if args.command is None:
        parser.print_help()
        sys.exit(1)

    if args.command == "status":
        cmd_status(Path(args.db))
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
            )
        )
    except KeyboardInterrupt:
        sys.exit(130)


if __name__ == "__main__":
    main()
