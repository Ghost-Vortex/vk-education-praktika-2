"""Локальная модель пути событий. Запуск: python3 demo.py."""
import argparse
import json
import sqlite3
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).parent
UTC = timezone.utc

SCHEMA = """
CREATE TABLE IF NOT EXISTS raw (
    seq INTEGER PRIMARY KEY,
    payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS accepted (
    event_id TEXT PRIMARY KEY, ts TEXT NOT NULL, kind TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS live (
    bucket TEXT NOT NULL, kind TEXT NOT NULL, n INTEGER NOT NULL,
    PRIMARY KEY (bucket, kind)
);
CREATE TABLE IF NOT EXISTS late (event_id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS quarantine (seq INTEGER PRIMARY KEY, reason TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS daily (
    day TEXT NOT NULL, kind TEXT NOT NULL, n INTEGER NOT NULL,
    PRIMARY KEY (day, kind)
);
CREATE TABLE IF NOT EXISTS cursor (id INTEGER PRIMARY KEY CHECK(id=1), seq INTEGER, high TEXT);
INSERT OR IGNORE INTO cursor VALUES(1, 0, NULL);
"""

def iso(t):
    return t.isoformat(timespec="seconds")

def parse(payload):
    item = json.loads(payload)
    event_id, ts, kind = (item[name] for name in ("event_id", "event_time", "kind"))
    if not isinstance(event_id, str) or not event_id.strip() or kind not in ("view", "cart"):
        raise ValueError("invalid event_id or kind")
    ts = datetime.fromisoformat(ts)
    if ts.tzinfo is None or ts.microsecond:
        raise ValueError("event_time must have timezone and second precision")
    return event_id, ts.astimezone(UTC), kind

def begin(t):
    return t.replace(minute=t.minute // 5 * 5, second=0, microsecond=0)

def open_db(path):
    db = sqlite3.connect(path)
    db.executescript(SCHEMA)
    return db

def consume(db):
    last, high = db.execute("SELECT seq, high FROM cursor WHERE id=1").fetchone()
    high = datetime.fromisoformat(high) if high else None
    stats = defaultdict(int)
    for seq, payload in db.execute("SELECT seq, payload FROM raw WHERE seq>? ORDER BY seq", (last,)).fetchall():
        # На одном SQLite-соединении фиксируем результат и позицию в одной транзакции.
        with db:
            try:
                event_id, ts, kind = parse(payload)
            except (TypeError, ValueError, KeyError) as err:
                db.execute("INSERT INTO quarantine VALUES (?,?)", (seq, str(err)))
                stats["invalid"] += 1
            else:
                saved = db.execute("SELECT ts, kind FROM accepted WHERE event_id=?", (event_id,)).fetchone()
                if saved and saved != (iso(ts), kind):
                    db.execute("INSERT INTO quarantine VALUES (?,?)", (seq, "event_id reused with changed payload"))
                    stats["conflicts"] += 1
                elif saved:
                    stats["duplicates"] += 1
                else:
                    db.execute("INSERT INTO accepted VALUES (?,?,?)", (event_id, iso(ts), kind))
                    start = begin(ts)
                    watermark = high - timedelta(minutes=15) if high else None
                    if watermark and watermark >= start + timedelta(minutes=5 + 30):
                        db.execute("INSERT INTO late VALUES(?)", (event_id,))
                        stats["very_late"] += 1
                    else:
                        db.execute("""
                        INSERT INTO live VALUES (?,?,1)
                        ON CONFLICT (bucket, kind) DO UPDATE SET n = live.n + 1
                        """, (iso(start), kind))
                        stats["live"] += 1
                    high = max(ts, high) if high else ts
            db.execute("UPDATE cursor SET seq=?,high=? WHERE id=1", (seq, iso(high) if high else None))
    return dict(stats)

def reconcile(db):
    # Полная замена витрины в одной транзакции; повтор не прибавляет старые суммы.
    with db:
        db.execute("DELETE FROM daily")
        db.execute("""
        INSERT INTO daily SELECT substr(ts,1,10),kind,count(*)
        FROM accepted GROUP BY substr(ts,1,10),kind
        """)
    return db.execute("SELECT * FROM daily ORDER BY day,kind").fetchall()

def check(db):
    packets = (HERE / "events.jsonl").read_text().splitlines()
    assert db.execute("SELECT count(*) FROM raw").fetchone() == (0,), "Use a fresh database"
    with db:
        db.executemany("INSERT INTO raw(payload) VALUES (?)", [(p,) for p in packets])
    first = consume(db)
    live = db.execute("SELECT * FROM live ORDER BY bucket, kind").fetchall()
    daily = reconcile(db)
    assert first == {"live": 5, "duplicates": 2, "very_late": 1, "conflicts": 1, "invalid": 1}, first
    assert live == [
        ("2026-12-01T22:00:00+00:00", "view", 2),
        ("2026-12-01T22:05:00+00:00", "cart", 1),
        ("2026-12-01T22:10:00+00:00", "view", 1),
        ("2026-12-01T23:15:00+00:00", "view", 1),
    ], live
    assert db.execute("SELECT * FROM late").fetchall() == [("e06",)]
    assert daily == [("2026-12-01", "cart", 2), ("2026-12-01", "view", 4)], daily
    assert consume(db) == {}
    assert reconcile(db) == daily
    print("first pass:", first)
    for row in live:
        print("live:", *row)
    print("late e06: included in daily only")
    for row in daily:
        print("daily:", *row)
    print("retry and daily rebuild: identical result (OK)")

if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--db", default=":memory:", help="Path to a fresh SQLite database")
    with open_db(cli.parse_args().db) as connection:
        check(connection)
