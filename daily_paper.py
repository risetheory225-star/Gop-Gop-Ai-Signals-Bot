"""Run an isolated, once-daily forward paper scan via GitHub Actions."""

import argparse
import asyncio
import json
import time
from contextlib import closing
from datetime import datetime, timezone

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from crypto_scanner import HOUR, Candle, archived_candles
from live_scanner import MARKET, connect_db, paper_report, probe, settle_paper
from strategy_scanner import DAILY_CAP, ContextBook, pakistan_day, rank_candidates
from walk_forward import DAY, SWING_LOOKBACK, swing_daily

SYMBOLS = ("ADAUSDT", "BNBUSDT", "BTCUSDT", "DOGEUSDT", "ETHUSDT", "LINKUSDT", "SOLUSDT", "XRPUSDT")
DAYS = SWING_LOOKBACK // 24


def date_key(timestamp):
    return datetime.fromtimestamp(timestamp / 1000, timezone.utc).date().isoformat()


def daily_event(message, target):
    event = json.loads(message).get("data", {})
    if event.get("e") != "kline":
        return None
    candle = event["k"]
    timestamp = int(candle["t"])
    if (candle.get("i") != "1d" or candle.get("x") is not True
            or timestamp != target - DAY or int(candle["T"]) != target - 1):
        return None
    return (
        event["s"], timestamp, float(candle["o"]), float(candle["h"]),
        float(candle["l"]), float(candle["c"]), float(candle["v"]),
    )


async def capture(target):
    streams = "/".join(f"{symbol.lower()}@kline_1d" for symbol in SYMBOLS)
    end = target / 1000 + 90
    rows = {}
    while time.time() < end and len(rows) < len(SYMBOLS):
        remaining = end - time.time()
        if remaining <= 0:
            break
        try:
            async with asyncio.timeout(remaining):
                async with connect(f"{MARKET}/stream?streams={streams}", open_timeout=12,
                                   close_timeout=2) as socket:
                    async for message in socket:
                        row = daily_event(message, target)
                        if row and row[0] in SYMBOLS:
                            rows[row[0]] = row
                            if len(rows) == len(SYMBOLS):
                                break
        except InvalidStatus as error:
            if error.response.status_code in {401, 403, 451}:
                raise
            await asyncio.sleep(2)
        except (TimeoutError, OSError, ConnectionClosed):
            if time.time() < end:
                await asyncio.sleep(2)
    return list(rows.values())


def candle_rows(symbol, candles):
    return [(symbol, b.timestamp, b.open, b.high, b.low, b.close, b.volume) for b in candles]


async def backfill_daily(db, target):
    first = target - DAYS * DAY
    last_archive_day = target - 2 * DAY
    requests = {}
    for symbol in SYMBOLS:
        present = {
            row[0] for row in db.execute(
                "SELECT timestamp FROM daily_candle WHERE symbol=? AND timestamp>=?",
                (symbol, first),
            )
        }
        requests[symbol] = [
            date_key(stamp) for stamp in range(first, last_archive_day + 1, DAY) if stamp not in present
        ]

    async def get(symbol, days):
        if not days:
            return []
        try:
            bars = await asyncio.to_thread(archived_candles, symbol, days, "daily", "1d")
            return candle_rows(symbol, bars)
        except (OSError, ValueError) as error:
            print(json.dumps({"archive_symbol": symbol, "error": type(error).__name__}), flush=True)
            return []

    results = await asyncio.gather(*(get(symbol, days) for symbol, days in requests.items()))
    with db:
        db.executemany("INSERT OR IGNORE INTO daily_candle VALUES (?,?,?,?,?,?,?)",
                       (row for group in results for row in group))


async def settle_from_archive(db, as_of):
    pending = db.execute("""
        SELECT s.symbol,MIN(s.candle_end)
        FROM paper_signal s LEFT JOIN paper_outcome o ON o.signal_at=s.candle_end AND o.symbol=s.symbol
        WHERE o.signal_at IS NULL GROUP BY s.symbol
    """).fetchall()

    async def get(symbol, first):
        # Keep the signal candle itself, and leave publication lag out of outcome timing.
        newest = (as_of // DAY - 1) * DAY
        oldest = max((first - HOUR) // DAY * DAY, newest - 7 * DAY)
        needed = []
        for stamp in range(oldest, newest + 1, DAY):
            count = db.execute("""
                SELECT COUNT(*) FROM hourly_candle WHERE symbol=? AND timestamp>=? AND timestamp<?
            """, (symbol, stamp, stamp + DAY)).fetchone()[0]
            if count < 24:
                needed.append(date_key(stamp))
        if not needed:
            return []
        try:
            return candle_rows(symbol, await asyncio.to_thread(archived_candles, symbol, needed, "daily"))
        except (OSError, ValueError) as error:
            print(json.dumps({"settlement_symbol": symbol, "error": type(error).__name__}), flush=True)
            return []

    results = await asyncio.gather(*(get(symbol, stamp) for symbol, stamp in pending))
    with db:
        db.executemany("INSERT OR IGNORE INTO hourly_candle VALUES (?,?,?,?,?,?,?)",
                       (row for group in results for row in group))
    # Allow an extra UTC day before the shared ledger declares a data gap.
    settle_paper(db, as_of - DAY, "swing")


def rank_day(db, target):
    first = target - DAYS * DAY
    windows = {
        symbol: [Candle(*row) for row in db.execute("""
            SELECT timestamp,open,high,low,close,volume FROM daily_candle
            WHERE symbol=? AND timestamp>=? AND timestamp<? ORDER BY timestamp
        """, (symbol, first, target))]
        for symbol in SYMBOLS
    }
    expected = list(range(first, target, DAY))
    missing = [s for s, bars in windows.items() if [b.timestamp for b in bars] != expected]
    if missing:
        return {"status": "insufficient_closed_candles", "missing_symbols": missing, "signals": []}
    if db.execute("SELECT 1 FROM scan_snapshot WHERE candle_end=?", (target,)).fetchone():
        return {"status": "already_scanned", "signals": []}
    day = pakistan_day(target).isoformat()
    excluded = {row[0] for row in db.execute("""
        SELECT s.symbol FROM paper_signal s
        LEFT JOIN paper_outcome o ON o.signal_at=s.candle_end AND o.symbol=s.symbol
        WHERE o.signal_at IS NULL OR s.day=?
    """, (day,))}
    context = ContextBook()
    candidates = [
        found[0] for symbol, bars in windows.items() if symbol not in excluded
        and (found := swing_daily(symbol, bars, len(bars) - 1, context)) is not None
    ]
    picks = []
    used = db.execute("SELECT COUNT(*) FROM paper_signal WHERE day=?", (day,)).fetchone()[0]
    with db:
        db.execute("INSERT INTO scan_snapshot VALUES (?)", (target,))
        for candidate, _ in rank_candidates(candidates)[:max(0, DAILY_CAP - used)]:
            side = "LONG" if candidate.side > 0 else "SHORT"
            db.execute("INSERT INTO paper_signal VALUES (?,?,?,?,?,?,?,?)",
                       (day, candidate.symbol, target, side, candidate.close,
                        candidate.stop, candidate.rule_score, json.dumps(candidate.factors)))
            picks.append({"symbol": candidate.symbol, "side": side, "reference_close": candidate.close,
                          "invalidation": candidate.stop, "rules_score": candidate.rule_score})
    return {"status": "scanned", "signals": picks}


async def run(args):
    with closing(connect_db(args.db)) as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS daily_candle (
                symbol TEXT NOT NULL, timestamp INTEGER NOT NULL,
                open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
                close REAL NOT NULL, volume REAL NOT NULL,
                PRIMARY KEY (symbol,timestamp)
            ) WITHOUT ROWID
        """)
        now = int(time.time() * 1000)
        target = (now // DAY + 1) * DAY
        if args.check:
            seen, _ = await asyncio.gather(probe(["BTCUSDT", "ETHUSDT"]), backfill_daily(db, target))
            counts = dict(db.execute("SELECT symbol,COUNT(*) FROM daily_candle GROUP BY symbol"))
            print(json.dumps({"mode": "connectivity and archive warm-up",
                              "verified_streams": seen, "closed_archive_days": counts}))
            return
        if target - now > 40 * 60_000:
            await settle_from_archive(db, now)
            print(json.dumps({"status": "outside_live_close_window", "paper": paper_report(db)}))
            return
        market = asyncio.create_task(capture(target))
        try:
            await asyncio.gather(backfill_daily(db, target), settle_from_archive(db, now))
            live_rows = await market
        finally:
            if not market.done():
                market.cancel()
                await asyncio.gather(market, return_exceptions=True)
        with db:
            db.executemany("INSERT OR IGNORE INTO daily_candle VALUES (?,?,?,?,?,?,?)", live_rows)
            db.execute("DELETE FROM daily_candle WHERE timestamp<?", (target - 30 * DAY,))
            db.execute("DELETE FROM hourly_candle WHERE timestamp<?", (target - 10 * DAY,))
        result = rank_day(db, target)
        print(json.dumps({"mode": "forward paper only", "utc_close": date_key(target),
                          "live_closes_received": len(live_rows),
                          **result, "paper": paper_report(db)}, ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="paper_state/paper.sqlite")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    try:
        asyncio.run(run(args))
    except (OSError, TimeoutError, InvalidStatus) as error:
        parser.exit(1, f"Daily paper startup: {error}\n")


if __name__ == "__main__":
    main()
