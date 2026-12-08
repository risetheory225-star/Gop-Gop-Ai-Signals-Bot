"""Collect live Binance USD-M candles and record paper setups in SQLite.

Requires Python 3.11+ and websockets 16.0. A new database needs 73 hourly closes
per symbol for hourly rankings, or 288 for the swing benchmark.
"""

import argparse
import asyncio
import json
import sqlite3
import time
import urllib.parse
from contextlib import closing
from datetime import datetime, timezone

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from crypto_scanner import HOUR, Candle, valid_symbol
from strategy_scanner import DAILY_CAP, WARMUP, ContextBook, find_candidate, pakistan_day, rank_candidates
from walk_forward import SWING_LOOKBACK, swing_at

MARKET = "wss://fstream.binance.com/market"
MARKS = f"{MARKET}/ws/!markPrice@arr"
GROUP_SIZE = 80
REPORT_DELAY_MS = 45_000


async def discover_symbols():
    for attempt in range(2):
        try:
            async with connect(MARKS, open_timeout=12, close_timeout=2) as stream:
                event = json.loads(await asyncio.wait_for(stream.recv(), timeout=12))
            break
        except (OSError, TimeoutError):
            if attempt:
                raise
            await asyncio.sleep(2)
    if isinstance(event, dict):
        event = event.get("data", [])
    symbols = {
        event_row.get("s") for event_row in event
        if event_row.get("e") == "markPriceUpdate"
    }
    eligible = sorted(symbol for symbol in symbols if isinstance(symbol, str) and valid_symbol(symbol))
    if not eligible:
        raise ValueError("live mark-price stream returned no symbols")
    return eligible


def connect_db(path):
    db = sqlite3.connect(path)
    db.executescript("""
        PRAGMA journal_mode = WAL;
        CREATE TABLE IF NOT EXISTS hourly_candle (
            symbol TEXT NOT NULL, timestamp INTEGER NOT NULL,
            open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
            close REAL NOT NULL, volume REAL NOT NULL,
            PRIMARY KEY (symbol, timestamp)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS paper_signal (
            day TEXT NOT NULL, symbol TEXT NOT NULL, candle_end INTEGER NOT NULL,
            side TEXT NOT NULL, close REAL NOT NULL, stop REAL NOT NULL,
            score REAL NOT NULL, factors TEXT NOT NULL, PRIMARY KEY (day, symbol)
        );
        CREATE TABLE IF NOT EXISTS scan_snapshot (candle_end INTEGER PRIMARY KEY);
    """)
    return db


def parse_closed(message):
    payload = json.loads(message)
    event = payload.get("data", payload)
    if event.get("e") != "kline":
        return None
    candle = event["k"]
    if candle.get("x") is not True or candle.get("i") != "1h":
        return None
    timestamp = int(candle["t"])
    return (
        event["s"], timestamp, float(candle["o"]), float(candle["h"]),
        float(candle["l"]), float(candle["c"]), float(candle["v"]),
    )


async def collect(db, symbols):
    streams = "/".join(
        urllib.parse.quote(f"{symbol.lower()}@kline_1h", safe="@") for symbol in symbols
    )
    url = f"{MARKET}/stream?streams={streams}"
    delay = 2
    while True:
        try:
            async with connect(url, open_timeout=12, close_timeout=2) as socket:
                delay = 2
                async for message in socket:
                    candle = parse_closed(message)
                    if candle is not None:
                        with db:
                            db.execute("INSERT OR IGNORE INTO hourly_candle VALUES (?,?,?,?,?,?,?)",
                                       candle)
        except InvalidStatus as error:
            if error.response.status_code in {401, 403, 451}:
                raise RuntimeError(f"market data access denied (HTTP {error.response.status_code})") from None
            print(f"Live shard reconnecting after HTTP {error.response.status_code}.", flush=True)
        except (OSError, TimeoutError, ConnectionClosed) as error:
            print(f"Live shard reconnecting after {type(error).__name__}.", flush=True)
        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)


def paper_snapshot(db, symbols, closed_at, context, variant="hourly"):
    if db.execute("SELECT 1 FROM scan_snapshot WHERE candle_end=?", (closed_at,)).fetchone():
        return None
    day = pakistan_day(closed_at).isoformat()
    already_selected = {
        row[0] for row in db.execute("SELECT symbol FROM paper_signal WHERE day=?", (day,))
    }
    lookback = SWING_LOOKBACK if variant == "swing" else WARMUP + 1
    first = closed_at - lookback * HOUR
    last = closed_at - HOUR
    ready = 0
    candidates = []
    for symbol in symbols:
        rows = db.execute(
            """SELECT timestamp,open,high,low,close,volume FROM hourly_candle
               WHERE symbol=? AND timestamp BETWEEN ? AND ? ORDER BY timestamp""",
            (symbol, first, last),
        ).fetchall()
        if len(rows) != lookback or rows[0][0] != first or rows[-1][0] != last:
            continue
        ready += 1
        if symbol not in already_selected:
            bars = [Candle(*row) for row in rows]
            if variant == "swing":
                setup = swing_at(symbol, bars, len(bars) - 1, context)
                candidate = setup[0] if setup is not None else None
            else:
                candidate = find_candidate(symbol, bars, len(bars) - 1, context)
            if candidate is not None:
                candidates.append(candidate)

    remaining = max(0, DAILY_CAP - len(already_selected))
    selected = [
        {"symbol": candidate.symbol, "side": "LONG" if candidate.side > 0 else "SHORT",
         "reference_close": candidate.close, "invalidation": candidate.stop,
         "rules_score": candidate.rule_score, "factors": candidate.factors}
        for candidate, _ in rank_candidates(candidates)[:remaining]
    ]
    with db:
        db.execute("INSERT INTO scan_snapshot VALUES (?)", (closed_at,))
        for signal in selected:
            db.execute("INSERT INTO paper_signal VALUES (?,?,?,?,?,?,?,?)",
                       (day, signal["symbol"], closed_at, signal["side"],
                        signal["reference_close"], signal["invalidation"], signal["rules_score"],
                        json.dumps(signal["factors"])))
        db.execute("DELETE FROM hourly_candle WHERE timestamp < ?",
                   (closed_at - max(168, lookback + 48) * HOUR,))
    return {
        "mode": "unvalidated paper research",
        "variant": variant,
        "candle_close_utc": datetime.fromtimestamp(closed_at / 1000, timezone.utc).isoformat(),
        "symbols_monitored": len(symbols), "symbols_with_contiguous_history": ready,
        "paper_signals": selected,
    }


async def snapshots(db, symbols, context, variant):
    period = 24 * HOUR if variant == "swing" else HOUR
    while True:
        now = int(time.time() * 1000)
        closed_at = (now - REPORT_DELAY_MS) // period * period
        if now - closed_at <= 5 * 60_000:
            result = paper_snapshot(db, symbols, closed_at, context, variant)
            if result is not None:
                print(json.dumps(result, ensure_ascii=False), flush=True)
        await asyncio.sleep(15)


async def probe(symbols):
    streams = "/".join(urllib.parse.quote(f"{symbol.lower()}@kline_1h", safe="@") for symbol in symbols)
    observed = set()
    async with connect(f"{MARKET}/stream?streams={streams}", open_timeout=10, close_timeout=2) as socket:
        async with asyncio.timeout(15):
            while len(observed) < len(symbols):
                event = json.loads(await socket.recv()).get("data", {})
                if event.get("e") == "kline" and event.get("s") in symbols:
                    observed.add(event["s"])
    return sorted(observed)


async def run(args):
    symbols = await discover_symbols() if args.all_usdm else sorted(set(args.symbols or ["BTCUSDT", "ETHUSDT"]))
    if args.probe:
        sample = [symbol for symbol in ("BTCUSDT", "ETHUSDT") if symbol in symbols] if args.all_usdm else symbols
        print(json.dumps({"symbols_discovered": len(symbols), "streams_verified": await probe(sample)}))
        return
    context = ContextBook(args.context)
    with closing(connect_db(args.db)) as db:
        groups = [symbols[index:index + GROUP_SIZE] for index in range(0, len(symbols), GROUP_SIZE)]
        async with asyncio.TaskGroup() as tasks:
            for group in groups:
                tasks.create_task(collect(db, group))
            tasks.create_task(snapshots(db, symbols, context, args.variant))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    universe = parser.add_mutually_exclusive_group()
    universe.add_argument("--symbols", nargs="+")
    universe.add_argument("--all-usdm", action="store_true")
    parser.add_argument("--probe", action="store_true")
    parser.add_argument("--variant", choices=("hourly", "swing"), default="hourly")
    parser.add_argument("--db", help="Use a different database for each strategy variant")
    parser.add_argument("--context")
    args = parser.parse_args()
    if not args.db:
        args.db = f"paper_scanner_{args.variant}.sqlite"
    if args.symbols and not all(valid_symbol(symbol) for symbol in args.symbols):
        parser.error("invalid symbol")
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        return 130
    except (OSError, TimeoutError, ValueError, InvalidStatus) as error:
        parser.exit(1, f"Live feed startup: {error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
