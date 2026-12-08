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

from crypto_scanner import HOLD, HOUR, Candle, Setup, coin_m_symbol, contiguous, metrics, simulate, valid_symbol
from strategy_scanner import DAILY_CAP, WARMUP, ContextBook, find_candidate, pakistan_day, rank_candidates
from walk_forward import AUDIT_MIN_RELATIVE_VOLUME, RELATIVE_VOLUME_INDEX, SWING_HOLD, SWING_LOOKBACK, swing_at

MARKET = "wss://fstream.binance.com/market"
COIN_M_MARKET = "wss://dstream.binance.com"
GROUP_SIZE = 80
REPORT_DELAY_MS = 45_000
ENTRY_DELAY_HOURS = 1
PAPER_COST_BPS = 8.0


async def discover_symbols(market=MARKET, expected=None):
    symbols = set()
    for attempt in range(2):
        try:
            async with connect(f"{market}/ws/!markPrice@arr", open_timeout=12, close_timeout=2) as stream:
                for _ in range(4):
                    try:
                        event = json.loads(await asyncio.wait_for(stream.recv(), timeout=5))
                    except TimeoutError:
                        if symbols:
                            break
                        raise
                    if isinstance(event, dict):
                        event = event.get("data", [])
                    symbols.update(row.get("s") for row in event
                                   if row.get("e") == "markPriceUpdate")
            break
        except (OSError, TimeoutError):
            if attempt:
                raise
            await asyncio.sleep(2)
    eligible = sorted(
        symbol for symbol in symbols
        if isinstance(symbol, str) and valid_symbol(symbol) and (
            expected is None or coin_m_symbol(symbol) == expected
        )
    )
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
            score REAL NOT NULL, factors TEXT NOT NULL, PRIMARY KEY (symbol, candle_end)
        );
        CREATE TABLE IF NOT EXISTS scan_snapshot (candle_end INTEGER PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS paper_outcome (
            day TEXT NOT NULL, symbol TEXT NOT NULL, signal_at INTEGER NOT NULL, status TEXT NOT NULL,
            entry_price REAL, outcome_at INTEGER NOT NULL, net_r REAL,
            PRIMARY KEY (symbol, signal_at)
        );
    """)
    if "signal_at" not in {row[1] for row in db.execute("PRAGMA table_info(paper_outcome)")}:
        migrate_signal_keys(db)
    return db


def migrate_signal_keys(db):
    """Keep existing fills and sent-message receipts when removing the daily cap."""
    db.execute("BEGIN IMMEDIATE")
    try:
        if db.execute("""
            SELECT 1 FROM paper_outcome o LEFT JOIN paper_signal s
            ON s.day=o.day AND s.symbol=o.symbol WHERE s.symbol IS NULL LIMIT 1
        """).fetchone():
            raise RuntimeError("Paper result has no matching setup in the old ledger")
        db.execute("""
            CREATE TABLE IF NOT EXISTS telegram_delivery (
                event_key TEXT PRIMARY KEY,
                delivered_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        for category in ("setup", "result"):
            db.execute("""
                INSERT OR IGNORE INTO telegram_delivery(event_key, delivered_at)
                SELECT ? || ':' || s.symbol || ':' || s.candle_end, d.delivered_at
                FROM paper_signal s JOIN telegram_delivery d
                ON d.event_key=? || ':' || s.day || ':' || s.symbol
            """, (category, category))
        db.execute("ALTER TABLE paper_signal RENAME TO paper_signal_v1")
        db.execute("ALTER TABLE paper_outcome RENAME TO paper_outcome_v1")
        db.execute("""
            CREATE TABLE paper_signal (
                day TEXT NOT NULL, symbol TEXT NOT NULL, candle_end INTEGER NOT NULL,
                side TEXT NOT NULL, close REAL NOT NULL, stop REAL NOT NULL,
                score REAL NOT NULL, factors TEXT NOT NULL, PRIMARY KEY (symbol, candle_end)
            )
        """)
        db.execute("""
            CREATE TABLE paper_outcome (
                day TEXT NOT NULL, symbol TEXT NOT NULL, signal_at INTEGER NOT NULL, status TEXT NOT NULL,
                entry_price REAL, outcome_at INTEGER NOT NULL, net_r REAL,
                PRIMARY KEY (symbol, signal_at)
            )
        """)
        db.execute("INSERT INTO paper_signal SELECT * FROM paper_signal_v1")
        db.execute("""
            INSERT INTO paper_outcome
            SELECT o.day,o.symbol,s.candle_end,o.status,o.entry_price,o.outcome_at,o.net_r
            FROM paper_outcome_v1 o JOIN paper_signal_v1 s ON s.day=o.day AND s.symbol=o.symbol
        """)
        db.execute("DROP TABLE paper_outcome_v1")
        db.execute("DROP TABLE paper_signal_v1")
        db.commit()
    except Exception:
        db.rollback()
        raise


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


def paper_snapshot(db, symbols, closed_at, context, variant="hourly", session_day=None):
    if db.execute("SELECT 1 FROM scan_snapshot WHERE candle_end=?", (closed_at,)).fetchone():
        return None
    day = (session_day or pakistan_day(closed_at)).isoformat()
    uncapped = variant == "rolling_swing"
    already_selected = set() if uncapped else {
        row[0] for row in db.execute("SELECT symbol FROM paper_signal WHERE day=?", (day,))
    }
    pending = {
        row[0] for row in db.execute("""
            SELECT s.symbol FROM paper_signal s
            LEFT JOIN paper_outcome o ON o.signal_at=s.candle_end AND o.symbol=s.symbol
            WHERE o.signal_at IS NULL
        """)
    }
    lookback = SWING_LOOKBACK if variant in {"swing", "rolling_swing"} else WARMUP + 1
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
        if symbol not in already_selected and symbol not in pending:
            bars = [Candle(*row) for row in rows]
            if variant in {"swing", "rolling_swing"}:
                setup = swing_at(symbol, bars, len(bars) - 1, context, rolling=variant == "rolling_swing")
                candidate = setup[0] if setup is not None else None
            else:
                candidate = find_candidate(symbol, bars, len(bars) - 1, context)
            if (variant == "rolling_swing" and candidate is not None
                    and candidate.features[RELATIVE_VOLUME_INDEX] < AUDIT_MIN_RELATIVE_VOLUME / 2):
                continue
            if candidate is not None:
                candidates.append(candidate)

    remaining = None if uncapped else max(0, DAILY_CAP - len(already_selected))
    selected = [
        {"symbol": candidate.symbol, "side": "LONG" if candidate.side > 0 else "SHORT",
         "reference_close": candidate.close, "invalidation": candidate.stop,
         "paper_entry_utc": datetime.fromtimestamp(
             (closed_at + ENTRY_DELAY_HOURS * HOUR) / 1000, timezone.utc
         ).isoformat(),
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


def settle_paper(db, as_of, variant):
    hold = SWING_HOLD if variant in {"swing", "rolling_swing"} else HOLD
    pendings = db.execute("""
        SELECT s.day,s.symbol,s.candle_end,s.side,s.stop FROM paper_signal s
        LEFT JOIN paper_outcome o ON o.signal_at=s.candle_end AND o.symbol=s.symbol
        WHERE o.signal_at IS NULL AND s.candle_end <= ?
    """, (as_of - (ENTRY_DELAY_HOURS + 1) * HOUR,)).fetchall()
    completed = []
    for day, symbol, signal_at, direction, stop in pendings:
        limit = signal_at + (ENTRY_DELAY_HOURS + hold) * HOUR
        bars = [
            Candle(*row) for row in db.execute("""
                SELECT timestamp,open,high,low,close,volume FROM hourly_candle
                WHERE symbol=? AND timestamp>=? AND timestamp<? ORDER BY timestamp
            """, (symbol, signal_at - HOUR, min(limit, as_of)))
        ]
        entry_index = 1 + ENTRY_DELAY_HOURS
        entry = (bars[entry_index] if len(bars) > entry_index
                 and bars[0].timestamp == signal_at - HOUR
                 and contiguous(bars[:entry_index + 1]) else None)
        side = 1 if direction == "LONG" else -1
        if entry and (entry.open <= 0 or side * (entry.open - stop) <= 0):
            completed.append((day, symbol, signal_at, "invalid_entry", entry.open, entry.timestamp + HOUR, None))
            continue
        if entry:
            result = simulate(bars, 0, Setup(side, stop, ()), PAPER_COST_BPS / 10_000,
                              hold=hold, entry_delay=ENTRY_DELAY_HOURS, settle_early=True,
                              inverse=coin_m_symbol(symbol))
            if result is not None:
                end, net = result
                completed.append((day, symbol, signal_at, "closed", entry.open, bars[end].timestamp + HOUR, net))
                continue
        if as_of >= limit + 24 * HOUR:
            completed.append((day, symbol, signal_at, "data_gap", None, as_of, None))
    with db:
        db.executemany("INSERT OR IGNORE INTO paper_outcome VALUES (?,?,?,?,?,?,?)", completed)
    return completed


def paper_report(db):
    rows = db.execute("""
        SELECT s.symbol,o.status,o.net_r FROM paper_signal s
        LEFT JOIN paper_outcome o ON o.signal_at=s.candle_end AND o.symbol=s.symbol
        ORDER BY o.outcome_at,s.day,s.symbol
    """).fetchall()

    def summarize(records):
        result = metrics([(None, net) for _, status, net in records if status == "closed"])
        result.update({
            "recorded_signals": len(records),
            "pending": sum(status is None for _, status, _ in records),
            "invalid_entry": sum(status == "invalid_entry" for _, status, _ in records),
            "data_gap": sum(status == "data_gap" for _, status, _ in records),
        })
        return result

    market_rows = {"usd_m_crypto": [], "coin_m": [], "gold_perpetual": []}
    for row in rows:
        symbol = row[0]
        group = "gold_perpetual" if symbol == "XAUUSDT" else ("coin_m" if coin_m_symbol(symbol) else "usd_m_crypto")
        market_rows[group].append(row)
    result = summarize(rows)
    result.update({
        "scope": "paper fills",
        "funding_included": False,
        "estimated_cost_bps_per_side": PAPER_COST_BPS,
        "markets": {market: summarize(records) for market, records in market_rows.items()},
    })
    return result


async def snapshots(db, symbols, context, variant):
    period = 24 * HOUR if variant == "swing" else HOUR
    while True:
        now = int(time.time() * 1000)
        as_of = (now - REPORT_DELAY_MS) // HOUR * HOUR
        if now - as_of <= 5 * 60_000 and settle_paper(db, as_of, variant):
            print(json.dumps(paper_report(db), ensure_ascii=False), flush=True)
        closed_at = (now - REPORT_DELAY_MS) // period * period
        if now - closed_at <= 5 * 60_000:
            result = paper_snapshot(db, symbols, closed_at, context, variant)
            if result is not None:
                print(json.dumps(result, ensure_ascii=False), flush=True)
        await asyncio.sleep(15)


async def probe(symbols, market=MARKET):
    streams = "/".join(urllib.parse.quote(f"{symbol.lower()}@kline_1h", safe="@") for symbol in symbols)
    observed = set()
    async with connect(f"{market}/stream?streams={streams}", open_timeout=10, close_timeout=2) as socket:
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
    parser.add_argument("--report", action="store_true", help="Read the paper ledger without connecting")
    args = parser.parse_args()
    if not args.db:
        args.db = f"paper_scanner_{args.variant}.sqlite"
    if args.symbols and not all(valid_symbol(symbol) for symbol in args.symbols):
        parser.error("invalid symbol")
    if args.report:
        with closing(connect_db(args.db)) as db:
            print(json.dumps(paper_report(db), indent=2))
        return 0
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        return 130
    except (OSError, TimeoutError, ValueError, InvalidStatus) as error:
        parser.exit(1, f"Live feed startup: {error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
