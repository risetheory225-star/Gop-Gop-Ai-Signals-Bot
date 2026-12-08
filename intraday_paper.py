"""Collect hourly USD-M closes and paper-rank during the Karachi session."""

import argparse
import asyncio
import json
import os
import time
import urllib.parse
import zipfile
from contextlib import closing
from datetime import datetime, timezone

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from crypto_scanner import HOUR, archived_candles
from live_scanner import (
    COIN_M_MARKET, GROUP_SIZE, MARKET, connect_db, discover_symbols, paper_report, paper_snapshot,
    parse_closed, probe, settle_paper,
)
from strategy_scanner import ContextBook, intraday_session_day
from walk_forward import AUDIT_MIN_RELATIVE_VOLUME, DAY, SWING_LOOKBACK
from gold_spot import spot_status

BACKFILL_SYMBOLS = 36
GOLD_PERPETUAL = "XAUUSDT"
CONNECTION_LEAD_SECONDS = 35
CLOSE_GRACE_SECONDS = 75


def iso(stamp):
    return datetime.fromtimestamp(stamp / 1000, timezone.utc).isoformat()


async def collect_group(market, symbols, target):
    streams = "/".join(
        urllib.parse.quote(f"{symbol.lower()}@kline_1h", safe="@") for symbol in symbols
    )
    expected = set(symbols)
    closing_open = target - HOUR
    deadline = target / 1000 + CLOSE_GRACE_SECONDS
    rows = {}
    while len(rows) < len(expected) and time.time() < deadline:
        remaining = deadline - time.time()
        if remaining <= 0:
            break
        try:
            async with asyncio.timeout(remaining):
                async with connect(f"{market}/stream?streams={streams}", open_timeout=12,
                                   close_timeout=2) as socket:
                    async for message in socket:
                        row = parse_closed(message)
                        if row and row[1] == closing_open and row[0] in expected:
                            rows[row[0]] = row
                            if len(rows) == len(expected):
                                break
        except InvalidStatus as error:
            if error.response.status_code in {401, 403, 451}:
                break
            if time.time() < deadline:
                await asyncio.sleep(2)
        except (TimeoutError, OSError, ConnectionClosed):
            if time.time() < deadline:
                await asyncio.sleep(2)
    return list(rows.values())


async def collect_hour(markets, target):
    lead = target / 1000 - CONNECTION_LEAD_SECONDS - time.time()
    if lead > 0:
        await asyncio.sleep(lead)
    groups = (
        (market, symbols[i:i + GROUP_SIZE])
        for market, symbols in markets.items() for i in range(0, len(symbols), GROUP_SIZE)
    )
    received = await asyncio.gather(*(collect_group(market, group, target) for market, group in groups))
    return [row for shard in received for row in shard]


def backfill_plan(db, symbols, target):
    oldest = target - SWING_LOOKBACK * HOUR
    last_completed_day = (target - HOUR) // DAY * DAY - DAY
    days = range(oldest // DAY * DAY, last_completed_day + 1, DAY)
    offset = (target // HOUR * BACKFILL_SYMBOLS) % len(symbols)
    rotated = symbols[offset:] + symbols[:offset]
    batch = ([GOLD_PERPETUAL] if GOLD_PERPETUAL in symbols else [])
    batch.extend(symbol for symbol in rotated if symbol != GOLD_PERPETUAL)
    requests = {}
    for symbol in batch[:BACKFILL_SYMBOLS]:
        periods = []
        for day in days:
            first = max(day, oldest)
            count = db.execute("""
                SELECT COUNT(*) FROM hourly_candle WHERE symbol=? AND timestamp>=? AND timestamp<?
            """, (symbol, first, day + DAY)).fetchone()[0]
            if count < (day + DAY - first) // HOUR:
                periods.append(datetime.fromtimestamp(day / 1000, timezone.utc).date().isoformat())
        if periods:
            requests[symbol] = periods
    return requests


async def backfill(db, symbols, target):
    requests = backfill_plan(db, symbols, target)
    limit = asyncio.Semaphore(12)

    async def get(symbol, periods):
        async with limit:
            try:
                items = await asyncio.to_thread(archived_candles, symbol, periods, "daily")
                return [(symbol, b.timestamp, b.open, b.high, b.low, b.close, b.volume) for b in items]
            except (OSError, ValueError, KeyError, zipfile.BadZipFile):
                return []

    results = await asyncio.gather(*(get(symbol, periods) for symbol, periods in requests.items()))
    with db:
        db.executemany("INSERT OR IGNORE INTO hourly_candle VALUES (?,?,?,?,?,?,?)",
                       (row for group in results for row in group))
    return sum(map(len, results))


async def market_universe():
    feeds = (MARKET, COIN_M_MARKET)
    results = await asyncio.gather(discover_symbols(MARKET, expected=False),
                                   discover_symbols(COIN_M_MARKET, expected=True),
                                   return_exceptions=True)
    markets = {}
    errors = {}
    for market, result in zip(feeds, results):
        if isinstance(result, Exception):
            errors[market] = type(result).__name__
        else:
            markets[market] = result
    if not markets:
        raise RuntimeError("Both Binance futures feeds were unavailable")
    return markets, errors


async def run(args):
    if args.warm_gold:
        now = int(time.time() * 1000)
        target = (now // HOUR + 1) * HOUR
        with closing(connect_db(args.db)) as db:
            loaded = await backfill(db, [GOLD_PERPETUAL], target)
            total = db.execute("SELECT COUNT(*) FROM hourly_candle WHERE symbol=?",
                               (GOLD_PERPETUAL,)).fetchone()[0]
        print(json.dumps({"mode": "Gold perpetual archive warm-up", "symbol": GOLD_PERPETUAL,
                          "candles_loaded": loaded, "candles_in_state": total}))
        return
    markets, errors = await market_universe()
    symbols = sorted({symbol for group in markets.values() for symbol in group})
    counts = {"usd_m": len(markets.get(MARKET, [])),
              "coin_m": len(markets.get(COIN_M_MARKET, []))}
    gold_key = os.environ.get("XAUUSD_DATA_API_KEY", "")
    if args.check:
        usd = [symbol for symbol in ("BTCUSDT", "ETHUSDT", "XAUUSDT")
               if symbol in markets.get(MARKET, [])]
        coin = [symbol for symbol in ("BTCUSD_PERP", "ETHUSD_PERP")
                if symbol in markets.get(COIN_M_MARKET, [])]
        checks = [(MARKET, usd), (COIN_M_MARKET, coin)]
        seen = await asyncio.gather(*(probe(group, market) for market, group in checks if group),
                                    return_exceptions=True)
        print(json.dumps({"mode": "connectivity check", "market_symbols": counts, "feed_errors": errors,
                          "streams_verified": [symbol for result in seen if isinstance(result, list)
                                               for symbol in result],
                          "xauusd_spot": await asyncio.to_thread(spot_status, gold_key)}))
        return
    now = int(time.time() * 1000)
    target = (now // HOUR + 1) * HOUR
    if target - now > 35 * 60_000:
        print(json.dumps({"status": "outside_hour_close_window", "observed_at_utc": iso(now)}))
        return
    with closing(connect_db(args.db)) as db:
        live_rows, archived_count, spot = await asyncio.gather(
            collect_hour(markets, target), backfill(db, symbols, target),
            asyncio.to_thread(spot_status, gold_key),
        )
        with db:
            db.executemany("INSERT OR IGNORE INTO hourly_candle VALUES (?,?,?,?,?,?,?)", live_rows)
            db.execute("DELETE FROM hourly_candle WHERE timestamp<?",
                       (target - (SWING_LOOKBACK + 48) * HOUR,))
        settle_paper(db, target, "rolling_swing")
        session = intraday_session_day(target)
        report = {
            "mode": "forward paper only",
            "strategy": "rolling_swing",
            "minimum_relative_volume": AUDIT_MIN_RELATIVE_VOLUME,
            "candle_close_utc": iso(target),
            "market_symbols": counts,
            "feed_errors": errors,
            "xauusd_spot": spot,
            "closed_candles_received": len(live_rows),
            "hourly_archive_rows_loaded": archived_count,
            "paper": paper_report(db),
        }
        if session is None:
            report["status"] = "history_collection_outside_signal_session"
        elif not live_rows:
            report["status"] = "no_live_closed_candles"
        else:
            result = paper_snapshot(db, symbols, target, ContextBook(), "rolling_swing", session)
            report["status"] = "paper_ranked" if result is not None else "already_ranked"
            if result is not None:
                report["session_pkt_day"] = session.isoformat()
                report["symbols_with_contiguous_history"] = result["symbols_with_contiguous_history"]
                report["paper_signals"] = result["paper_signals"]
                report["paper"] = paper_report(db)
        print(json.dumps(report, ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="intraday_state/paper.sqlite")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--warm-gold", action="store_true")
    args = parser.parse_args()
    try:
        asyncio.run(run(args))
    except (OSError, TimeoutError, InvalidStatus, ValueError, RuntimeError) as error:
        parser.exit(1, f"Intraday paper startup: {error}\n")


if __name__ == "__main__":
    main()
