"""Always-on closed-candle Futures paper scanner. Python 3.11+, websockets 16."""

import argparse
import asyncio
import json
import math
import os
import sqlite3
import time
from contextlib import closing
from urllib.parse import quote, urlencode
from urllib.request import urlopen

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from crypto_scanner import HOUR, Candle, coin_m_symbol
from intraday_paper import market_universe
from live_scanner import COIN_M_MARKET, MARKET, PAPER_COST_BPS
from paper_telegram import market_label, pkt, recipient, telegram
from strategy_scanner import ContextBook
from walk_forward import AUDIT_MIN_RELATIVE_VOLUME, DAY, RELATIVE_VOLUME_INDEX, swing_daily

MINUTE = 60_000
WEEK = 7 * DAY
MONDAY = 4 * DAY  # 1970-01-05 00:00 UTC
PKT_OFFSET = 5 * HOUR
DAILY_LIMIT = 10
ALERT_WINDOW = DAY // DAILY_LIMIT
RANK_DELAY = 20_000
ENTRY_TTL = 15 * MINUTE
MIN_SCORE = 0.72
SIDE_COST = PAPER_COST_BPS / 10_000
BASE = {"1m": MINUTE, "1h": HOUR, "1d": DAY}
FORMATS = {
    "1m": ("1m", 1), "2m": ("1m", 2), "3m": ("1m", 3), "5m": ("1m", 5),
    "10m": ("1m", 10), "15m": ("1m", 15), "30m": ("1m", 30),
    "1h": ("1h", 1), "2h": ("1h", 2), "3h": ("1h", 3),
    "4h": ("1h", 4), "6h": ("1h", 6), "1d": ("1d", 1),
    "1w": ("1d", 7),
}
LOOKBACK = 12
SEED_LIMIT = {"1m": 390, "1h": 90, "1d": 98}
VERIFY_SYMBOLS = {"BTCUSDT", "BTCUSD_PERP", "XAUUSDT"}


def open_db(path):
    db = sqlite3.connect(path)
    db.executescript("""
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=NORMAL;
        CREATE TABLE IF NOT EXISTS mtf_candle (
            symbol TEXT NOT NULL, frame TEXT NOT NULL, opened INTEGER NOT NULL,
            open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
            close REAL NOT NULL, volume REAL NOT NULL,
            PRIMARY KEY(symbol,frame,opened)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS mtf_signal (
            symbol TEXT NOT NULL, frame TEXT NOT NULL, closed INTEGER NOT NULL,
            side INTEGER NOT NULL, stop REAL NOT NULL, entry REAL,
            updated INTEGER, state TEXT NOT NULL DEFAULT 'pending',
            outcome_r REAL, PRIMARY KEY(symbol,frame,closed)
        ) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS mtf_active
            ON mtf_signal(symbol,frame) WHERE state IN ('pending','open');
        CREATE TABLE IF NOT EXISTS mtf_outbox (id TEXT PRIMARY KEY, body TEXT NOT NULL, sent INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS telegram_recipient (
            slot INTEGER PRIMARY KEY CHECK (slot=1), sealed_id BLOB NOT NULL
        );
        CREATE TABLE IF NOT EXISTS mtf_candidate (
            closed INTEGER NOT NULL, symbol TEXT NOT NULL, frame TEXT NOT NULL,
            side INTEGER NOT NULL, reference REAL NOT NULL, stop REAL NOT NULL,
            score REAL NOT NULL, relative_volume REAL NOT NULL,
            PRIMARY KEY(closed,symbol,frame)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS mtf_alert (
            slot INTEGER PRIMARY KEY, symbol TEXT NOT NULL, frame TEXT NOT NULL,
            closed INTEGER NOT NULL, low REAL NOT NULL, high REAL NOT NULL,
            tp1 REAL NOT NULL, tp2 REAL NOT NULL, expires INTEGER NOT NULL,
            activated INTEGER, filled INTEGER, tp1_hit INTEGER NOT NULL DEFAULT 0,
            exit_price REAL, exit_reason TEXT,
            UNIQUE(symbol,frame,closed)
        );
    """)
    return db


def parse_event(message):
    packet = json.loads(message)
    event = packet.get("data", packet)
    if event.get("e") != "kline":
        return None
    k = event.get("k", {})
    frame = k.get("i")
    if frame not in BASE or k.get("x") is not True:
        return None
    opened = int(k["t"])
    if opened % BASE[frame] or int(k["T"]) != opened + BASE[frame] - 1:
        return None
    candle = Candle(opened, *(float(k[key]) for key in ("o", "h", "l", "c", "v")))
    if (not all(math.isfinite(v) for v in (candle.open, candle.high, candle.low, candle.close, candle.volume))
            or candle.low <= 0 or candle.volume < 0
            or not candle.low <= min(candle.open,candle.close) <= max(candle.open,candle.close) <= candle.high):
        return None
    return event["s"], frame, candle


def save_bar(db, symbol, frame, bar):
    return db.execute("INSERT OR IGNORE INTO mtf_candle VALUES (?,?,?,?,?,?,?,?)",
                      (symbol, frame, bar.timestamp, bar.open, bar.high, bar.low, bar.close,
                       bar.volume)).rowcount


def aggregate(db, symbol, base, count, close):
    period = BASE[base] * count
    start = close - period
    rows = db.execute("""
        SELECT opened,open,high,low,close,volume FROM mtf_candle
        WHERE symbol=? AND frame=? AND opened>=? AND opened<? ORDER BY opened
    """, (symbol, base, start, close)).fetchall()
    if [row[0] for row in rows] != list(range(start, close, BASE[base])):
        return None
    return Candle(start, rows[0][1], max(r[2] for r in rows), min(r[3] for r in rows),
                  rows[-1][4], sum(r[5] for r in rows))


def queue(db, key, body):
    db.execute("INSERT OR IGNORE INTO mtf_outbox(id,body) VALUES (?,?)", (key, body))


def trade_r(symbol, side, entry, stop, exit_price):
    if coin_m_symbol(symbol):
        return (side * (1 / entry - 1 / exit_price) - SIDE_COST * (1 / entry + 1 / exit_price)) / abs(1 / entry - 1 / stop)
    return (side * (exit_price - entry) - SIDE_COST * (entry + exit_price)) / abs(entry - stop)


def acceptable_fill(symbol, side, entry, stop, tp1, tp2):
    return (min(entry, stop, tp1, tp2) > 0 and side * (entry - stop) > 0
            and trade_r(symbol, side, entry, stop, stop) >= -1.5
            and trade_r(symbol, side, entry, stop, tp1) >= 0.5
            and trade_r(symbol, side, entry, stop, tp2) >= 1.25)


def entry_plan(symbol, side, reference, stop):
    risk = abs(reference - stop)
    low, high = reference - risk / 8, reference + risk / 8
    tp1, tp2 = reference + side * risk, reference + side * 2 * risk
    if all(acceptable_fill(symbol, side, entry, stop, tp1, tp2) for entry in (low, high)):
        return low, high, tp1, tp2


def select_alert(db, now):
    slot = (now + PKT_OFFSET) // ALERT_WINDOW
    cutoff = (now - RANK_DELAY) // MINUTE * MINUTE
    with db:
        db.execute("DELETE FROM mtf_candidate WHERE closed < ?", (cutoff,))
        if db.execute("SELECT 1 FROM mtf_alert WHERE slot=?", (slot,)).fetchone():
            return
        candidate = db.execute("""
            SELECT c.symbol,c.frame,c.closed,c.side,c.reference,c.stop
            FROM mtf_candidate c WHERE c.closed=? AND NOT EXISTS (
                SELECT 1 FROM mtf_alert a JOIN mtf_signal s USING(symbol,frame,closed)
                WHERE a.symbol=c.symbol AND s.state IN ('pending','open')
            ) ORDER BY c.score DESC,c.relative_volume DESC,c.symbol,c.frame LIMIT 1
        """, (cutoff,)).fetchone()
        if candidate is None:
            return
        symbol, frame, closed, side, reference, stop = candidate
        low, high, tp1, tp2 = entry_plan(symbol, side, reference, stop)
        expires = cutoff + ENTRY_TTL
        db.execute("INSERT INTO mtf_signal(symbol,frame,closed,side,stop) VALUES (?,?,?,?,?)",
                   (symbol, frame, closed, side, stop))
        db.execute("""INSERT INTO mtf_alert(slot,symbol,frame,closed,low,high,tp1,tp2,expires)
                      VALUES (?,?,?,?,?,?,?,?,?)""", (slot, symbol, frame, closed, low, high, tp1, tp2, expires))
        direction = "LONG" if side > 0 else "SHORT"
        queue(db, f"quality:{slot}",
              f"PAPER SIGNAL | {market_label(symbol)} | {frame} | {direction}\n"
              f"Entry zone: {low:.10g} – {high:.10g}\n"
              f"Stop loss: {stop:.10g}\nTP1: {tp1:.10g} | TP2: {tp2:.10g}\n"
              f"Entry valid until {pkt(expires)}. Skip if price stays outside the zone.\n"
              "Paper only. No live order.")


def settle(db, symbol, bar):
    active = db.execute("""
        SELECT s.frame,s.closed,s.side,s.stop,s.entry,s.updated,
               a.slot,a.low,a.high,a.tp1,a.tp2,a.expires,a.activated,a.filled,a.tp1_hit
        FROM mtf_signal s LEFT JOIN mtf_alert a USING(symbol,frame,closed)
        WHERE s.symbol=? AND s.state IN ('pending','open')
    """, (symbol,)).fetchall()
    for frame, closed, side, stop, entry, updated, slot, low, high, tp1, tp2, valid, start, filled, partial in active:
        planned = closed + MINUTE
        if bar.timestamp < planned or (updated is not None and bar.timestamp <= updated):
            continue
        source, count = FORMATS[frame]
        outcome, state = None, "open"
        exit_price, exit_reason = None, None
        if slot is not None and entry is None:
            if bar.timestamp >= valid:
                state = "no_fill"
            elif (start is None or bar.timestamp < start or not low <= bar.open <= high
                  or not acceptable_fill(symbol, side, bar.open, stop, tp1, tp2)):
                continue
            else:
                entry, filled = bar.open, bar.timestamp
        elif ((entry is None and bar.timestamp != planned)
              or (updated is not None and bar.timestamp != updated + MINUTE)):
            state = "data_gap"
        elif entry is None:
            if side * (bar.open - stop) <= 0:
                state = "no_fill"
            else:
                entry = bar.open

        if state == "open":
            expiry = (filled if slot is not None else planned) + 4 * BASE[source] * count
            target = tp2 if slot is not None else entry + 2 * side * abs(entry - stop)
            hit_stop = bar.low <= stop if side > 0 else bar.high >= stop
            hit_target = bar.high >= target if side > 0 else bar.low <= target
            if hit_stop:
                exit_price = min(stop, bar.open) if side > 0 else max(stop, bar.open)
                exit_reason = "stop"
            else:
                if slot is not None and (bar.high >= tp1 if side > 0 else bar.low <= tp1):
                    partial = 1
                if hit_target:
                    exit_price, exit_reason = target, "tp2"
                elif bar.timestamp + MINUTE >= expiry:
                    exit_price, exit_reason = bar.close, "timeout"
            if exit_price is not None:
                outcome = trade_r(symbol, side, entry, stop, exit_price)
                if partial:
                    outcome = (outcome + trade_r(symbol, side, entry, stop, tp1)) / 2
                state = "closed"
        db.execute("""
            UPDATE mtf_signal SET state=?, entry=?, updated=?, outcome_r=?
            WHERE symbol=? AND frame=? AND closed=?
        """, (state, entry, bar.timestamp, outcome, symbol, frame, closed))
        if slot is not None:
            db.execute("""UPDATE mtf_alert SET filled=?,tp1_hit=?,exit_price=?,exit_reason=?
                          WHERE slot=?""", (filled, partial, exit_price, exit_reason, slot))
            if state != "open":
                print(json.dumps({"paper_signal": slot, "symbol": symbol, "frame": frame,
                                  "state": state, "entry": entry, "stop": stop,
                                  "tp1_hit": bool(partial), "exit": exit_price, "reason": exit_reason,
                                  "net_r": outcome, "estimated_cost_bps_per_side": PAPER_COST_BPS}), flush=True)


def rank_close(db, symbol, frame, end, context):
    base, count = FORMATS[frame]
    duration = BASE[base] * count
    anchor = MONDAY if duration == WEEK else 0
    if (end - anchor) % duration:
        return
    if db.execute("""
        SELECT 1 FROM mtf_signal WHERE symbol=? AND frame=? AND state IN ('pending','open')
    """, (symbol, frame)).fetchone():
        return
    aggregates = [aggregate(db, symbol, base, count, close)
                  for close in range(end - (LOOKBACK - 1) * duration, end + duration, duration)]
    if any(bar is None for bar in aggregates):
        return
    found = swing_daily(symbol, aggregates, LOOKBACK - 1, context, require_utc_close=False, period=duration)
    if found is None:
        return
    candidate, _ = found
    relative_volume = candidate.features[RELATIVE_VOLUME_INDEX]
    if (candidate.rule_score < MIN_SCORE or relative_volume < AUDIT_MIN_RELATIVE_VOLUME / 2
            or not entry_plan(symbol, candidate.side, candidate.close, candidate.stop)):
        return
    db.execute("""INSERT OR IGNORE INTO mtf_candidate VALUES (?,?,?,?,?,?,?,?)""",
               (end, symbol, frame, candidate.side, candidate.close, candidate.stop,
                candidate.rule_score, relative_volume))


def ingest(db, item, frames, context):
    symbol, base, bar = item
    end = bar.timestamp + BASE[base]
    with db:
        if not save_bar(db, symbol, base, bar):
            return
        if base == "1m":
            settle(db, symbol, bar)
        # Recover history silently. Only a current closed candle can start a paper setup.
        if not 0 <= int(time.time() * 1000) - end < MINUTE:
            return
        for frame in frames:
            if FORMATS[frame][0] == base:
                rank_close(db, symbol, frame, end, context)
        keep = SEED_LIMIT[base] + 60
        db.execute("DELETE FROM mtf_candle WHERE symbol=? AND frame=? AND opened<?",
                   (symbol, base, end - keep * BASE[base]))


def subscriptions(symbols, bases):
    return "/".join(quote(f"{symbol.lower()}@kline_{base}", safe="@")
                    for symbol in symbols for base in bases)


async def check_markets(markets):
    async def sample(market, symbols):
        seen = set()
        stream = subscriptions(symbols, ["1m"])
        async with connect(f"{market}/stream?streams={stream}", open_timeout=12, close_timeout=2) as socket:
            async with asyncio.timeout(85):
                while len(seen) < len(symbols):
                    item = parse_event(await socket.recv())
                    if item and item[0] in symbols:
                        seen.add(item[0])
        return sorted(seen)
    selected = [(m, [s for s in (("BTCUSDT","XAUUSDT") if m == MARKET else ("BTCUSD_PERP",))
                     if s in names]) for m, names in markets.items()]
    selected = [(market, symbols) for market, symbols in selected if symbols]
    found = await asyncio.gather(*(sample(m,s) for m,s in selected))
    return sorted(s for group in found for s in group)


async def stream_market(db, market, symbols, frames, context):
    # Minute bars are also needed to model entry and exit timing.
    bases = sorted({"1m", *(FORMATS[frame][0] for frame in frames)})
    stream = subscriptions(symbols, bases)
    unverified = VERIFY_SYMBOLS.intersection(symbols)
    delay = 2
    while True:
        try:
            async with connect(f"{market}/stream?streams={stream}", open_timeout=12, close_timeout=2) as socket:
                delay = 2
                async for message in socket:
                    item = parse_event(message)
                    if item:
                        ingest(db, item, frames, context)
                        symbol, base, bar = item
                        if base == "1m" and symbol in unverified:
                            unverified.remove(symbol)
                            print(f"Live 1m candle received for {symbol} ({pkt(bar.timestamp + MINUTE)}).", flush=True)
        except InvalidStatus as error:
            code = error.response.status_code
            if code in {401,403,451}:
                raise RuntimeError(f"public Futures stream unavailable (HTTP {code})") from None
            print(f"Feed reconnecting after HTTP {code}.", flush=True)
        except (TimeoutError, OSError, ConnectionClosed):
            print("Feed interrupted. Reconnecting.", flush=True)
        await asyncio.sleep(delay)
        delay = min(60, delay * 2)


def recent_bars(symbol, base, cutoff):
    coin = coin_m_symbol(symbol)
    endpoint = "https://dapi.binance.com/dapi/v1/klines" if coin else "https://fapi.binance.com/fapi/v1/klines"
    params = urlencode({"symbol":symbol,"interval":base,"limit":SEED_LIMIT[base],"endTime":cutoff-1})
    with urlopen(f"{endpoint}?{params}", timeout=15) as reply:
        rows = json.load(reply)
    return [Candle(int(row[0]),*map(float,row[1:6])) for row in rows if int(row[6]) < cutoff]


async def backfill(db, symbols, frames):
    cutoff = int(time.time() * 1000)
    bases = sorted({"1m", *(FORMATS[frame][0] for frame in frames)})
    # Serial calls keep seed request bursts bounded across the full universe.
    # Immutable closed bars are inserted without generating historical notifications.
    for symbol in symbols:
        for base in bases:
            await asyncio.sleep(.28)
            try:
                bars = await asyncio.to_thread(recent_bars, symbol, base, cutoff)
            except OSError as error:
                status = getattr(error, "code", None)
                if status in {401,403,429,451}:
                    print(f"REST seed paused (HTTP {status}); retaining received closed candles.", flush=True)
                    return
                continue
            with db:
                for bar in bars:
                    save_bar(db,symbol,base,bar)


def pair_from_file(path, token, pair):
    with closing(sqlite3.connect(path)) as db:
        chat_id = recipient(db, token, pair)
    if telegram(token, "getChat", chat_id=chat_id).get("type") != "private":
        raise RuntimeError("Telegram destination must be a paired private chat")
    return chat_id


async def deliver(db, path, token, pair):
    while True:
        try:
            # SQLite's connection stays on the event loop thread. Use a separate
            # connection for pairing so Telegram I/O cannot block the feeds.
            chat_id = await asyncio.to_thread(pair_from_file, path, token, pair)
            break
        except RuntimeError as error:
            print(f"Telegram pairing pending: {error}", flush=True)
            await asyncio.sleep(30)
    print("Telegram private chat verified.", flush=True)
    print(f"Ranked paper alerts enabled: up to {DAILY_LIMIT} per Pakistan day; result messages disabled.", flush=True)
    while True:
        now = time.time_ns() // 1_000_000
        select_alert(db, now)
        slot = (now + PKT_OFFSET) // ALERT_WINDOW
        queued = db.execute("""SELECT o.id,o.body FROM mtf_alert a JOIN mtf_outbox o
                               ON o.id='quality:' || a.slot WHERE a.slot=? AND o.sent=0
                               AND a.expires > ?""", (slot, now + MINUTE)).fetchone()
        if queued:
            key, message = queued
            try:
                await asyncio.to_thread(telegram, token, "sendMessage", chat_id=chat_id, text=message)
            except RuntimeError:
                print("Telegram delivery failed; the signal can retry while valid.", flush=True)
            else:
                activated = (time.time_ns() // 60_000_000_000 + 1) * MINUTE
                with db:
                    db.execute("UPDATE mtf_outbox SET sent=1 WHERE id=?", (key,))
                    db.execute("UPDATE mtf_alert SET activated=? WHERE slot=?", (activated, slot))
                print(f"Telegram accepted ranked paper signal {slot}.", flush=True)
        await asyncio.sleep(3)


async def run(args):
    if args.check:
        markets, errors = await market_universe()
        verified = await check_markets(markets)
        print(json.dumps({"available_symbols":sum(map(len,markets.values())),
                          "feed_errors":errors,"timeframes":list(args.frames),
                          "verified_live_closed_1m":verified}),flush=True)
        if not {"BTCUSDT","BTCUSD_PERP","XAUUSDT"} <= set(verified):
            raise RuntimeError("One or more requested verification streams were unavailable")
        return
    token = os.environ.get("TELEGRAM_BOT_TOKEN","")
    pair = os.environ.get("TELEGRAM_PAIR_CODE","")
    if not token or not (pair or os.environ.get("TELEGRAM_CHAT_ID")):
        raise RuntimeError("Set TELEGRAM_BOT_TOKEN and TELEGRAM_PAIR_CODE or TELEGRAM_CHAT_ID on the worker")
    with closing(open_db(args.db)) as db:
        context = ContextBook()
        while True:
            markets, errors = await market_universe()
            symbols = sorted({symbol for names in markets.values() for symbol in names})
            print(json.dumps({"available_symbols":len(symbols),"feed_errors":errors,
                              "timeframes":list(args.frames),"spot_gold_included":False}),flush=True)
            try:
                async with asyncio.timeout(6 * 3600):
                    async with asyncio.TaskGroup() as tasks:
                        for market, names in markets.items():
                            for start in range(0,len(names),32):
                                tasks.create_task(stream_market(db,market,names[start:start+32],args.frames,context))
                        if args.rest_seed:
                            tasks.create_task(backfill(db,symbols,args.frames))
                        tasks.create_task(deliver(db,args.db,token,pair))
            except TimeoutError:
                # Refresh contract listings without discarding the state or outbox.
                continue


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db",default="multiframe_paper.sqlite")
    parser.add_argument("--frames",nargs="+",choices=tuple(FORMATS),default=tuple(FORMATS))
    parser.add_argument("--rest-seed",action="store_true")
    parser.add_argument("--check",action="store_true")
    try:
        asyncio.run(run(parser.parse_args()))
    except (OSError,ValueError,RuntimeError) as error:
        parser.exit(1,f"Multi-timeframe worker: {error}\n")


if __name__ == "__main__":
    main()
