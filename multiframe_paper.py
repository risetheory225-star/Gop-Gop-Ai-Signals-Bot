"""Always-on closed-candle Futures paper scanner. Python 3.11+, websockets 16."""

import argparse
import asyncio
import json
import math
import os
import sqlite3
import statistics
import time
import zipfile
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
from urllib.parse import quote, urlencode
from urllib.request import urlopen

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from crypto_scanner import HOUR, Candle, archived_candles, coin_m_symbol, monthly_periods
from intraday_paper import market_universe
from live_scanner import COIN_M_MARKET, MARKET, PAPER_COST_BPS
from paper_telegram import market_label, pkt, recipient, telegram
from strategy_scanner import ContextBook
from walk_forward import DAY

MINUTE = 60_000
PKT_OFFSET = 5 * HOUR
DAILY_LIMIT = 10
ALERT_WINDOW = DAY // DAILY_LIMIT
RANK_DELAY = 20_000
ENTRY_TTL = HOUR
MAX_HOLD = 6 * HOUR
MIN_SCORE = 0.65
SIDE_COST = PAPER_COST_BPS / 10_000
FIB_RETRACE = (0.50, 0.618)
TARGET_MOVE = (0.05, 0.10)
STOP_MOVE = (0.02, 0.03)
PROFILE_TOLERANCE = 1e-10
BASE = {"1m": MINUTE, "1h": HOUR, "1d": DAY}
FORMATS = {
    "1m": ("1m", 1), "2m": ("1m", 2), "3m": ("1m", 3), "5m": ("1m", 5),
    "10m": ("1m", 10), "15m": ("1m", 15), "30m": ("1m", 30),
    "1h": ("1h", 1), "2h": ("1h", 2), "3h": ("1h", 3),
    "4h": ("1h", 4), "6h": ("1h", 6), "1d": ("1d", 1),
    "1w": ("1d", 7),
}
LOOKBACK = 12
SCAN_FRAMES = tuple(frame for frame in FORMATS if frame not in {"1m", "2m", "3m", "1w"})
CONTEXT_FRAMES = ("30m", "1h", "2h", "3h", "4h", "6h", "1d")
SEED_LIMIT = {"1m": 720, "1h": 90, "1d": 98}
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
        CREATE TABLE IF NOT EXISTS mtf_intraday_candidate (
            closed INTEGER NOT NULL, symbol TEXT NOT NULL, frame TEXT NOT NULL,
            side INTEGER NOT NULL, low REAL NOT NULL, high REAL NOT NULL, stop REAL NOT NULL,
            tp1 REAL NOT NULL, tp2 REAL NOT NULL, score REAL NOT NULL,
            relative_volume REAL NOT NULL, factors TEXT NOT NULL,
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


def in_move_band(value, limits):
    return limits[0] - PROFILE_TOLERANCE <= value <= limits[1] + PROFILE_TOLERANCE


def requested_move_profile(side, low, high, stop, tp1, tp2):
    return (side in (-1, 1) and 0 < low <= high and min(stop, tp1, tp2) > 0
            and side * (tp2 - tp1) > 0
            and all(in_move_band(side * (entry - stop) / entry, STOP_MOVE)
                    and in_move_band(side * (tp1 - entry) / entry, TARGET_MOVE)
                    and in_move_band(side * (tp2 - entry) / entry, TARGET_MOVE)
                    for entry in (low, high)))


def select_alert(db, now):
    slot = (now + PKT_OFFSET) // ALERT_WINDOW
    cutoff = (now - RANK_DELAY) // MINUTE * MINUTE
    with db:
        db.execute("DELETE FROM mtf_intraday_candidate WHERE closed < ?", (cutoff,))
        if db.execute("SELECT 1 FROM mtf_alert WHERE slot=?", (slot,)).fetchone():
            return
        candidates = db.execute("""
            SELECT c.symbol,c.frame,c.closed,c.side,c.low,c.high,c.stop,c.tp1,c.tp2,c.factors
            FROM mtf_intraday_candidate c WHERE c.closed=? AND NOT EXISTS (
                SELECT 1 FROM mtf_alert a JOIN mtf_signal s USING(symbol,frame,closed)
                WHERE a.symbol=c.symbol AND s.state IN ('pending','open')
            ) ORDER BY c.score DESC,c.relative_volume DESC,c.symbol,c.frame
        """, (cutoff,))
        candidate = next((row for row in candidates if requested_move_profile(*row[3:9])), None)
        if candidate is None:
            return
        symbol, frame, closed, side, low, high, stop, tp1, tp2, factors = candidate
        expires = cutoff + ENTRY_TTL
        db.execute("INSERT INTO mtf_signal(symbol,frame,closed,side,stop) VALUES (?,?,?,?,?)",
                   (symbol, frame, closed, side, stop))
        db.execute("""INSERT INTO mtf_alert(slot,symbol,frame,closed,low,high,tp1,tp2,expires)
                      VALUES (?,?,?,?,?,?,?,?,?)""", (slot, symbol, frame, closed, low, high, tp1, tp2, expires))
        direction = "LONG" if side > 0 else "SHORT"
        queue(db, f"intraday:{slot}",
              f"INTRADAY PAPER SIGNAL | {market_label(symbol)} | {frame} | {direction}\n"
              f"Entry on retest: {low:.10g} – {high:.10g}\n"
              f"Stop loss: {stop:.10g}\nTP1: {tp1:.10g} | TP2: {tp2:.10g}\n"
              f"Entry valid until {pkt(expires)}. No chase if the zone is missed.\n"
              f"Target price moves: 5–10%. Stop distance: 2–3%.\n"
              f"Planned hold: 3–6h. Stop or target can close it sooner.\n"
              f"Setup: {factors}\n"
              "Paper only. No live order.")


def settle(db, symbol, bar):
    active = db.execute("""
        SELECT s.frame,s.closed,s.side,s.stop,s.entry,s.updated,
               a.slot,a.low,a.high,a.tp1,a.tp2,a.expires,a.activated,a.filled,a.tp1_hit,
               EXISTS (SELECT 1 FROM mtf_outbox o WHERE o.id='intraday:' || a.slot)
        FROM mtf_signal s LEFT JOIN mtf_alert a USING(symbol,frame,closed)
        WHERE s.symbol=? AND s.state IN ('pending','open')
    """, (symbol,)).fetchall()
    for frame, closed, side, stop, entry, updated, slot, low, high, tp1, tp2, valid, start, filled, partial, intraday in active:
        planned = closed + MINUTE
        if bar.timestamp < planned or (updated is not None and bar.timestamp <= updated):
            continue
        source, count = FORMATS[frame]
        outcome, state = None, "open"
        exit_price, exit_reason = None, None
        retest_bar = False
        if slot is not None and entry is None:
            if bar.timestamp >= valid:
                state = "no_fill"
                exit_reason = "entry_expired"
            elif start is None or bar.timestamp < start:
                continue
            else:
                offer = bar.open
                if intraday and side * (bar.open - stop) <= 0:
                    state, exit_reason = "no_fill", "gap_past_stop"
                else:
                    if intraday and not low <= offer <= high:
                        near = high if side == 1 else low
                        if not (low <= bar.high and bar.low <= high and side * (offer - near) > 0):
                            continue
                        offer, retest_bar = near, True
                    if not low <= offer <= high or not acceptable_fill(symbol, side, offer, stop, tp1, tp2):
                        continue
                    entry, filled = offer, bar.timestamp
        elif ((entry is None and bar.timestamp != planned)
              or (updated is not None and bar.timestamp != updated + MINUTE)):
            state = "data_gap"
        elif entry is None:
            if side * (bar.open - stop) <= 0:
                state = "no_fill"
            else:
                entry = bar.open

        if state == "open" and (min(entry, stop) <= 0 or side * (entry - stop) <= 0
                                or (coin_m_symbol(symbol) and 1 / entry == 1 / stop)):
            state, exit_reason = "invalid_risk", "invalid_entry_stop_distance"
        if state == "open":
            maximum_hold = MAX_HOLD if intraday else 4 * BASE[source] * count
            expiry = (filled if slot is not None else planned) + maximum_hold
            target = tp2 if slot is not None else entry + 2 * side * abs(entry - stop)
            hit_stop = bar.low <= stop if side > 0 else bar.high >= stop
            hit_target = bar.high >= target if side > 0 else bar.low <= target
            if hit_stop:
                exit_price = min(stop, bar.open) if side > 0 else max(stop, bar.open)
                exit_reason = "stop"
            elif not retest_bar:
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


def frame_history(db, symbol, frame, end, length):
    base, count = FORMATS[frame]
    step = BASE[base]
    duration = step * count
    end = end // duration * duration
    start = end - length * duration
    rows = db.execute("""
        SELECT opened,open,high,low,close,volume FROM mtf_candle
        WHERE symbol=? AND frame=? AND opened>=? AND opened<? ORDER BY opened
    """, (symbol, base, start, end)).fetchall()
    if len(rows) != count * length or any(row[0] != start + i * step for i, row in enumerate(rows)):
        return []
    candles = []
    for i in range(0, len(rows), count):
        batch = rows[i:i + count]
        candles.append(Candle(batch[0][0], batch[0][1], max(row[2] for row in batch),
                              min(row[3] for row in batch), batch[-1][4], sum(row[5] for row in batch)))
    return candles


def average_range(bars):
    return statistics.fmean(max(bar.high, prev.close) - min(bar.low, prev.close)
                            for prev, bar in zip(bars, bars[1:]))


def fib_pullback(sweeps, side):
    extreme = (lambda bar: bar.low) if side == 1 else (lambda bar: bar.high)
    origin_index = min(range(len(sweeps)), key=lambda i: (side * extreme(sweeps[i]), -i))
    origin = extreme(sweeps[origin_index])
    # The sweep bar's wick on the opposite side may precede the sweep itself.
    # Use its confirmed close and any subsequent closed candles for the leg.
    peaks = [sweeps[origin_index].close]
    peaks.extend(bar.high if side == 1 else bar.low for bar in sweeps[origin_index + 1:])
    end = max(peaks, key=lambda price: side * price)
    move = end - origin
    return tuple(sorted(end - ratio * move for ratio in FIB_RETRACE))


def structural_stop(side, sweep, zone_edge, contexts, atr, intraday_range):
    boundary = min(sweep, zone_edge) if side == 1 else max(sweep, zone_edge)
    liquidity = [boundary]
    for series in contexts.values():
        adverse = [bar.low if side == 1 else bar.high for bar in series]
        for i in range(1, len(adverse) - 1):
            level = adverse[i]
            if not (0 < side * (boundary - level) <= 0.65 * intraday_range):
                continue
            if side * level <= min(side * adverse[i - 1], side * adverse[i + 1]) and all(
                side * price >= side * level for price in adverse[i + 1:]
            ):
                liquidity.append(level)
    outer = min(liquidity, key=lambda price: side * price)
    return outer - side * max(0.30 * atr, 0.30 * intraday_range)


def structure_plan(symbol, bars, contexts, stats=None):
    def reject(reason):
        if stats is not None:
            stats[reason] += 1
        return None

    current, history = bars[-1], bars[:-1]
    atr = average_range(history)
    if atr <= 0:
        return reject("flat_candles")
    nearby = contexts.get("30m") or contexts.get("1h")
    if not nearby:
        return reject("missing_30m_and_1h")
    intraday_range = average_range(nearby)
    if intraday_range <= 0:
        return reject("flat_context")
    previous_liquidity = history[-9:-3]
    sweeps = bars[-3:]
    swept_low = min(bar.low for bar in sweeps)
    swept_high = max(bar.high for bar in sweeps)
    floor = min(bar.low for bar in previous_liquidity)
    ceiling = max(bar.high for bar in previous_liquidity)
    bullish = swept_low < floor < current.close
    bearish = swept_high > ceiling > current.close
    if bullish == bearish:
        return reject("no_clear_liquidity_sweep")
    side = 1 if bullish else -1
    if side * (current.close - current.open) < 0.15 * atr:
        return reject("weak_reclaim")
    trend_votes = []
    for series in contexts.values():
        drift = statistics.fmean(bar.close for bar in series[-2:]) - statistics.fmean(bar.close for bar in series)
        trend_votes.append(side * drift > 0)
    if not trend_votes or sum(trend_votes) * 2 <= len(trend_votes):
        return reject("trend_disagreement")
    volume = statistics.fmean(bar.volume for bar in history)
    relative = current.volume / volume if volume else 0
    if relative < 1.1:
        return reject("weak_volume")

    zones = []
    blocks = []
    for i in range(2, len(bars)):
        before, impulse, after = bars[i - 2:i + 1]
        if side * (impulse.close - impulse.open) < 0.45 * atr:
            continue
        gap_low, gap_high = (before.high, after.low) if side == 1 else (after.high, before.low)
        future = bars[i + 1:]
        if gap_high - gap_low >= 0.08 * atr:
            if all(bar.close > gap_low if side == 1 else bar.close < gap_high for bar in future):
                zones.append((gap_low, gap_high))
        opposing = side * (before.close - before.open) < 0
        breaks_origin = impulse.close > before.high if side == 1 else impulse.close < before.low
        if opposing and breaks_origin and all(
            bar.close > before.low if side == 1 else bar.close < before.high for bar in bars[i:]
        ):
            blocks.append((before.low, before.high))

    reference = current.close
    structure = swept_low if side == 1 else swept_high
    fib_low, fib_high = fib_pullback(sweeps, side)
    liquidity = set()
    for series in [bars, *contexts.values()]:
        for prev, bar, following in zip(series, series[1:], series[2:]):
            if side == 1 and bar.high > max(prev.high, following.high):
                liquidity.add(bar.high)
            elif side == -1 and bar.low < min(prev.low, following.low):
                liquidity.add(bar.low)
    levels = sorted(liquidity, reverse=side < 0)

    best = None
    retest_zones = 0
    fib_zones = 0
    for zone_low, zone_high, label in [*(z + ("FVG",) for z in zones), *(z + ("OB",) for z in blocks)]:
        if not (zone_high < reference if side == 1 else zone_low > reference):
            continue
        near = zone_high if side == 1 else zone_low
        if not 0 < side * (reference - near) <= 0.85 * intraday_range:
            continue
        retest_zones += 1
        low, high = max(zone_low, fib_low), min(zone_high, fib_high)
        near = high if side == 1 else low
        if high <= low or side * (reference - near) > 0.85 * intraday_range:
            continue
        fib_zones += 1
        zone_edge = zone_low if side == 1 else zone_high
        stop = structural_stop(side, structure, zone_edge, contexts, atr, intraday_range)
        nearest_entry = low if side == 1 else high
        minimum_stop = nearest_entry * (1 - side * STOP_MOVE[0])
        stop = min(stop, minimum_stop) if side == 1 else max(stop, minimum_stop)
        if stop <= 0 or any(not in_move_band(side * (e - stop) / e, STOP_MOVE) for e in (low, high)):
            continue
        has_overlap = any(a <= high and b >= low for a, b in (blocks if label == "FVG" else zones))
        tp1 = tp2 = None
        for level in levels:
            target = level - side * 0.05 * intraday_range
            if not 1.25 * intraday_range <= side * (target - near) <= 4.5 * intraday_range:
                continue
            if any(not in_move_band(side * (target - e) / e, TARGET_MOVE) for e in (low, high)):
                continue
            if min(low, high, stop, target) <= 0 or any(side * (entry - stop) <= 0 for entry in (low, high)):
                continue
            returns = [trade_r(symbol, side, entry, stop, target) for entry in (low, high)]
            if tp1 is None and min(returns) >= 0.5:
                tp1 = target
            elif (tp1 is not None and side * (target - near) >= 2 * intraday_range
                  and side * (target - tp1) >= 0.25 * intraday_range
                  and requested_move_profile(side, low, high, stop, tp1, target)
                  and all(acceptable_fill(symbol, side, entry, stop, tp1, target) for entry in (low, high))):
                tp2 = target
                break
        if tp2 is None:
            continue
        score = (0.35 + 0.20 * sum(trend_votes) / len(trend_votes)
                 + 0.10 * min(relative / 2, 1) + 0.08 * has_overlap
                 + 0.10 * (1 - side * (reference - near) / intraday_range)
                 + 0.12 * min(min(trade_r(symbol, side, e, stop, tp2) for e in (low, high)) / 3, 1))
        factors = (f"Liquidity sweep + {'FVG/OB overlap' if has_overlap else label} retest "
                   "+ Fib 50–61.8% + trend confirmation. SL beyond nearby structure.")
        plan = (side, low, high, stop, tp1, tp2, score, relative, factors)
        if best is None or score > best[6]:
            best = plan
    if best is None:
        if not retest_zones:
            return reject("no_nearby_retest_zone")
        return reject("targets_or_costs" if fib_zones else "no_fib_overlap")
    return best


def rank_close(db, symbol, frame, end, context, stats=None, *, record=True):
    base, count = FORMATS[frame]
    if end % (BASE[base] * count):
        return
    if stats is not None:
        stats["frame_closes"] += 1
    bars = frame_history(db, symbol, frame, end, LOOKBACK)
    if not bars:
        if stats is not None:
            stats["missing_candles"] += 1
        return
    if context.at(symbol, end)[2]:
        if stats is not None:
            stats["event_block"] += 1
        return
    # Fully closed candles only. Any available daily context votes alongside
    # the intraday trend, with at least one 30m or 1h series required.
    contexts = {item: series for item in CONTEXT_FRAMES if item != frame
                if (series := frame_history(db, symbol, item, end, 6))}
    if frame in ("30m", "1h"):
        contexts[frame] = bars[-6:]
    plan = structure_plan(symbol, bars, contexts, stats)
    if plan is None:
        return
    if plan[6] < MIN_SCORE:
        if stats is not None:
            stats["score_below_threshold"] += 1
        return
    if stats is not None:
        stats["qualified"] += 1
    if record:
        db.execute("""INSERT OR IGNORE INTO mtf_intraday_candidate VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                   (end, symbol, frame, *plan))


def ingest(db, item, frames, context, stats=None):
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
                rank_close(db, symbol, frame, end, context, stats)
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


async def stream_market(db, market, symbols, frames, context, stats):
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
                        symbol, base, bar = item
                        counters = stats["gold" if symbol == "XAUUSDT" else "other_futures"]
                        counters[f"received_{base}"] += 1
                        ingest(db, item, frames, context, counters)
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
                    print(f"REST seed paused (HTTP {status}); trying public archives.", flush=True)
                    await archive_backfill(db, symbols, bases, cutoff)
                    return
                continue
            with db:
                for bar in bars:
                    save_bar(db,symbol,base,bar)


async def archive_backfill(db, symbols, bases, cutoff):
    today = datetime.fromtimestamp(cutoff / 1000, timezone.utc).date()
    days = [(today - timedelta(days=i)).isoformat() for i in (3, 2, 1)]
    months = tuple(monthly_periods(today, 2))
    month_days = [(today - timedelta(days=i)).isoformat() for i in range(today.day - 1, 0, -1)]
    pending = asyncio.Queue()
    for symbol in sorted(symbols, key=lambda name: (name not in VERIFY_SYMBOLS, name)):
        for base in bases:
            pending.put_nowait((symbol, base))

    async def seed():
        loaded = 0
        while not pending.empty():
            symbol, base = pending.get_nowait()
            # Fetch whole archive files without delaying the live WebSocket tasks.
            try:
                if base == "1d":
                    bars = await asyncio.to_thread(archived_candles, symbol, months, "monthly", base)
                    bars += await asyncio.to_thread(archived_candles, symbol, month_days, "daily", base)
                else:
                    dates = days[-1:] if base == "1m" else days
                    bars = await asyncio.to_thread(archived_candles, symbol, dates, "daily", base)
            except (OSError, ValueError, KeyError, zipfile.BadZipFile):
                continue
            with db:
                for bar in bars:
                    if bar.timestamp + BASE[base] <= cutoff and bar.timestamp % BASE[base] == 0:
                        loaded += save_bar(db, symbol, base, bar)
        return loaded

    totals = await asyncio.gather(*(seed() for _ in range(6)))
    print(f"Public archive seed added {sum(totals)} closed candles.", flush=True)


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
    print(f"5m–1D intraday paper alerts enabled: 5–10% TP, 2–3% stop; up to {DAILY_LIMIT} per Pakistan day.", flush=True)
    while True:
        now = time.time_ns() // 1_000_000
        select_alert(db, now)
        slot = (now + PKT_OFFSET) // ALERT_WINDOW
        queued = db.execute("""SELECT o.id,o.body,s.side,a.low,a.high,s.stop,a.tp1,a.tp2
                               FROM mtf_alert a JOIN mtf_outbox o ON o.id='intraday:' || a.slot
                               JOIN mtf_signal s USING(symbol,frame,closed) WHERE a.slot=? AND o.sent=0
                               AND a.expires > ?""", (slot, now + MINUTE)).fetchone()
        if queued and requested_move_profile(*queued[2:]):
            key, message = queued[:2]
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


async def report_scan(db, stats):
    while True:
        await asyncio.sleep(65)
        now = time.time_ns() // 1_000_000
        slot = (now + PKT_OFFSET) // ALERT_WINDOW
        reserved = db.execute("SELECT 1 FROM mtf_alert WHERE slot=?", (slot,)).fetchone()
        print(json.dumps({"scan_diagnostics": True, "slot_reserved": bool(reserved),
                          "gold": dict(stats["gold"]), "other_futures": dict(stats["other_futures"])}), flush=True)
        for counters in stats.values():
            counters.clear()


def audit_last_close(db, symbols, frames, context):
    now = time.time_ns() // 1_000_000 - RANK_DELAY
    for frame in (f for f in ("5m", "30m") if f in frames):
        base, count = FORMATS[frame]
        duration = BASE[base] * count
        end = now // duration * duration
        gold, others = Counter(), Counter()
        for symbol in symbols:
            rank_close(db, symbol, frame, end, context,
                       gold if symbol == "XAUUSDT" else others, record=False)
        print(json.dumps({"closed_candle_audit": frame, "closed_pkt": pkt(end),
                          "gold": dict(gold), "other_futures": dict(others)}), flush=True)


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
            audit_last_close(db, symbols, args.frames, context)
            print(json.dumps({"available_symbols":len(symbols),"feed_errors":errors,
                              "timeframes":list(args.frames),"spot_gold_included":False}),flush=True)
            stats = {"gold": Counter(), "other_futures": Counter()}
            try:
                async with asyncio.timeout(6 * 3600):
                    async with asyncio.TaskGroup() as tasks:
                        tasks.create_task(report_scan(db, stats))
                        for market, names in markets.items():
                            for start in range(0,len(names),32):
                                tasks.create_task(stream_market(db,market,names[start:start+32],args.frames,context,stats))
                        if args.rest_seed:
                            tasks.create_task(backfill(db,symbols,args.frames))
                        tasks.create_task(deliver(db,args.db,token,pair))
            except TimeoutError:
                # Refresh contract listings without discarding the state or outbox.
                continue


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db",default="multiframe_paper.sqlite")
    parser.add_argument("--frames",nargs="+",choices=SCAN_FRAMES,default=SCAN_FRAMES)
    parser.add_argument("--rest-seed",action="store_true")
    parser.add_argument("--check",action="store_true")
    try:
        asyncio.run(run(parser.parse_args()))
    except (OSError,ValueError,RuntimeError) as error:
        parser.exit(1,f"Multi-timeframe worker: {error}\n")


if __name__ == "__main__":
    main()
