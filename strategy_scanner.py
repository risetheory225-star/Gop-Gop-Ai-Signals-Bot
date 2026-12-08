"""Historical, multi-factor futures research. Does not place orders."""

import argparse
import csv
import json
import math
import statistics
import zipfile
from bisect import bisect_right
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from crypto_scanner import (
    HOUR, HOLD, Setup, archive_symbols, archived_candles, contiguous, fit,
    metrics, monthly_periods, read_candles, score, simulate, valid_symbol,
)

WARMUP = 72
LOCAL_ZONE = ZoneInfo("Asia/Karachi")
RULE_THRESHOLD = 0.60
MODEL_THRESHOLD = 0.52
DAILY_CAP = 3
FEATURE_NAMES = (
    "trend", "liquidity_sweep", "order_block_retest", "fair_value_gap",
    "breaker_retest", "momentum", "relative_volume", "fundamental_bias",
    "positioning_bias", "fundamentals_present", "positioning_present",
)
RULE_WEIGHTS = (0.16, 0.18, 0.12, 0.13, 0.13, 0.10, 0.10, 0.04, 0.04, 0, 0)


@dataclass(frozen=True)
class Context:
    published_ms: int
    valid_until_ms: int
    fundamental_bias: float | None
    positioning_bias: float | None
    event_risk: bool


@dataclass(frozen=True)
class Candidate:
    symbol: str
    at: int
    index: int
    side: int
    close: float
    stop: float
    rule_score: float
    features: tuple[float, ...]
    factors: tuple[str, ...]


class ContextBook:
    def __init__(self, path=None):
        rows = defaultdict(list)
        if path:
            with open(path, encoding="utf-8-sig", newline="") as file:
                for row in csv.DictReader(file):
                    published = int(row["published_ms"])
                    expires = int(row["valid_until_ms"])
                    if expires < published:
                        raise ValueError("context expiry precedes publication")
                    if row["event_risk"] not in {"0", "1"}:
                        raise ValueError("event_risk must be 0 or 1")
                    rows[row["symbol"]].append(Context(
                        published, expires, read_bias(row["fundamental_bias"]),
                        read_bias(row["positioning_bias"]), row["event_risk"] == "1",
                    ))
        self.series = {}
        for symbol, items in rows.items():
            ordered = sorted(items, key=lambda item: item.published_ms)
            dates = [item.published_ms for item in ordered]
            if len(set(dates)) != len(dates):
                raise ValueError(f"{symbol}: duplicate context publication timestamp")
            self.series[symbol] = (dates, ordered)

    def at(self, symbol, timestamp):
        current = []
        for key in ("MARKET", symbol):
            dates, items = self.series.get(key, ([], []))
            index = bisect_right(dates, timestamp) - 1
            if index >= 0 and timestamp <= items[index].valid_until_ms:
                current.append(items[index])
        fundamental = [item.fundamental_bias for item in current if item.fundamental_bias is not None]
        positioning = [item.positioning_bias for item in current if item.positioning_bias is not None]
        return (
            statistics.fmean(fundamental) if fundamental else None,
            statistics.fmean(positioning) if positioning else None,
            any(item.event_risk for item in current),
        )


def read_bias(value):
    if value == "":
        return None
    bias = float(value)
    if not math.isfinite(bias) or not -1 <= bias <= 1:
        raise ValueError("context bias must be between -1 and 1")
    return bias


def bias_feature(value, side):
    return 0.0 if value is None else (1 + side * value) / 2


def order_blocks(history, current, atr, side):
    """Find closed candle displacement zones and invalidated opposing zones."""
    aligned = False
    breaker = False
    for index in range(len(history) - 2, len(history) - 25, -1):
        origin, impulse = history[index:index + 2]
        preceding = history[index - 4:index]
        origin_body = origin.close - origin.open
        impulse_body = impulse.close - impulse.open
        if (
            origin_body < 0 < impulse_body and impulse_body >= 0.7 * atr
            and impulse.close > max(bar.high for bar in preceding)
        ):
            direction = 1
        elif (
            impulse_body < 0 < origin_body and -impulse_body >= 0.7 * atr
            and impulse.close < min(bar.low for bar in preceding)
        ):
            direction = -1
        else:
            continue
        subsequent = history[index + 2:]
        if side == 1:
            aligned |= (direction == 1 and current.low <= origin.high < current.close
                        and all(bar.close >= origin.low for bar in subsequent))
            breaker |= (direction == -1 and current.low <= origin.high < current.close
                         and any(bar.close > origin.high for bar in subsequent)
                         and subsequent[-1].close > origin.high)
        else:
            aligned |= (direction == -1 and current.high >= origin.low > current.close
                        and all(bar.close <= origin.high for bar in subsequent))
            breaker |= (direction == 1 and current.high >= origin.low > current.close
                         and any(bar.close < origin.low for bar in subsequent)
                         and subsequent[-1].close < origin.low)
        if aligned and breaker:
            break
    return float(aligned), float(breaker)


def gap_feature(history, current, atr, side):
    chain = [*history[-9:], current]
    for index in range(len(chain) - 1, 1, -1):
        old, new = chain[index - 2], chain[index]
        if side == 1 and new.low - old.high >= 0.10 * atr:
            if index == len(chain) - 1:
                return 0.7
            if (current.low <= new.low < current.close
                    and all(bar.low > old.high for bar in chain[index + 1:])):
                return 1.0
        if side == -1 and old.low - new.high >= 0.10 * atr:
            if index == len(chain) - 1:
                return 0.7
            if (current.high >= new.high > current.close
                    and all(bar.high < old.low for bar in chain[index + 1:])):
                return 1.0
    return 0.0


def find_candidate(symbol, bars, index, context):
    history = bars[index - WARMUP:index]
    current = bars[index]
    if not contiguous([*history, current]):
        return None
    fast = statistics.fmean(bar.close for bar in history[-12:])
    slow = statistics.fmean(bar.close for bar in history[-48:])
    ranges = [
        max(bar.high - bar.low, abs(bar.high - previous.close), abs(bar.low - previous.close))
        for previous, bar in zip(history[-15:-1], history[-14:])
    ]
    atr = statistics.fmean(ranges)
    if atr <= 0 or current.close <= 0 or abs(fast - slow) < 0.10 * atr:
        return None

    side = 1 if fast > slow else -1
    support = min(bar.low for bar in history[-12:])
    resistance = max(bar.high for bar in history[-12:])
    sweep = (current.low < support < current.close if side == 1
             else current.high > resistance > current.close)
    order_block, breaker = order_blocks(history, current, atr, side)
    gap = gap_feature(history, current, atr, side)
    if not any((sweep, order_block, breaker, gap)):
        return None

    timestamp = current.timestamp + HOUR
    fundamental, positioning, event = context.at(symbol, timestamp)
    if event:
        return None
    volume = statistics.fmean(bar.volume for bar in history[-24:])
    momentum = min(1.0, max(0.0, side * (current.close - current.open) / atr))
    trend = min(1.0, abs(fast - slow) / (2 * atr))
    relative_volume = min(1.0, current.volume / (2 * volume)) if volume > 0 else 0.0
    features = (
        trend, float(sweep), order_block, gap, breaker, momentum, relative_volume,
        bias_feature(fundamental, side), bias_feature(positioning, side),
        float(fundamental is not None), float(positioning is not None),
    )
    stop = current.low - 0.15 * atr if side == 1 else current.high + 0.15 * atr
    risk = side * (current.close - stop)
    if not 0.35 * atr <= risk <= 3 * atr:
        return None
    factors = tuple(name for name, value in zip(FEATURE_NAMES[:7], features[:7]) if value >= 0.6)
    return Candidate(symbol, timestamp, index, side, current.close, stop,
                     sum(weight * value for weight, value in zip(RULE_WEIGHTS, features)),
                     features, factors)


def pakistan_day(timestamp):
    return datetime.fromtimestamp(timestamp / 1000, LOCAL_ZONE).date()


def intraday_session_day(timestamp):
    """Attribute noon through the following midnight close to one PKT session."""
    local = datetime.fromtimestamp(timestamp / 1000, LOCAL_ZONE)
    if local.hour >= 12:
        return local.date()
    if local.hour == 0 and local.minute == local.second == local.microsecond == 0:
        return (local - timedelta(days=1)).date()
    return None


def rank_candidates(candidates, model=None):
    eligible = []
    for candidate in candidates:
        if candidate.rule_score < RULE_THRESHOLD:
            continue
        probability = score(model, candidate.features) if model is not None else None
        if probability is None or probability >= MODEL_THRESHOLD:
            eligible.append((candidate, probability))
    return sorted(eligible, key=lambda item: (
        -(item[1] if item[1] is not None else item[0].rule_score),
        -item[0].rule_score, item[0].symbol,
    ))


def learning_set(data, candidates, before, friction):
    training = []
    for candidate in candidates:
        bars = data[candidate.symbol]
        end = candidate.index + HOLD
        if end >= len(bars) or bars[end].timestamp + HOUR >= before:
            continue
        setup = Setup(candidate.side, candidate.stop, candidate.features)
        outcome = simulate(bars, candidate.index, setup, friction)
        if outcome is not None:
            training.append((setup, outcome[1]))
    return training


def train_ranker(training):
    """Binary logistic model fit only on trades whose evaluation already ended."""
    positives = sum(outcome > 0 for _, outcome in training)
    if len(training) < 60 or min(positives, len(training) - positives) < 10:
        return None
    weights = [0.0] * (len(FEATURE_NAMES) + 1)
    for _ in range(100):
        gradients = [0.0] * len(weights)
        for setup, net in training:
            error = score(weights, setup.features) - (net > 0)
            for index, value in enumerate((1.0, *setup.features)):
                gradients[index] += error * value
        for index, gradient in enumerate(gradients):
            weights[index] -= 0.35 * (gradient / len(training) + (0.03 * weights[index] if index else 0))
    return weights


def replay(data, candidates, friction, model=None):
    by_time = defaultdict(list)
    for candidate in candidates:
        by_time[candidate.at].append(candidate)

    active_until = {}
    daily = defaultdict(set)
    realized = []
    for timestamp in sorted(by_time):
        day = pakistan_day(timestamp)
        for candidate, _ in rank_candidates(by_time[timestamp], model):
            if len(daily[day]) == DAILY_CAP:
                break
            if candidate.symbol in daily[day] or timestamp < active_until.get(candidate.symbol, 0):
                continue
            daily[day].add(candidate.symbol)
            setup = Setup(candidate.side, candidate.stop, candidate.features)
            bars = data[candidate.symbol]
            outcome = simulate(bars, candidate.index, setup, friction)
            if outcome is not None:
                exit_index, net = outcome
                exit_time = bars[exit_index].timestamp + HOUR
                active_until[candidate.symbol] = exit_time
                realized.append((exit_time, setup, net))
    ordered = sorted(realized, key=lambda row: row[0])
    report = metrics([(setup, net) for _, setup, net in ordered])
    report["signals"] = sum(map(len, daily.values()))
    report["days_with_signals"] = len(daily)
    report["max_signals_in_one_day"] = max(map(len, daily.values()), default=0)
    return report


def evaluate(data, context, friction):
    bounds = [bar.timestamp for bars in data.values() for bar in (bars[0], bars[-1])]
    earliest, latest = min(bounds), max(bounds) + HOUR
    if latest - earliest < 90 * 24 * HOUR:
        raise ValueError("research backtest needs at least 90 days of candles")
    cutoff = earliest + int(0.70 * (latest - earliest) / HOUR) * HOUR
    candidates = []
    for symbol, bars in data.items():
        candidates.extend(candidate for index in range(WARMUP, len(bars) - HOLD)
                          if (candidate := find_candidate(symbol, bars, index, context)) is not None)
    training = learning_set(data, candidates, cutoff, friction)
    model = train_ranker(training)
    holdout = [candidate for candidate in candidates if candidate.at >= cutoff]
    iso = lambda stamp: datetime.fromtimestamp(stamp / 1000, timezone.utc).isoformat()
    return {
        "coverage": {symbol: {"first_open_utc": iso(bars[0].timestamp),
                              "last_open_utc": iso(bars[-1].timestamp),
                              "candles": len(bars)} for symbol, bars in data.items()},
        "holdout_from_utc": iso(cutoff),
        "cost_bps_per_side": round(friction * 10000, 6),
        "actual_funding_included": False,
        "training_examples": len(training),
        "daily_zone": LOCAL_ZONE.key,
        "rules_holdout": replay(data, holdout, friction),
        "model_holdout": replay(data, holdout, friction, model) if model else None,
    }


def archive_ranking(data, context):
    latest = max(bars[-1].timestamp for bars in data.values())
    candidates = [
        candidate for symbol, bars in data.items()
        if len(bars) > WARMUP and bars[-1].timestamp == latest
        and (candidate := find_candidate(symbol, bars, len(bars) - 1, context)) is not None
    ]
    selections = []
    for candidate, _ in rank_candidates(candidates)[:DAILY_CAP]:
        entry = candidate.close
        selections.append({
            **asdict(candidate),
            "side": "LONG" if candidate.side > 0 else "SHORT",
            "illustrative_target_2r": entry + 2 * (entry - candidate.stop),
        })
    return {
        "data": "historical archive",
        "as_of_utc": datetime.fromtimestamp((latest + HOUR) / 1000, timezone.utc).isoformat(),
        "symbols_with_data": len(data),
        "symbols_at_snapshot": sum(bars[-1].timestamp == latest for bars in data.values()),
        "candidates": selections,
    }


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog=(
            "Context CSV columns: symbol,published_ms,valid_until_ms,"
            "fundamental_bias,positioning_bias,event_risk. Times use UTC epoch "
            "milliseconds. Use MARKET for broad events, blank for unavailable "
            "bias, and 0 or 1 for event risk."
        ),
    )
    parser.add_argument("mode", choices=["rank", "backtest"])
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--symbols", nargs="+")
    group.add_argument("--all-archive", action="store_true")
    parser.add_argument("--years", type=int, choices=[2, 5, 10], default=2)
    parser.add_argument("--csv-dir", type=Path, help="Directory with SYMBOL.csv files")
    parser.add_argument("--context", type=Path, help="Publication-timestamped fundamentals and positioning CSV")
    parser.add_argument("--cost-bps", type=float, default=8.0)
    args = parser.parse_args()
    if not math.isfinite(args.cost_bps) or args.cost_bps < 0:
        parser.error("--cost-bps must be finite and nonnegative")
    if args.all_archive and args.mode == "backtest":
        parser.error("select a historical cohort with --symbols for a backtest")
    context = ContextBook(args.context)
    symbols = archive_symbols() if args.all_archive else sorted(set(args.symbols or ["BTCUSDT", "ETHUSDT"]))
    if not all(valid_symbol(symbol) for symbol in symbols):
        parser.error("invalid symbol")
    today = datetime.now(timezone.utc).date()

    def load(symbol):
        try:
            if args.csv_dir:
                with (args.csv_dir / f"{symbol}.csv").open(encoding="utf-8-sig", newline="") as file:
                    bars = read_candles(csv.reader(file))
                if args.mode == "backtest" and bars:
                    cutoff = bars[-1].timestamp - args.years * 365.25 * 24 * HOUR
                    bars = [bar for bar in bars if bar.timestamp >= cutoff]
            elif args.mode == "rank":
                days = [(today - timedelta(days=lag)).isoformat() for lag in range(1, 8)]
                bars = archived_candles(symbol, days, "daily")
            else:
                periods = list(monthly_periods(today, args.years * 12))
                periods = [period for period in periods if period >= "2019-09"]
                bars = archived_candles(symbol, periods, "monthly")
            if len(bars) <= WARMUP:
                return symbol, None, "insufficient candles"
            return symbol, bars, None
        except (OSError, KeyError, ValueError, zipfile.BadZipFile) as error:
            return symbol, None, str(error)

    with ThreadPoolExecutor(max_workers=min(6, len(symbols))) as workers:
        loaded = list(workers.map(load, symbols))
    data = {symbol: bars for symbol, bars, _ in loaded if bars is not None}
    errors = {symbol: error for symbol, _, error in loaded if error is not None}
    if not data:
        print(json.dumps({"errors": errors}, indent=2))
        return 1
    result = (evaluate(data, context, args.cost_bps / 10000) if args.mode == "backtest"
              else archive_ranking(data, context))
    result.update({"requested_symbols": len(symbols), "context_loaded": bool(args.context), "errors": errors})
    if args.mode == "backtest":
        result["requested_history_years"] = args.years
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return int(bool(errors) and not args.all_archive)


if __name__ == "__main__":
    raise SystemExit(main())
