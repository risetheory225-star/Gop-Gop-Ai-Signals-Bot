"""Rank paper setups by estimated net R and test rolling chronological windows."""

import argparse
import csv
import json
import math
import statistics
from bisect import bisect_left, bisect_right
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from crypto_scanner import (
    Candle, HOUR, HOLD, Setup, coin_m_symbol, contiguous, metrics, read_candles, simulate, valid_symbol,
)
from strategy_scanner import (
    DAILY_CAP, FEATURE_NAMES, WARMUP, Candidate, ContextBook, find_candidate, intraday_session_day,
    pakistan_day,
)

DAY = 24 * HOUR
THRESHOLDS = (0.0, 0.05, 0.10, 0.20, 0.35)
MIN_CALIBRATION_TRADES = 20
SWING_LOOKBACK = 288
SWING_HOLD = 96
AUDIT_MIN_RELATIVE_VOLUME = 1.4
RELATIVE_VOLUME_INDEX = FEATURE_NAMES.index("relative_volume")


@dataclass(frozen=True)
class Funding:
    times: tuple[int, ...]
    rates: tuple[float, ...]

    @classmethod
    def load(cls, path):
        with path.open(encoding="utf-8-sig", newline="") as file:
            data = {}
            for row in csv.reader(file):
                if row and row[0].strip().isdigit():
                    rate = float(row[1])
                    if not math.isfinite(rate):
                        raise ValueError(f"non-finite funding rate in {path.name}")
                    data[int(row[0])] = rate
        times = tuple(sorted(data))
        if not times:
            raise ValueError(f"no funding records in {path.name}")
        return cls(times, tuple(data[time] for time in times))

    def latest_before(self, stamp):
        index = bisect_left(self.times, stamp) - 1
        if index >= 0 and stamp - self.times[index] <= 12 * HOUR:
            return self.rates[index]
        return None

    def settlements(self, entry, exit_open):
        start = bisect_right(self.times, entry)
        stop = bisect_right(self.times, exit_open)
        return zip(self.times[start:stop], self.rates[start:stop])


@dataclass(frozen=True)
class Observation:
    candidate: Candidate
    features: tuple[float, ...]
    exit_at: int | None
    net: float | None
    stress_net: float | None


def setup_at(symbol, bars, index, context):
    smc = find_candidate(symbol, bars, index, context)
    history = bars[index - WARMUP:index]
    current = bars[index]
    if not contiguous([*history, current]):
        return None
    atr = statistics.fmean(
        max(bar.high - bar.low, abs(bar.high - prev.close), abs(bar.low - prev.close))
        for prev, bar in zip(history[-15:-1], history[-14:])
    )
    if atr <= 0 or current.close <= 0:
        return None
    fast = statistics.fmean(bar.close for bar in history[-12:])
    slow = statistics.fmean(bar.close for bar in history[-48:])
    side = 1 if fast > slow else -1
    resistance = max(bar.high for bar in history[-20:])
    support = min(bar.low for bar in history[-20:])
    outside_range = current.close > resistance if side == 1 else current.close < support
    body = side * (current.close - current.open)
    volume = statistics.fmean(bar.volume for bar in history[-24:])
    volume_ratio = current.volume / volume if volume > 0 else 0
    trend = min(1.0, abs(fast - slow) / (2 * atr))
    breakout = outside_range and body >= 0.70 * atr and trend >= 0.25 and volume_ratio >= 1.2
    if not breakout:
        return (smc, 0.0) if smc is not None else None
    time = current.timestamp + HOUR
    fundamental, positioning, event = context.at(symbol, time)
    if event:
        return None
    if smc is not None:
        return smc, 1.0
    stop = current.close - side * 1.25 * atr
    feature = (
        trend, 0.0, 0.0, 0.0, 0.0, min(1.0, body / atr), min(1.0, volume_ratio / 2),
        0.0 if fundamental is None else (1 + side * fundamental) / 2,
        0.0 if positioning is None else (1 + side * positioning) / 2,
        float(fundamental is not None), float(positioning is not None),
    )
    return Candidate(symbol, time, index, side, current.close, stop,
                     0.45 + 0.20 * trend + 0.10 * feature[6], feature, ("volume_breakout",)), 1.0


def swing_at(symbol, bars, index, context, rolling=False):
    current = bars[index]
    stamp = current.timestamp + HOUR
    if not rolling and stamp % DAY:
        return None
    history = bars[index - SWING_LOOKBACK + 1:index + 1]
    if not contiguous(history):
        return None
    days = []
    for i in range(0, SWING_LOOKBACK, 24):
        day = history[i:i + 24]
        days.append(Candle(day[0].timestamp, day[0].open, max(b.high for b in day),
                           min(b.low for b in day), day[-1].close,
                           sum(b.volume for b in day)))
    return swing_daily(symbol, days, index, context, require_utc_close=not rolling)


def swing_daily(symbol, days, index, context, require_utc_close=True, period=DAY):
    if len(days) != SWING_LOOKBACK // 24 or any(
        end.timestamp - start.timestamp != period for start, end in zip(days, days[1:])
    ):
        return None
    current = days[-1]
    stamp = current.timestamp + period
    if require_utc_close and stamp % period:
        return None
    atr = statistics.fmean(
        max(day.high, previous.close) - min(day.low, previous.close)
        for previous, day in zip(days[:-2], days[1:-1])
    )
    if atr <= 0 or current.close <= 0:
        return None
    fast = statistics.fmean(day.close for day in days[-4:-1])
    slow = statistics.fmean(day.close for day in days[:-1])
    if abs(fast - slow) < 0.20 * atr:
        return None
    side = 1 if fast > slow else -1
    prior = days[-6:-1]
    boundary = max(b.high for b in prior) if side == 1 else min(b.low for b in prior)
    if side * (current.close - boundary) <= 0:
        return None
    average_volume = statistics.fmean(day.volume for day in days[:-1])
    relative = current.volume / average_volume if average_volume else 0
    if relative < 1:
        return None
    fundamental, positioning, risk_event = context.at(symbol, stamp)
    if risk_event:
        return None
    trend = min(1.0, abs(fast - slow) / (2 * atr))
    movement = min(1.0, side * (current.close - boundary) / atr)
    features = (
        trend, 0.0, 0.0, 0.0, 0.0, movement, min(1.0, relative / 2),
        0.0 if fundamental is None else (1 + side * fundamental) / 2,
        0.0 if positioning is None else (1 + side * positioning) / 2,
        float(fundamental is not None), float(positioning is not None),
    )
    stop = current.close - 2 * side * atr
    rule_score = 0.52 + 0.20 * trend + 0.10 * features[6]
    return Candidate(symbol, stamp, index, side, current.close, stop, rule_score,
                     features, ("daily_trend_breakout",)), 1.0


def funding_cost(bars, candidate, exit_idx, funding, entry_delay=0):
    entry_idx = candidate.index + 1 + entry_delay
    entry = bars[entry_idx]
    risk = candidate.side * (entry.open - candidate.stop)
    cost = 0.0
    for stamp, rate in funding.settlements(entry.timestamp, bars[exit_idx].timestamp):
        offset = (stamp - entry.timestamp) // HOUR
        reference_price = bars[entry_idx + offset].open
        if coin_m_symbol(candidate.symbol):
            inverse_risk = abs(1 / entry.open - 1 / candidate.stop)
            cost += candidate.side * rate / (reference_price * inverse_risk)
        else:
            cost += candidate.side * rate * reference_price / risk
    return cost


def observations(data, rates, context, friction, stress, variant, hold, entry_delay, intraday=False,
                 rolling_swing=False):
    def setup_detector(symbol, bars, index):
        if variant == "swing":
            return swing_at(symbol, bars, index, context, rolling=intraday or rolling_swing)
        return setup_at(symbol, bars, index, context)
    warmup = SWING_LOOKBACK if variant == "swing" else WARMUP
    rows = []
    for symbol, bars in data.items():
        funding = rates.get(symbol)
        inverse = coin_m_symbol(symbol)
        for index in range(warmup, len(bars) - hold - entry_delay):
            if intraday and intraday_session_day(bars[index].timestamp + HOUR) is None:
                continue
            selected = setup_detector(symbol, bars, index)
            if selected is None:
                continue
            candidate, breakout = selected
            rate = funding.latest_before(candidate.at) if funding else None
            funding_feature = (max(-1.0, min(1.0, candidate.side * rate / 0.0005))
                               if rate is not None else 0.0)
            features = (
                *candidate.features, breakout, funding_feature,
                float(rate is not None), candidate.rule_score,
            )
            setup = Setup(candidate.side, candidate.stop, candidate.features)
            simulated = simulate(bars, index, setup, friction, hold=hold, entry_delay=entry_delay,
                                 inverse=inverse)
            stressed = simulate(bars, index, setup, stress, hold=hold, entry_delay=entry_delay,
                                inverse=inverse)
            if simulated is None or stressed is None:
                rows.append(Observation(candidate, features, None, None, None))
                continue
            exit_idx, net = simulated
            cost = funding_cost(bars, candidate, exit_idx, funding, entry_delay) if funding else 0.0
            rows.append(Observation(candidate, features, bars[exit_idx].timestamp + HOUR,
                                    net - cost, stressed[1] - cost))
    return sorted(rows, key=lambda row: (row.candidate.at, row.candidate.symbol))


def dot(a, b):
    return sum(x * y for x, y in zip(a, b))


def ridge(training, penalty=0.06):
    if len(training) < 100:
        return None
    size = len(training[0].features) + 1
    matrix = [[0.0] * (size + 1) for _ in range(size)]
    for row in training:
        inputs = (1.0, *row.features)
        target = max(-3.0, min(3.0, row.net))
        for i, x in enumerate(inputs):
            for j in range(i + 1):
                matrix[i][j] += x * inputs[j]
            matrix[i][-1] += x * target
    for i in range(size):
        for j in range(i):
            matrix[j][i] = matrix[i][j]
        if i:
            matrix[i][i] += penalty * len(training)
    for column in range(size):
        pivot = max(range(column, size), key=lambda i: abs(matrix[i][column]))
        matrix[column], matrix[pivot] = matrix[pivot], matrix[column]
        base = matrix[column][column]
        if abs(base) < 1e-12:
            return None
        matrix[column] = [value / base for value in matrix[column]]
        for i in range(size):
            if i != column:
                factor = matrix[i][column]
                matrix[i] = [a - factor * b for a, b in zip(matrix[i], matrix[column])]
    return [row[-1] for row in matrix]


def replay(rows, estimate, cutoff, session_key=pakistan_day, daily_cap=DAILY_CAP):
    by_time = defaultdict(list)
    for row in rows:
        predicted = estimate(row)
        if predicted >= cutoff:
            by_time[row.candidate.at].append((predicted, row))
    daily = defaultdict(int)
    selected = defaultdict(set)
    active = {}
    fills = []
    for time, ranked in sorted(by_time.items()):
        day = session_key(time)
        same_close = set()
        for _, row in sorted(ranked, key=lambda item: (-item[0], item[1].candidate.symbol)):
            symbol = row.candidate.symbol
            if daily_cap is not None and daily[day] >= daily_cap:
                break
            if (symbol in same_close or time < active.get(symbol, 0)
                    or (daily_cap is not None and symbol in selected[day])):
                continue
            same_close.add(symbol)
            selected[day].add(symbol)
            daily[day] += 1
            if row.exit_at is not None:
                active[symbol] = row.exit_at
                fills.append(row)
    return fills, list(daily.values())


def report(fills, daily, stress=False):
    ordered = sorted(fills, key=lambda row: row.exit_at)
    outcome = metrics([(None, row.stress_net if stress else row.net) for row in ordered])
    outcome["signals"] = sum(daily)
    outcome["days_with_signals"] = sum(count > 0 for count in daily)
    outcome["max_signals_per_day"] = max(daily, default=0)
    outcome["average_net_r"] = round(outcome["net_r"] / len(fills), 3) if fills else None
    return outcome


def select_threshold(validation, estimate, session_key=pakistan_day, daily_cap=DAILY_CAP):
    choices = []
    for cutoff in THRESHOLDS:
        fills, _ = replay(validation, estimate, cutoff, session_key, daily_cap)
        normal = sum(row.net for row in fills)
        stress = sum(row.stress_net for row in fills)
        if len(fills) >= MIN_CALIBRATION_TRADES and normal > 0 and stress > 0:
            choices.append((stress / math.sqrt(len(fills)), cutoff))
    return max(choices)[1] if choices else None


def evaluate(data, rates, context, friction, stress, variant, entry_delay=0, intraday=False,
             volume_check=False, daily_cap=DAILY_CAP, rolling_swing=False):
    hold = SWING_HOLD if variant == "swing" else HOLD
    buffer = (hold + entry_delay) * HOUR
    rows = observations(data, rates, context, friction, stress, variant, hold, entry_delay,
                        intraday, rolling_swing)
    session_key = intraday_session_day if intraday else pakistan_day
    start = max(bars[0].timestamp for bars in data.values())
    end = min(bars[-1].timestamp for bars in data.values()) + HOUR
    test = start + (365 + 60) * DAY
    if end - test < 30 * DAY:
        raise ValueError("need at least 455 days of shared market history")
    baseline_fills, model_fills, baseline_daily, model_daily, folds = [], [], [], [], []
    volume_fills, volume_daily = [], []
    while end - test >= 30 * DAY:
        stop = min(test + 60 * DAY, end)
        validation_start = test - 60 * DAY
        training_start = validation_start - 365 * DAY
        training = [
            row for row in rows if training_start <= row.candidate.at < validation_start
            and row.exit_at is not None and row.exit_at < validation_start
        ]
        validation = [row for row in rows if validation_start <= row.candidate.at < test - buffer]
        evaluation = [row for row in rows if test <= row.candidate.at < stop - buffer]
        weights = ridge(training)
        cutoff = None
        fold_ai_fills, fold_ai_days = [], []
        if weights is not None:
            def estimate(row):
                return dot(weights, (1.0, *row.features))

            cutoff = select_threshold(validation, estimate, session_key, daily_cap)
            if cutoff is not None:
                fold_ai_fills, fold_ai_days = replay(evaluation, estimate, cutoff, session_key, daily_cap)
                model_fills.extend(fold_ai_fills)
                model_daily.extend(fold_ai_days)
        fills, daily = replay(evaluation, lambda row: row.candidate.rule_score, 0.60, session_key, daily_cap)
        baseline_fills.extend(fills)
        baseline_daily.extend(daily)
        fold = {
            "test_start_utc": utc(test), "test_end_utc": utc(stop),
            "training_rows": len(training), "calibration_candidates": len(validation),
            "ai_minimum_expected_r": cutoff,
            "rules_outcome": report(fills, daily),
            "ai_outcome": report(fold_ai_fills, fold_ai_days),
        }
        if volume_check:
            stronger_volume = [
                row for row in evaluation
                if row.candidate.features[RELATIVE_VOLUME_INDEX] >= AUDIT_MIN_RELATIVE_VOLUME / 2
            ]
            selected, volume_days = replay(stronger_volume, lambda row: row.candidate.rule_score,
                                           0.60, session_key, daily_cap)
            volume_fills.extend(selected)
            volume_daily.extend(volume_days)
            fold["stronger_volume_outcome"] = report(selected, volume_days)
        folds.append(fold)
        test = stop

    result = {
        "variant": variant,
        "maximum_hold_hours": hold,
        "entry_delay_hours": entry_delay,
        "coverage_utc": [utc(start), utc(end)],
        "symbols": sorted(data),
        "funding_symbols": sorted(rates),
        "funding_valuation": "archive rates at estimated hourly open notional",
        "fundamentals_supplied": bool(context.series),
        "cost_bps_per_side": round(friction * 10_000, 3),
        "stress_cost_bps_per_side": round(stress * 10_000, 3),
        "daily_zone": "Asia/Karachi",
        "daily_cap": daily_cap,
        "intraday_noon_to_midnight": intraday,
        "rolling_swing": variant == "swing" and (intraday or rolling_swing),
        "folds": folds,
        "rules": report(baseline_fills, baseline_daily),
        "rules_stress": report(baseline_fills, baseline_daily, stress=True),
        "ai": report(model_fills, model_daily),
        "ai_stress": report(model_fills, model_daily, stress=True),
    }
    if volume_check:
        result["stronger_volume"] = {
            "minimum_relative_volume": AUDIT_MIN_RELATIVE_VOLUME,
            "rules": report(volume_fills, volume_daily),
            "stress": report(volume_fills, volume_daily, stress=True),
        }
    return result


def utc(stamp):
    return datetime.fromtimestamp(stamp / 1000, timezone.utc).isoformat()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv-dir", type=Path, required=True)
    parser.add_argument("--funding-dir", type=Path)
    parser.add_argument("--symbols", nargs="+", default=["BTCUSDT", "ETHUSDT"])
    parser.add_argument("--context", type=Path)
    parser.add_argument("--years", type=int, choices=(2, 5), default=2)
    parser.add_argument("--cost-bps", type=float, default=8)
    parser.add_argument("--stress-bps", type=float, default=12)
    parser.add_argument("--variant", choices=("hourly", "swing"), default="hourly")
    parser.add_argument("--entry-delay-hours", type=int, choices=range(0, 25), default=0)
    parser.add_argument("--intraday", action="store_true", help="Use noon through midnight PKT close times")
    parser.add_argument("--rolling-swing", action="store_true",
                        help="Use rolling swing rules at every eligible hourly close")
    parser.add_argument("--volume-check", action="store_true",
                        help="Compare a preset 1.4x-volume filter on the same held-out windows")
    parser.add_argument("--uncapped", action="store_true",
                        help="Test all qualifying setups with one open position per symbol")
    args = parser.parse_args()
    if args.rolling_swing and args.variant != "swing":
        parser.error("--rolling-swing requires --variant swing")
    if not all(valid_symbol(symbol) for symbol in args.symbols):
        parser.error("invalid symbol")
    if not all(math.isfinite(n) and n >= 0 for n in (args.cost_bps, args.stress_bps)):
        parser.error("costs must be finite and nonnegative")
    if args.stress_bps < args.cost_bps:
        parser.error("stress cost must be at least the base cost")
    data = {}
    rates = {}
    try:
        for symbol in sorted(set(args.symbols)):
            with (args.csv_dir / f"{symbol}.csv").open(encoding="utf-8-sig", newline="") as file:
                bars = read_candles(csv.reader(file))
            if len(bars) <= WARMUP + HOLD:
                raise ValueError(f"insufficient candle data for {symbol}")
            cutoff = bars[-1].timestamp + HOUR - round(args.years * 365.25 * DAY)
            data[symbol] = [bar for bar in bars if bar.timestamp >= cutoff]
            if args.funding_dir:
                rates[symbol] = Funding.load(args.funding_dir / f"{symbol}.csv")
        if rates:
            for symbol, rate in rates.items():
                first, last = data[symbol][0].timestamp, data[symbol][-1].timestamp
                relevant = [stamp for stamp in rate.times if first - DAY <= stamp <= last + DAY]
                if (not relevant or relevant[0] > first + DAY or relevant[-1] < last - DAY
                        or any(b - a > DAY for a, b in zip(relevant, relevant[1:]))):
                    raise ValueError(f"incomplete funding history for {symbol}")
        result = evaluate(data, rates, ContextBook(args.context),
                          args.cost_bps / 10_000, args.stress_bps / 10_000,
                          args.variant, args.entry_delay_hours, args.intraday,
                          args.volume_check, None if args.uncapped else DAILY_CAP, args.rolling_swing)
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"Backtest: {error}\n")
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
