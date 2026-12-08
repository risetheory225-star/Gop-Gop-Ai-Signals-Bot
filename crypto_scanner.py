"""Research scanner for Binance USD-M 1-hour candles and compatible CSVs."""

import argparse
import csv
import io
import json
import math
import re
import statistics
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

ARCHIVE = "https://data.binance.vision/data/futures/um"
HOUR = 3_600_000
LOOKBACK = 48
HOLD = 12


@dataclass(frozen=True)
class Candle:
    timestamp: int
    open: float
    high: float
    low: float
    close: float
    volume: float


@dataclass(frozen=True)
class Setup:
    side: int
    stop: float
    features: tuple[float, ...]


def read_candles(rows):
    candles = {}
    for row in rows:
        if not row or not row[0].strip().isdigit():
            continue
        stamp = int(row[0])
        candles[stamp] = Candle(stamp, *map(float, row[1:6]))
    return sorted(candles.values(), key=lambda candle: candle.timestamp)


def archived_candles(symbol, periods, frequency):
    result = {}
    for period in periods:
        filename = f"{symbol}-1h-{period}"
        url = f"{ARCHIVE}/{frequency}/klines/{symbol}/1h/{filename}.zip"
        try:
            with urllib.request.urlopen(url, timeout=20) as response:
                data = response.read()
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                with archive.open(f"{filename}.csv") as file:
                    rows = csv.reader(io.TextIOWrapper(file, encoding="utf-8-sig"))
                    for candle in read_candles(rows):
                        result[candle.timestamp] = candle
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise ValueError(f"{symbol} archive HTTP {error.code}") from None
    return sorted(result.values(), key=lambda candle: candle.timestamp)


def contiguous(bars):
    return all(b.timestamp - a.timestamp == HOUR for a, b in zip(bars, bars[1:]))


def detect_setup(bars, index):
    history = bars[index - LOOKBACK:index]
    current = bars[index]
    if not contiguous([*history, current]):
        return None
    support = min(bar.low for bar in history[-12:])
    resistance = max(bar.high for bar in history[-12:])
    recent_mean = statistics.fmean(bar.close for bar in history[-12:])
    slow_mean = statistics.fmean(bar.close for bar in history)
    atr = statistics.fmean(
        max(bar.high - bar.low, abs(bar.high - previous.close), abs(bar.low - previous.close))
        for previous, bar in zip(history[-15:-1], history[-14:])
    )
    if atr <= 0:
        return None

    if recent_mean > slow_mean and current.low < support < current.close:
        side, stop = 1, current.low - 0.10 * atr
    elif recent_mean < slow_mean and current.high > resistance > current.close:
        side, stop = -1, current.high + 0.10 * atr
    else:
        return None

    volume_mean = statistics.fmean(bar.volume for bar in history[-20:])
    reference = history[-2]
    gap = current.low > reference.high if side == 1 else current.high < reference.low
    features = (
        min(abs(recent_mean - slow_mean) / atr, 5) / 5,
        min(current.volume / volume_mean, 4) / 4 if volume_mean > 0 else 0.0,
        min(abs(current.close - stop) / atr, 5) / 5,
        float(gap),
    )
    return Setup(side, stop, features)


def simulate(bars, index, setup, friction):
    future = bars[index + 1:index + HOLD + 1]
    if len(future) < HOLD or not contiguous([bars[index], *future]):
        return None
    entry = future[0].open
    risk = setup.side * (entry - setup.stop)
    if risk <= 0 or entry <= 0:
        return None

    target = entry + setup.side * 2 * risk
    for end, candle in enumerate(future, start=index + 1):
        if setup.side == 1:
            hit_stop, hit_target = candle.low <= setup.stop, candle.high >= target
            stop_exit = min(setup.stop, candle.open)
        else:
            hit_stop, hit_target = candle.high >= setup.stop, candle.low <= target
            stop_exit = max(setup.stop, candle.open)
        if hit_stop or hit_target:
            exit_price = stop_exit if hit_stop else target
            break
    else:
        exit_price = future[-1].close
    net = (setup.side * (exit_price - entry) - friction * (entry + exit_price)) / risk
    return end, net


def score(weights, features):
    z = sum(weight * value for weight, value in zip(weights, (1.0, *features)))
    return 1 / (1 + math.exp(-max(-40, min(40, z))))


def fit(samples):
    positives = sum(outcome > 0 for _, outcome in samples)
    if len(samples) < 30 or positives < 5 or len(samples) - positives < 5:
        return None
    weights = [0.0] * 5
    for _ in range(120):
        gradients = [0.0] * 5
        for setup, net in samples:
            error = score(weights, setup.features) - (net > 0)
            for index, feature in enumerate((1.0, *setup.features)):
                gradients[index] += error * feature
        for index, gradient in enumerate(gradients):
            penalty = 0.03 * weights[index] if index else 0
            weights[index] -= 0.35 * (gradient / len(samples) + penalty)
    return weights


def trades(bars, start, stop, friction, weights=None):
    next_index = start
    for index in range(start, stop - HOLD):
        if index < next_index:
            continue
        setup = detect_setup(bars, index)
        if setup is None or (weights is not None and score(weights, setup.features) < 0.55):
            continue
        result = simulate(bars, index, setup, friction)
        if result is not None:
            exit_index, net = result
            next_index = exit_index + 1
            yield setup, net


def metrics(samples):
    equity = peak = drawdown = 0.0
    for _, net in samples:
        equity += net
        peak = max(peak, equity)
        drawdown = max(drawdown, peak - equity)
    return {
        "trades": len(samples),
        "profitable_pct": round(100 * sum(net > 0 for _, net in samples) / len(samples), 2)
        if samples else None,
        "net_r": round(equity, 3),
        "max_drawdown_r": round(drawdown, 3),
    }


def backtest(bars, friction):
    split = int(len(bars) * 0.70)
    if split <= LOOKBACK + HOLD or len(bars) - split <= HOLD:
        raise ValueError("not enough candles for chronological training and evaluation")
    training = list(trades(bars, LOOKBACK, split, friction))
    weights = fit(training)
    baseline = list(trades(bars, split, len(bars), friction))
    model = list(trades(bars, split, len(bars), friction, weights)) if weights else None
    return {
        "training_trades": len(training),
        "holdout_candles": len(bars) - split,
        "cost_bps_per_side": friction * 10_000,
        "funding_included": False,
        "rules_holdout": metrics(baseline),
        "model_holdout": metrics(model) if model is not None else None,
    }


def monthly_periods(today, count):
    month = today.replace(day=1)
    for _ in range(count):
        month = (month - timedelta(days=1)).replace(day=1)
        yield month.strftime("%Y-%m")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["scan", "backtest"])
    parser.add_argument("--symbols", nargs="+", default=["BTCUSDT", "ETHUSDT"])
    parser.add_argument("--months", type=int, default=6)
    parser.add_argument("--cost-bps", type=float, default=8.0, help="Assumed cost per side")
    parser.add_argument("--csv", help="Optional local single-symbol OHLCV CSV with UTC epoch milliseconds")
    args = parser.parse_args()
    if not 1 <= args.months <= 24 or not math.isfinite(args.cost_bps) or args.cost_bps < 0:
        parser.error("use 1–24 months and a finite nonnegative cost")
    if args.csv and len(args.symbols) != 1:
        parser.error("--csv requires exactly one symbol")
    if not all(re.fullmatch("[A-Z0-9_]{2,24}", symbol) for symbol in args.symbols):
        parser.error("symbols must use uppercase letters, digits, or underscores")
    today = datetime.now(timezone.utc).date()
    reports = {}
    failures = 0
    for symbol in dict.fromkeys(args.symbols):
        try:
            if args.csv:
                with open(args.csv, encoding="utf-8-sig", newline="") as file:
                    bars = read_candles(csv.reader(file))
            elif args.mode == "backtest":
                bars = archived_candles(symbol, monthly_periods(today, args.months), "monthly")
            else:
                days = ((today - timedelta(days=lag)).isoformat() for lag in range(1, 7))
                bars = archived_candles(symbol, days, "daily")

            if args.mode == "backtest":
                reports[symbol] = backtest(bars, args.cost_bps / 10_000)
            else:
                if len(bars) <= LOOKBACK:
                    raise ValueError("archive needs at least 49 hourly candles")
                setup = detect_setup(bars, len(bars) - 1)
                candle = bars[-1]
                reports[symbol] = {
                    "data": "historical",
                    "candle_open_utc": datetime.fromtimestamp(
                        candle.timestamp / 1000, timezone.utc
                    ).isoformat(),
                    "close": candle.close,
                    "setup": "NO SETUP" if setup is None else ("LONG" if setup.side == 1 else "SHORT"),
                    "rule": "trend-aligned liquidity sweep",
                    "invalidation": None if setup is None else setup.stop,
                }
        except (OSError, ValueError, KeyError, zipfile.BadZipFile) as error:
            failures += 1
            reports[symbol] = {"error": str(error)}
    print(json.dumps(reports, indent=2))
    return int(failures > 0)


if __name__ == "__main__":
    raise SystemExit(main())
