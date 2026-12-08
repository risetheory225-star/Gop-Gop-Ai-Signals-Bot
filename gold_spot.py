"""Read XAU/USD spot reference data without mixing it into perpetual rankings."""

import json
import math
from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

ENDPOINT = "https://api.twelvedata.com/time_series"


def spot_status(api_key):
    result = {"symbol": "XAU/USD", "provider": "Twelve Data", "paper_signals": False}
    if not api_key:
        return {**result, "status": "provider_key_missing"}
    params = urlencode({"symbol": "XAU/USD", "interval": "1h", "timezone": "UTC",
                        "outputsize": 12, "apikey": api_key})
    try:
        with urlopen(f"{ENDPOINT}?{params}", timeout=15) as reply:
            payload = json.load(reply)
    except HTTPError as error:
        return {**result, "status": "provider_http_error", "http_code": error.code}
    except (URLError, TimeoutError, ValueError):
        return {**result, "status": "provider_connection_or_data_error"}

    if payload.get("status") == "error":
        return {**result, "status": "provider_rejected_request", "provider_code": payload.get("code")}
    now = datetime.now(timezone.utc)
    closed = []
    for row in payload.get("values", []):
        try:
            start = datetime.fromisoformat(row["datetime"])
            start = (start.replace(tzinfo=timezone.utc) if start.tzinfo is None
                     else start.astimezone(timezone.utc))
            end = start + timedelta(hours=1)
            close = float(row["close"])
            if end <= now and math.isfinite(close) and close > 0:
                closed.append((end, close))
        except (KeyError, TypeError, ValueError):
            continue
    if not closed:
        return {**result, "status": "no_confirmed_closed_candle"}
    end, close = max(closed)
    return {**result, "status": "reference_only", "candle_close_utc": end.isoformat(),
            "close": close, "stale": now - end > timedelta(hours=2)}
