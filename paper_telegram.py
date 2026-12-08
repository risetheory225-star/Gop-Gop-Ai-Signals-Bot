"""Deliver paper-only setup and result notices to the paired private Telegram chat."""

import argparse
import base64
import hashlib
import json
import os
from contextlib import closing
from datetime import datetime
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

from cryptography.fernet import Fernet, InvalidToken

from crypto_scanner import HOUR, coin_m_symbol
from live_scanner import ENTRY_DELAY_HOURS, connect_db
from strategy_scanner import LOCAL_ZONE

ANNOUNCEMENT = """PAPER ALERTS ON
Pakistan time: 12 PM se 12 AM tak.
Sirf qualified setups, session mein maximum 3.
Paper trade close hone par simulated profit ya loss ka update aayega.
Real order place nahi hoga."""


def pkt(timestamp):
    return datetime.fromtimestamp(timestamp / 1000, LOCAL_ZONE).strftime("%d %b %H:%M PKT")


def market_label(symbol):
    if symbol == "XAUUSDT":
        return "XAUUSDT (Gold perpetual)"
    return f"{symbol} (COIN-M)" if coin_m_symbol(symbol) else symbol


def telegram(token, method, **fields):
    url = f"https://api.telegram.org/bot{token}/{method}"
    try:
        with urlopen(url, data=urlencode(fields).encode(), timeout=20) as reply:
            response = json.load(reply)
    except HTTPError as error:
        raise RuntimeError(f"Telegram {method} HTTP {error.code}") from None
    except (URLError, TimeoutError) as error:
        reason = getattr(error, "reason", error)
        raise RuntimeError(f"Telegram {method} connection failed ({type(reason).__name__})") from None
    except (ValueError, UnicodeError):
        raise RuntimeError(f"Telegram {method} returned invalid JSON") from None
    if not response.get("ok"):
        raise RuntimeError(f"Telegram {method} rejected the request")
    return response["result"]


def sealing_key(token, pair):
    secret = hashlib.sha256(f"paper-telegram-recipient-v1\0{token}\0{pair}".encode()).digest()
    return Fernet(base64.urlsafe_b64encode(secret))


def recipient(db, token, pair):
    explicit_id = os.environ.get("TELEGRAM_CHAT_ID", "")
    if explicit_id:
        if not explicit_id.isdecimal() or int(explicit_id) <= 0:
            raise RuntimeError("TELEGRAM_CHAT_ID must be a positive private chat ID")
        return int(explicit_id)

    protector = sealing_key(token, pair)
    row = db.execute("SELECT sealed_id FROM telegram_recipient WHERE slot=1").fetchone()
    if row is not None:
        try:
            return int(protector.decrypt(row[0]))
        except (InvalidToken, ValueError):
            pass
    if not pair:
        raise RuntimeError("Telegram pairing secret is missing")

    updates = telegram(token, "getUpdates", limit=100, allowed_updates='["message"]')
    for update in reversed(updates):
        message = update.get("message", {})
        chat = message.get("chat", {})
        chat_id = chat.get("id")
        if chat.get("type") == "private" and message.get("text") == pair and isinstance(chat_id, int):
            with db:
                db.execute("INSERT OR REPLACE INTO telegram_recipient VALUES (1,?)",
                           (protector.encrypt(str(chat_id).encode()),))
            return chat_id
    raise RuntimeError("No recent private pairing message found")


def pending_messages(db, announce):
    if announce:
        yield "paper-alerts-on-v1", ANNOUNCEMENT

    for day, symbol, at, direction, close, stop in db.execute("""
        SELECT day,symbol,candle_end,side,close,stop FROM paper_signal s
        WHERE NOT EXISTS (
            SELECT 1 FROM telegram_delivery d WHERE d.event_key='setup:' || s.day || ':' || s.symbol
        ) ORDER BY candle_end,symbol
    """):
        entry_at = at + ENTRY_DELAY_HOURS * HOUR
        yield f"setup:{day}:{symbol}", (
            f"PAPER SETUP | {market_label(symbol)} {direction}\n"
            f"Setup time: {pkt(at)}\n"
            f"Simulated entry window: {pkt(entry_at)}\n"
            f"Reference close: {close:g} | Stop level: {stop:g}\n"
            "Practice only. No real order."
        )

    for day, symbol, direction, status, price, at, net in db.execute("""
        SELECT o.day,o.symbol,s.side,o.status,o.entry_price,o.outcome_at,o.net_r
        FROM paper_outcome o JOIN paper_signal s ON s.day=o.day AND s.symbol=o.symbol
        WHERE NOT EXISTS (
            SELECT 1 FROM telegram_delivery d WHERE d.event_key='result:' || o.day || ':' || o.symbol
        ) ORDER BY o.outcome_at,o.symbol
    """):
        heading = f"PAPER RESULT | {market_label(symbol)} {direction}\n{pkt(at)}\n"
        if status == "closed" and price is not None and net is not None:
            result = "PROFIT" if net >= 0.005 else "LOSS" if net <= -0.005 else "FLAT"
            summary = (f"Simulated entry: {price:g}\nResult: {result} | {net:+.2f}R\n"
                       "Estimated costs included. Funding excluded.")
        elif status == "invalid_entry":
            summary = "No paper fill. The entry was already past the stop level."
        else:
            summary = "Outcome unavailable. Required candles did not arrive."
        yield f"result:{day}:{symbol}", heading + summary


def notify(db, token, pair, announce=False):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS telegram_delivery (
            event_key TEXT PRIMARY KEY, delivered_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS telegram_recipient (
            slot INTEGER PRIMARY KEY CHECK(slot=1), sealed_id BLOB NOT NULL
        );
    """)
    events = [
        (key, message) for key, message in pending_messages(db, announce)
        if db.execute("SELECT 1 FROM telegram_delivery WHERE event_key=?", (key,)).fetchone() is None
    ]
    if not events:
        return 0
    chat_id = recipient(db, token, pair)
    for key, message in events:
        telegram(token, "sendMessage", chat_id=chat_id, text=message)
        with db:
            db.execute("INSERT INTO telegram_delivery(event_key) VALUES (?)", (key,))
    return len(events)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="intraday_state/paper.sqlite")
    parser.add_argument("--announce", action="store_true")
    args = parser.parse_args()
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "")
    pair = os.environ.get("TELEGRAM_PAIR_CODE", "")
    if not token:
        parser.exit(1, "Telegram bot token is not configured.\n")
    try:
        with closing(connect_db(args.db)) as db:
            count = notify(db, token, pair, announce=args.announce)
    except RuntimeError as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps({"paper_telegram_messages_sent": count}))


if __name__ == "__main__":
    main()
