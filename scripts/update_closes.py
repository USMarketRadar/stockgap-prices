#!/usr/bin/env python3
"""Update closes.json with the latest completed U.S. regular-session close.

The close is taken from Bitget Reality (rToken) 1-minute candles: the close
of the final regular-session minute (15:59 ET, or 12:59 ET on early-close
days). Market makers align the token price with the closing auction, so this
matches the official close within a few hundredths of a percent.

Safety rules, in order:
1. The Reality market calendar decides whether a date is a trading day,
   a holiday, or an early-close day. Weekends never produce a close.
2. The candles themselves are cross-checked: liquid sample tickers must show
   regular-session trading activity, at least MIN_COVERAGE of tickers must
   have a closing-minute candle, and prices must not be frozen at the
   previous close (which would suggest an unscheduled closure).
3. closes.json is rewritten only for a strictly newer close date.
   Anything ambiguous leaves the file unchanged.

Existing per-ticker news arrays are preserved. No Yahoo Finance or other
unofficial data source is used.
"""
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, time as dtime, timedelta, timezone
from zoneinfo import ZoneInfo

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CLOSES_PATH = os.path.join(ROOT, "closes.json")
MIN_COVERAGE = float(os.environ.get("MIN_COVERAGE", "0.95"))
WORKERS = int(os.environ.get("WORKERS", "12"))
BITGET_BASE = "https://api.bitget.com"
ET = ZoneInfo("America/New_York")
KST = timezone(timedelta(hours=9))
HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; USStockLive closes updater)",
    "Accept": "application/json",
}
# Liquid tickers used to verify that a regular session actually traded.
SAMPLE_TICKERS = ["NVDA", "TSLA", "AAPL", "MSFT", "AMZN", "META", "MU", "PLTR"]


def bitget_public(path, params=None):
    url = BITGET_BASE + path
    if params:
        url += "?" + urllib.parse.urlencode(params)
    last_error = None
    for attempt in range(3):
        try:
            request = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(request, timeout=20) as response:
                payload = json.loads(response.read().decode("utf-8"))
            if payload.get("code") != "00000":
                raise RuntimeError(f"Bitget {payload.get('code')}: {payload.get('msg')}")
            return payload.get("data")
        except Exception as error:
            last_error = error
            if attempt < 2:
                time.sleep(1.5 * (attempt + 1))
    raise last_error


def calendar_windows():
    """Blocked windows from the Reality market calendar, as ET datetimes."""
    data = bitget_public("/api/v3/reality/market/calendar") or {}
    windows = []
    for item in data.get("specificConfig") or []:
        try:
            start = datetime.strptime(item["startTime"], "%Y-%m-%d %H:%M").replace(tzinfo=ET)
            end = datetime.strptime(item["endTime"], "%Y-%m-%d %H:%M").replace(tzinfo=ET)
        except (KeyError, ValueError):
            continue
        windows.append((start, end, item.get("remark") or ""))
    return windows


def session_close_time(day, windows):
    """Regular-session close time (ET) for a date, or None if not a trading day.

    Calendar windows mark when trading is blocked. A window covering the
    regular session means a holiday. A window starting at 17:00 ET means the
    after-hours session was truncated, i.e. an early close at 13:00 ET
    (e.g. Christmas Eve, day after Thanksgiving).
    """
    if day.weekday() >= 5:  # Saturday/Sunday
        return None
    regular_open = datetime.combine(day, dtime(9, 30), tzinfo=ET)
    regular_close = datetime.combine(day, dtime(16, 0), tzinfo=ET)
    early_close = False
    for start, end, _remark in windows:
        if start <= regular_open and end >= regular_close:
            return None  # holiday: regular session fully blocked
        if start.date() == day and start.time() == dtime(17, 0):
            early_close = True
    if early_close:
        return datetime.combine(day, dtime(13, 0), tzinfo=ET)
    return regular_close


def latest_completed_session(windows, now_et):
    """(date, close_datetime) of the most recent finished regular session."""
    for offset in range(0, 10):
        day = now_et.date() - timedelta(days=offset)
        close_dt = session_close_time(day, windows)
        if close_dt is None:
            continue
        if now_et >= close_dt + timedelta(minutes=5):
            return day, close_dt
    return None, None


def reality_symbol(ticker):
    return "R" + ticker.replace(".", "").replace("/", "") + "USDT"


def fetch_candles(ticker, start_dt, end_dt):
    """1m candles in [start_dt, end_dt) as {epoch_ms: (close, volume)}."""
    data = bitget_public(
        "/api/v3/market/history-candles",
        {
            "category": "SPOT",
            "symbol": reality_symbol(ticker),
            "interval": "1m",
            "startTime": int(start_dt.timestamp() * 1000),
            "endTime": int(end_dt.timestamp() * 1000),
            "limit": 100,
        },
    )
    candles = {}
    for row in data or []:
        try:
            candles[int(row[0])] = (float(row[4]), float(row[5] or 0))
        except (TypeError, ValueError, IndexError):
            continue
    return candles


def fetch_close(ticker, close_dt):
    # Final regular-session minute first; illiquid names may not trade every
    # minute, so fall back to their last candle within the final 30 minutes.
    try:
        candles = fetch_candles(ticker, close_dt - timedelta(minutes=30), close_dt)
        if not candles:
            return ticker, None, None
        last = max(candles)
        return ticker, candles[last][0], None
    except Exception as error:
        return ticker, None, str(error)


def session_traded(close_dt):
    """Cross-check: liquid samples must show volume in the final 30 minutes."""
    start = close_dt - timedelta(minutes=30)
    active = 0
    for ticker in SAMPLE_TICKERS:
        try:
            candles = fetch_candles(ticker, start, close_dt)
        except Exception:
            continue
        if sum(volume for _close, volume in candles.values()) > 0:
            active += 1
    print(f"session activity check: {active}/{len(SAMPLE_TICKERS)} samples traded")
    return active >= max(1, int(len(SAMPLE_TICKERS) * 0.75))


def main():
    with open(CLOSES_PATH, encoding="utf-8") as handle:
        existing = json.load(handle)
    tickers = list(existing.get("quotes") or {})
    if not tickers:
        print("closes.json has no tickers", file=sys.stderr)
        return 1
    existing_date = existing.get("close_date") or ""

    windows = calendar_windows()
    now_et = datetime.now(ET)
    day, close_dt = latest_completed_session(windows, now_et)
    if day is None:
        print("No completed regular session found in the last 10 days.", file=sys.stderr)
        return 1
    target_date = day.isoformat()
    print(f"target session: {target_date} close {close_dt.strftime('%H:%M')} ET; existing_date={existing_date}")
    if target_date <= existing_date:
        print("No newer close date; closes.json unchanged.")
        return 0

    if not session_traded(close_dt):
        print("Regular-session activity not confirmed; refusing to write.", file=sys.stderr)
        return 1

    results = {}
    failures = []
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futures = [pool.submit(fetch_close, t, close_dt) for t in tickers]
        for future in as_completed(futures):
            ticker, close, error = future.result()
            if close is not None:
                results[ticker] = round(close, 4)
            elif error:
                failures.append((ticker, error))

    coverage = len(results) / len(tickers)
    print(f"bitget_reality fetched={len(results)}/{len(tickers)} coverage={coverage:.3f}")
    if failures:
        print("sample failures:", failures[:5], file=sys.stderr)
    if coverage < MIN_COVERAGE:
        print(f"Coverage {coverage:.3f} below {MIN_COVERAGE}; refusing to write.", file=sys.stderr)
        return 1

    # Frozen-price guard: on a real trading day most closes differ from the
    # previous close. Near-total equality suggests an unscheduled closure.
    comparable = [
        t for t in results
        if (existing["quotes"].get(t) or {}).get("close") is not None
    ]
    if comparable:
        unchanged = sum(
            1 for t in comparable
            if abs(results[t] - existing["quotes"][t]["close"]) < 0.005
        )
        ratio = unchanged / len(comparable)
        print(f"unchanged vs previous close: {unchanged}/{len(comparable)} ({ratio:.1%})")
        if ratio > 0.8:
            print("Prices look frozen; refusing to write.", file=sys.stderr)
            return 1

    tz_name = "EDT" if close_dt.utcoffset() == timedelta(hours=-4) else "EST"
    close_time_et = close_dt.strftime("%Y-%m-%d %H:%M:%S") + " " + tz_name
    quotes = {}
    for ticker in tickers:
        old = existing["quotes"].get(ticker) or {}
        if ticker in results:
            quotes[ticker] = {
                "close": results[ticker],
                "close_time_et": close_time_et,
                "currency": "USD",
                "news": old.get("news") or [],
            }
        else:
            quotes[ticker] = {
                "close": None,
                "close_time_et": None,
                "currency": None,
                "news": old.get("news") or [],
            }

    payload = {
        "close_date": target_date,
        "source": "bitget_reality.1m_candle_close",
        "fetched_at_kst": datetime.now(KST).isoformat(),
        "quotes": quotes,
    }
    tmp_path = CLOSES_PATH + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    os.replace(tmp_path, CLOSES_PATH)
    print(f"Updated closes.json to {target_date} ({len(results)} closes).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
