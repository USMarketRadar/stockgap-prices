#!/usr/bin/env python3
"""Update closes.json with the latest completed U.S. regular-session close.

Reads the ticker universe from the existing closes.json, fetches daily bars
from Yahoo Finance's chart endpoint, and rewrites closes.json only when a
newer close date is available with sufficient coverage. Existing per-ticker
news arrays are preserved.
"""
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CLOSES_PATH = os.path.join(ROOT, "closes.json")
MIN_COVERAGE = float(os.environ.get("MIN_COVERAGE", "0.95"))
WORKERS = int(os.environ.get("WORKERS", "16"))
HOSTS = ["query1.finance.yahoo.com", "query2.finance.yahoo.com"]
HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; USStockLive closes updater)",
    "Accept": "application/json",
}
KST = timezone(timedelta(hours=9))


def yahoo_symbol(ticker):
    return ticker.replace(".", "-").replace("/", "-")


def fetch_chart(ticker):
    symbol = urllib.parse.quote(yahoo_symbol(ticker), safe="-^=")
    last_error = None
    for attempt in range(3):
        host = HOSTS[attempt % len(HOSTS)]
        url = (
            f"https://{host}/v8/finance/chart/{symbol}"
            "?range=10d&interval=1d&includePrePost=false"
        )
        try:
            request = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(request, timeout=20) as response:
                return json.loads(response.read().decode("utf-8"))
        except Exception as error:  # HTTPError, URLError, JSON errors
            last_error = error
            if attempt < 2:
                time.sleep(1.5 * (attempt + 1))
    raise last_error


def latest_completed_bar(payload, now_ts):
    """Return (date_str, close, close_time_et_str, currency) or None."""
    result = (payload.get("chart") or {}).get("result") or []
    if not result:
        return None
    chart = result[0]
    meta = chart.get("meta") or {}
    timestamps = chart.get("timestamp") or []
    quotes = ((chart.get("indicators") or {}).get("quote") or [{}])[0]
    closes = quotes.get("close") or []
    gmtoffset = meta.get("gmtoffset")
    if gmtoffset is None:
        gmtoffset = -5 * 3600
    tz_name = "EDT" if gmtoffset == -4 * 3600 else "EST"
    period = ((meta.get("currentTradingPeriod") or {}).get("regular") or {})

    best = None
    for ts, close in zip(timestamps, closes):
        if close is None:
            continue
        # Daily bar timestamps mark the regular-session open (09:30 ET).
        # The session is complete 6.5 hours later; an early-close day is
        # recognised through currentTradingPeriod when it matches the bar.
        session_end = ts + int(6.5 * 3600)
        if period.get("start") and abs(period["start"] - ts) < 3600:
            session_end = period.get("end", session_end)
        if session_end > now_ts:
            continue
        local = datetime.fromtimestamp(ts + gmtoffset, tz=timezone.utc)
        end_local = datetime.fromtimestamp(session_end + gmtoffset, tz=timezone.utc)
        best = (
            local.strftime("%Y-%m-%d"),
            round(float(close), 4),
            end_local.strftime("%Y-%m-%d %H:%M:%S") + " " + tz_name,
            meta.get("currency") or "USD",
        )
    return best


def fetch_ticker(ticker, now_ts):
    try:
        return ticker, latest_completed_bar(fetch_chart(ticker), now_ts), None
    except Exception as error:
        return ticker, None, str(error)


def main():
    with open(CLOSES_PATH, encoding="utf-8") as handle:
        existing = json.load(handle)
    tickers = list(existing.get("quotes") or {})
    if not tickers:
        print("closes.json has no tickers", file=sys.stderr)
        return 1
    existing_date = existing.get("close_date") or ""
    now_ts = int(time.time())

    results = {}
    failures = []
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futures = [pool.submit(fetch_ticker, t, now_ts) for t in tickers]
        for future in as_completed(futures):
            ticker, bar, error = future.result()
            if bar:
                results[ticker] = bar
            else:
                failures.append((ticker, error))

    if not results:
        print(f"No closes fetched; {len(failures)} failures", file=sys.stderr)
        return 1

    dates = Counter(bar[0] for bar in results.values())
    target_date, target_count = dates.most_common(1)[0]
    coverage = target_count / len(tickers)
    print(
        f"fetched={len(results)}/{len(tickers)} target_date={target_date} "
        f"coverage={coverage:.3f} existing_date={existing_date}"
    )
    if failures:
        print("sample failures:", failures[:10], file=sys.stderr)

    if target_date <= existing_date:
        print("No newer close date; closes.json unchanged.")
        return 0
    if coverage < MIN_COVERAGE:
        print(
            f"Coverage {coverage:.3f} below {MIN_COVERAGE}; refusing to write.",
            file=sys.stderr,
        )
        return 1

    quotes = {}
    for ticker in tickers:
        old = existing["quotes"].get(ticker) or {}
        bar = results.get(ticker)
        if bar and bar[0] == target_date:
            quotes[ticker] = {
                "close": bar[1],
                "close_time_et": bar[2],
                "currency": bar[3],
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
        "source": "yahoo_finance_chart.daily_close",
        "fetched_at_kst": datetime.now(KST).isoformat(),
        "quotes": quotes,
    }
    tmp_path = CLOSES_PATH + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    os.replace(tmp_path, CLOSES_PATH)
    print(f"Updated closes.json to {target_date} ({target_count} closes).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
