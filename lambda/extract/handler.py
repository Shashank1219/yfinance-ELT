"""
Lambda entry point. Idempotent by design:
  - Backfill marker absent -> run full 200-trading-day backfill for every
    ticker, per-day partitions, marker written only on full success.
  - Backfill marker present -> fetch just the latest trading day for every
    ticker and append as a new date partition.
Both paths write a per-run manifest for auditability regardless of outcome.
"""
from fetcher import fetch_ticker_history, fetch_latest_trading_day
from s3writer import (
    backfill_marker_exists,
    write_completion_marker,
    write_ticker_partition,
    write_run_manifest,
)

TICKERS = ["AAPL", "MSFT", "GOOGL", "AMZN", "NVDA"]

def _run_backfill() -> dict:
    results = {}
    rows_written = {}
    for ticker in TICKERS:
        try:
            df = fetch_ticker_history(ticker, num_trading_days=200)
            for trade_date, day_df in df.groupby(df["date"].dt.date.astype(str)):
                write_ticker_partition(day_df, ticker, trade_date)
            results[ticker] = {"status": "success", "rows": len(df)}
            rows_written[ticker] = len(df)
        except Exception as e:
            results[ticker] = {"status": "failed", "error": str(e)}

    write_run_manifest("backfill", results)

    if all(r["status"] == "success" for r in results.values()):
        write_completion_marker(TICKERS, rows_written)

    return results

def _run_daily() -> dict:
    results = {}
    for ticker in TICKERS:
        try:
            df = fetch_latest_trading_day(ticker)
            trade_date = df["date"].dt.date.astype(str).iloc[0]
            write_ticker_partition(df, ticker, trade_date)
            results[ticker] = {"status": "success", "rows": len(df)}
        except Exception as e:
            results[ticker] = {"status": "failed", "error": str(e)}

    write_run_manifest("daily", results)
    return results

def lambda_handler(event, context):
    if backfill_marker_exists():
        run_type = "daily"
        results = _run_daily()
    else:
        run_type = "backfill"
        results = _run_backfill()

    failures = {t: r for t, r in results.items() if r["status"] == "failed"}
    if failures:
        raise RuntimeError(f"{run_type} run had failures: {failures}")

    return {"run_type": run_type, "results": results}