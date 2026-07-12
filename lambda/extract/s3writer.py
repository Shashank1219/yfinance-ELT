"""
All boto3 + Parquet write logic. Handles partitioning and the
backfill completion marker that makes the pipeline idempotent.
"""
import io
import os
import json
from datetime import datetime, timezone

import boto3
import pandas as pd

from dotenv import load_dotenv
load_dotenv()

BUCKET = os.getenv("S3_BUCKET")
COMPLETION_MARKER_KEY = os.getenv("COMPLETION_MARKER_KEY")

s3 = boto3.client("s3")

def backfill_marker_exists() -> bool:
    try:
        s3.head_object(Bucket=BUCKET, Key=COMPLETION_MARKER_KEY)
        return True
    except s3.exceptions.ClientError:
        return False


def write_completion_marker(tickers: list, rows_written: dict) -> None:
    # Only call after EVERY ticker in the backfill succeeds.
    marker = {
        "completed_at": datetime.now(timezone.utc).isoformat(),
        "tickers": tickers,
        "rows_written": rows_written,
    }
    s3.put_object(
        Bucket=BUCKET,
        Key=COMPLETION_MARKER_KEY,
        Body=json.dumps(marker, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def write_ticker_partition(df: pd.DataFrame, ticker: str, trade_date: str) -> str:
    """Writes one day's data for one ticker to:
    raw/stocks/date=YYYY-MM-DD/ticker=AAPL/data.parquet"""
    key = f"raw/stocks/date={trade_date}/ticker={ticker}/data.parquet"
    buffer = io.BytesIO()
    df = df.drop(columns=["date", "ticker"])
    df.to_parquet(buffer, index=False, engine="pyarrow")
    s3.put_object(Bucket=BUCKET, Key=key, Body=buffer.getvalue())
    return key


def write_run_manifest(run_type: str, results: dict) -> str:
    """Per-invocation audit manifest.
       Written on every run, success or failure."""
    today = datetime.now(timezone.utc).date().isoformat()
    key = f"raw/manifests/date={today}/manifest.json"
    manifest = {
        "run_type": run_type,  # "backfill" | "daily"
        "run_at": datetime.now(timezone.utc).isoformat(),
        "results": results,     # {ticker: {"status": ..., "rows": ..., "error": ...}}
    }
    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(manifest, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    return key