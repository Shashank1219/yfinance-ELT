# Core yfinance extraction logic.
from datetime import datetime, timedelta, timezone

import pandas as pd
import yfinance as yf


def fetch_ticker_history(ticker: str, num_trading_days: int = 200) -> pd.DataFrame:
    """
    Fetch up to `num_trading_days` of daily OHLCV history for a single ticker,
    ending at the most recent available trading day.
    """
    calendar_padding_days = 365
    end = datetime.now(timezone.utc).date()
    start = end - timedelta(days=calendar_padding_days)

    df = yf.Ticker(ticker).history(
        start=start.isoformat(),
        end=end.isoformat(),
        auto_adjust=True,
        actions=False,
    )

    if df.empty:
        raise ValueError(f"No data returned for ticker={ticker}")

    df = df.tail(num_trading_days).copy()

    df = df.reset_index()
    df.columns = [c.lower().replace(" ", "_") for c in df.columns]
    df["ticker"] = ticker

    return df[["date", "ticker", "open", "high", "low", "close", "volume"]]


def fetch_latest_trading_day(ticker: str) -> pd.DataFrame:
    # Fetch just the most recent single trading day
    return fetch_ticker_history(ticker, num_trading_days=1)