"""One-off backfill: download SPY, DIA, QQQ, IWM into sp1500_1d.

Mirrors the append/replace + unique-index logic in
sp1500_database_technical.py.run_update() but scoped to just 4 symbols,
so we don't wait for the full 6 PM job to walk 1500+ tickers.

Idempotent: if the table exists, appends rows after max(Date).
If the table is missing, creates it with `to_sql(replace)` and a
unique index on "Date".

Run:
    cd ~/Documents/Python/AlgoTrading/StockScreener_2
    DB_USER=postgres DB_PASSWORD=... python backfill_index_etfs.py
"""
import os
import sys
import pandas as pd
import yfinance as yf
from sqlalchemy import create_engine, text
from datetime import datetime
from time import sleep

SYMBOLS = ["SPY", "DIA", "QQQ", "IWM"]
INTERVAL = "1d"

USER = os.getenv("DB_USER", "postgres")
PASSWORD = os.getenv("DB_PASSWORD", "sarina00")
HOST = os.getenv("DB_HOST", "127.0.0.1")
PORT = os.getenv("DB_PORT", "5431")
DB = f"sp1500_{INTERVAL}"

CONN_STR = f"postgresql://{USER}:{PASSWORD}@{HOST}:{PORT}/{DB}"
engine = create_engine(CONN_STR)


def _normalize(df: pd.DataFrame) -> pd.DataFrame:
    """yfinance returns tz-aware DatetimeIndex; strip tz, rename to Date."""
    df.index = pd.to_datetime(df.index)
    if getattr(df.index, "tz", None) is not None:
        df.index = df.index.tz_localize(None)
    df.index.name = "Date"
    return df


def backfill(symbol: str) -> None:
    table = symbol.lower()
    print(f"\n--- {symbol} (table: {table}) ---")

    with engine.connect() as conn:
        table_exists = conn.execute(
            text("SELECT EXISTS (SELECT 1 FROM information_schema.tables "
                 "WHERE table_schema='public' AND table_name=:t)"),
            {"t": table},
        ).scalar()
        max_date = None
        if table_exists:
            max_date = conn.execute(text(f'SELECT max("Date") FROM {table}')).scalar()

    print(f"   table_exists={table_exists} max_date={max_date}")

    if max_date is not None:
        # Append mode
        start = pd.to_datetime(max_date)
        if getattr(start, "tzinfo", None) is not None:
            start = start.replace(tzinfo=None)
        sleep(1.0)
        new_data = yf.Ticker(symbol).history(interval=INTERVAL, start=start, timeout=60)
        if new_data.empty:
            print(f"   ⏭️  yfinance returned empty data; nothing to append")
            return
        new_data = _normalize(new_data)
        new_rows = new_data[new_data.index > start]
        if new_rows.empty:
            print(f"   ⏭️  no new rows beyond {start.date()}")
            return
        new_rows.to_sql(table, engine, if_exists="append", method="multi", chunksize=5000)
        print(f"   ✅ appended {len(new_rows)} rows (through {new_rows.index[-1].date()})")
    else:
        # Initial download
        sleep(1.0)
        data = yf.Ticker(symbol).history(interval=INTERVAL, period="max", timeout=60)
        if data.empty:
            print(f"   ❌ yfinance returned empty for initial download")
            return
        data = _normalize(data)
        data.to_sql(table, engine, if_exists="replace", method="multi", chunksize=5000)
        print(f"   ✅ stored {len(data)} rows ({data.index[0].date()} → {data.index[-1].date()})")

        # Create the same unique index the loader creates
        with engine.connect() as conn:
            conn = conn.execution_options(isolation_level="AUTOCOMMIT")
            conn.execute(text(f'CREATE UNIQUE INDEX IF NOT EXISTS idx_{table}_date ON {table} ("Date");'))
        print(f"   🔧 created unique index on Date")


if __name__ == "__main__":
    print(f"DB: {CONN_STR}")
    print(f"Symbols: {SYMBOLS}")
    for sym in SYMBOLS:
        try:
            backfill(sym)
        except Exception as e:
            print(f"   ❌ {sym} failed: {e}")
            # Continue with the next symbol
    print("\nDone.")
