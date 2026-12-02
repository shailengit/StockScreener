"""
S&P 1500 Intraday (1-Minute) Database Manager with TimescaleDB.

Downloads and maintains 1-minute OHLCV data for all S&P 1500 stocks
plus 11 sector ETFs in a dedicated sp1500_1m PostgreSQL database.

Uses TimescaleDB hypertables for automatic partitioning.
Data older than 2 months is automatically purged each run
to keep disk usage bounded (~6 GB steady state).
"""

import os
import pandas as pd
import yfinance as yf
from tqdm import tqdm
from sqlalchemy import create_engine, text
from datetime import datetime, timedelta, timezone

from ticker_tables import is_ticker_table


def clean_symbols(string):
    return string.replace('.', '-')


class SP1500IntradayDB:
    def __init__(self):
        self.user = os.getenv("DB_USER", "postgres")
        self.password = os.getenv("DB_PASSWORD", "sarina00")
        self.host = os.getenv("DB_HOST", "127.0.0.1")
        self.port = os.getenv("DB_PORT", "5431")
        self.db_name = "sp1500_1m"
        self.tickers = []
        self.engine = None
        self.ETF_LIST = ['XLK', 'XLV', 'XLF', 'XLY', 'XLI',
                         'XLC', 'XLP', 'XLE', 'XLB', 'XLRE', 'XLU']

    # ------------------------------------------------------------------
    # Database setup
    # ------------------------------------------------------------------

    def setup_database(self):
        """Create the sp1500_1m database and enable TimescaleDB."""
        main_url = f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/postgres"
        main_engine = create_engine(main_url)

        with main_engine.connect() as conn:
            conn = conn.execution_options(isolation_level="AUTOCOMMIT")
            exists = conn.execute(
                text("SELECT 1 FROM pg_database WHERE datname = :dbname"),
                {"dbname": self.db_name},
            ).fetchone()

            if not exists:
                print(f"Creating database '{self.db_name}'...")
                conn.execute(text(f'CREATE DATABASE "{self.db_name}"'))

        main_engine.dispose()

        # Connect to the new database and enable TimescaleDB
        db_url = f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.db_name}"
        self.engine = create_engine(db_url)

        with self.engine.connect() as conn:
            conn = conn.execution_options(isolation_level="AUTOCOMMIT")
            conn.execute(text("CREATE EXTENSION IF NOT EXISTS timescaledb"))
            print("TimescaleDB extension enabled.")

    # ------------------------------------------------------------------
    # Ticker discovery
    # ------------------------------------------------------------------

    def fetch_tickers(self):
        """
        Discover tickers from the database first; fall back to Wikipedia
        if the database has no stock tables yet.
        """
        print(f"Checking database '{self.db_name}' for existing tickers...")

        if self.engine is None:
            db_url = f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.db_name}"
            self.engine = create_engine(db_url)

        try:
            with self.engine.connect() as conn:
                result = conn.execute(
                    text(
                        "SELECT table_name FROM information_schema.tables "
                        "WHERE table_schema = 'public'"
                    )
                )
                db_tickers = [
                    row[0].upper() for row in result if is_ticker_table(row[0])
                ]

            if db_tickers:
                self.tickers = sorted(db_tickers)
                self.tickers.extend(self.ETF_LIST)
                self.tickers = sorted(set(self.tickers))
                print(
                    f"Found {len(db_tickers)} tables in database "
                    f"(+ {len(self.ETF_LIST)} ETFs = {len(self.tickers)} total)"
                )
                return
        except Exception as e:
            print(f"Database not yet accessible: {e}")

        # --- Wikipedia fallback ---
        print("Database empty. Fetching S&P 1500 tickers from Wikipedia...")
        urls = {
            "S&P 500": "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies",
            "S&P 400": "https://en.wikipedia.org/wiki/List_of_S%26P_400_companies",
            "S&P 600": "https://en.wikipedia.org/wiki/List_of_S%26P_600_companies",
        }

        all_symbols = []
        headers = {"User-Agent": "Mozilla/5.0"}

        for name, url in urls.items():
            try:
                tables = pd.read_html(url, storage_options=headers)
                df = tables[0]
                col = "Symbol" if "Symbol" in df.columns else "Ticker"
                symbols = df[col].astype(str).apply(clean_symbols).tolist()
                all_symbols.extend(symbols)
                print(f"  {name}: {len(symbols)} tickers")
            except Exception as e:
                print(f"  {name} failed: {e}")

        self.tickers = sorted(set(all_symbols))
        print(f"Total unique tickers: {len(self.tickers)}")

        self.tickers.extend(self.ETF_LIST)
        self.tickers = sorted(set(self.tickers))
        print(f"Added {len(self.ETF_LIST)} ETFs. Total: {len(self.tickers)}")

    # ------------------------------------------------------------------
    # Hypertable creation
    # ------------------------------------------------------------------

    def _ensure_hypertable(self, table_name):
        """Create table as a TimescaleDB hypertable if it does not exist."""
        with self.engine.connect() as conn:
            conn = conn.execution_options(isolation_level="AUTOCOMMIT")

            # Check if table already exists
            exists = conn.execute(
                text(
                    "SELECT EXISTS ("
                    "  SELECT 1 FROM information_schema.tables "
                    "  WHERE table_schema = 'public' AND table_name = :tbl"
                    ")"),
                {"tbl": table_name},
            ).fetchone()[0]

            if exists:
                return

            # Create plain table first (required before promote to hypertable)
            conn.execute(
                text(
                    f"""
                    CREATE TABLE {table_name} (
                        "Date"      TIMESTAMPTZ NOT NULL,
                        "Open"      DOUBLE PRECISION,
                        "High"      DOUBLE PRECISION,
                        "Low"       DOUBLE PRECISION,
                        "Close"     DOUBLE PRECISION,
                        "Volume"    BIGINT
                    )
                    """
                )
            )

            # Convert to hypertable with 1-day chunks
            conn.execute(
                text(
                    f"SELECT create_hypertable('{table_name}', 'Date', "
                    f"chunk_time_interval => INTERVAL '1 day', "
                    f"if_not_exists => TRUE)"
                )
            )

            # Create unique index on Date (speeds up MAX(Date) lookups)
            conn.execute(
                text(
                    f"CREATE UNIQUE INDEX IF NOT EXISTS idx_{table_name}_date "
                    f"ON {table_name} (\"Date\")"
                )
            )

    # ------------------------------------------------------------------
    # Update logic
    # ------------------------------------------------------------------

    def run_update(self):
        """Process every ticker: initial download or incremental append."""
        if self.engine is None:
            raise ValueError("Engine not initialized. Call setup_database() first.")

        if not self.tickers:
            print("No tickers to process.")
            return

        today = datetime.now().date()
        yesterday = today - timedelta(days=1)
        success = 0
        skipped = 0
        failed = 0

        print(f"Updating database '{self.db_name}'...")
        print(f"Today: {today} | Target: append new rows if last stored < {yesterday}")

        for symbol in tqdm(self.tickers, desc="Processing"):
            table_name = symbol.lower()

            try:
                self._ensure_hypertable(table_name)

                # Find the latest Date already stored
                with self.engine.connect() as conn:
                    result = conn.execute(
                        text(f'SELECT MAX("Date") FROM {table_name}')
                    ).fetchone()
                    max_dt = result[0] if result else None

                # ---- Case 1: Empty table → initial download (7 days) ----
                if max_dt is None:
                    df = self._download_1m(symbol, period="7d")
                    if df.empty:
                        print(f"  [{symbol}] No data returned (delisted/error)")
                        failed += 1
                        continue

                    self._store_new_table(table_name, df)
                    print(f"  [{symbol}] Initial: {len(df)} rows (last 7 days)")
                    success += 1
                    continue

                # ---- Case 2: Existing data → incremental append ----
                if hasattr(max_dt, "tzinfo") and max_dt.tzinfo is not None:
                    max_dt = max_dt.replace(tzinfo=None)

                last_date = max_dt.date() if hasattr(max_dt, "date") else max_dt

                if last_date < yesterday:
                    # Fetch 5-day window to reliably capture new data
                    df = self._download_1m(symbol, period="5d")
                    if df.empty:
                        skipped += 1
                        continue

                    new_rows = df[df.index > max_dt]
                    if new_rows.empty:
                        skipped += 1
                        continue

                    self._append_rows(table_name, new_rows)
                    success += 1
                else:
                    skipped += 1

            except Exception as e:
                print(f"  [{symbol}] Error: {e}")
                failed += 1

        print(
            f"\nDone: {success} updated | {skipped} skipped | {failed} failed "
            f"(total: {len(self.tickers)})"
        )

    # ------------------------------------------------------------------
    # Data retention cleanup (purge data older than 2 months)
    # ------------------------------------------------------------------

    def run_cleanup(self, retention_days=60):
        """
        Drop TimescaleDB chunks older than retention_days.

        Uses drop_chunks which is O(1) per chunk (much faster than DELETE).
        Keeps disk usage bounded at roughly retention_days * ~100 MB per day.
        """
        print(f"\nRunning data retention cleanup (keeping last {retention_days} days)...")
        cutoff = datetime.now() - timedelta(days=retention_days)
        dropped = 0
        failed = 0

        for table_name in tqdm(self.tickers, desc="Cleanup"):
            tname = table_name.lower()
            try:
                with self.engine.connect() as conn:
                    conn = conn.execution_options(isolation_level="AUTOCOMMIT")
                    result = conn.execute(
                        text(
                            f"SELECT drop_chunks('{tname}', "
                            f"older_than => TIMESTAMP '{cutoff.isoformat()}')"
                        )
                    )
                    # drop_chunks returns the number of chunks dropped
                    if result.rowcount and result.rowcount > 0:
                        dropped += 1
            except Exception as e:
                print(f"  [{tname}] Cleanup error: {e}")
                failed += 1

        print(
            f"Cleanup done: {dropped} tables had old chunks dropped | "
            f"{failed} failed"
        )

    # ------------------------------------------------------------------
    # yfinance helpers
    # ------------------------------------------------------------------

    def _download_1m(self, symbol, period):
        """
        Download 1-minute data for *symbol*.
        yfinance caps 1m data at 7 calendar days.
        """
        try:
            ticker = yf.Ticker(symbol)
            df = ticker.history(interval="1m", period=period)
            if df.empty:
                return df

            df.index = pd.to_datetime(df.index)
            if hasattr(df.index, "tz") and df.index.tz is not None:
                df.index = df.index.tz_localize(None)

            # Keep only OHLCV columns
            cols = ["Open", "High", "Low", "Close", "Volume"]
            df = df[[c for c in cols if c in df.columns]]

            # CRITICAL FIX: yfinance names the index "Datetime", but the
            # sp1500_1m tables use a "Date" column (renamed from "Datetime" by
            # backend/scripts/rename_datetime_column.py). Rename the index so
            # df.to_sql() inserts into the "Date" column instead of failing
            # with "column Datetime does not exist".
            df.index.name = "Date"
            return df
        except Exception:
            return pd.DataFrame()

    # ------------------------------------------------------------------
    # Storage helpers
    # ------------------------------------------------------------------

    def _store_new_table(self, table_name, df):
        """Store initial data and ensure TimescaleDB setup is complete."""
        df.to_sql(
            table_name,
            self.engine,
            if_exists="replace",
            method="multi",
            chunksize=5000,
        )
        # Re-run hypertable setup since to_sql with 'replace' drops everything
        with self.engine.connect() as conn:
            conn = conn.execution_options(isolation_level="AUTOCOMMIT")
            conn.execute(
                text(
                    f"SELECT create_hypertable('{table_name}', 'Date', "
                    f"chunk_time_interval => INTERVAL '1 day', "
                    f"migrate_data => true, if_not_exists => TRUE)"
                )
            )
            conn.execute(
                text(
                    f"CREATE UNIQUE INDEX IF NOT EXISTS idx_{table_name}_date "
                    f"ON {table_name} (\"Date\")"
                )
            )

    def _append_rows(self, table_name, df):
        """Append only new rows to an existing hypertable."""
        df.to_sql(
            table_name,
            self.engine,
            if_exists="append",
            method="multi",
            chunksize=5000,
        )


# ======================================================================
# Entry point
# ======================================================================

if __name__ == "__main__":
    import time
    db = SP1500IntradayDB()
    db.setup_database()
    db.fetch_tickers()
    t0 = time.time()
    db.run_update()
    db.run_cleanup(retention_days=60)
    elapsed = time.time() - t0
    print(f"\nTotal time: {elapsed:.1f}s")