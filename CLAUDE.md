# CLAUDE.md - Project Context for Claude Code

## Project Overview

StockScreener_2 is a multi-agent stock screening system for the S&P 1500 universe. It combines:
- **Technical analysis** using the `ta` library (43 indicators)
- **Fundamental analysis** via quarterly/yearly financial data
- **AI agents** powered by Agno framework with Ollama models
- **PostgreSQL database** for historical OHLCV price data

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Multi-Agent System                        │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────┐   │
│  │ Tech Agent   │──│ Fund Agent   │──│ Risk Manager         │   │
│  │ (screening)  │  │ (validation) │  │ (position sizing)    │   │
│  └──────────────┘  └──────────────┘  └──────────────────────┘   │
│                          │                                       │
│                    Team Lead (orchestration)                      │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                     PostgreSQL Database                          │
│  ┌─────────────┐ ┌──────────────┐ ┌──────────────────────────┐  │
│  │ Price Tables│ │ stock_metadata│ │ stock_financials_*     │  │
│  │ (OHLCV)     │ │ (sector, cap)│ │ (quarterly/yearly)     │  │
│  └─────────────┘ └──────────────┘ └──────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

## Key Files

| File | Purpose |
|------|---------|
| `agnoMultiAgentTrader_2.py` | Multi-agent v2: Technical + Fundamental + Risk analysis with backtesting |
| `agnoMultiAgentTrader_3.py` | Multi-agent v3: "Dormant Giant" screener (volatility compression + EPS acceleration) |
| `chart_tradingview.py` | Streamlit app: TradingView-style interactive charts |
| `plot_ohlcv.py` | CLI tool: OHLCV plotting with 43 technical indicators |
| `sp1500_database_technical.py` | Database updater: Fetches and stores price data from yfinance |
| `sp1500_database_metadata.py` | Database updater: Company metadata (sector, market cap, beta) |
| `sp1500_database_fundamental_qtrly.py` | Database updater: Quarterly financials |
| `sp1500_database_fundamental_yearly.py` | Database updater: Yearly financials |

## Database Schema

### Price Tables (per ticker)
- Table name: lowercase ticker symbol (e.g., `aapl`, `msft`)
- Columns: `Date`, `Open`, `High`, `Low`, `Close`, `Volume`
- Index: Unique index on `Date`

### Metadata Table (`stock_metadata`)
| Column | Type |
|--------|------|
| ticker | VARCHAR (PK) |
| name | VARCHAR |
| sector | VARCHAR |
| industry | VARCHAR |
| market_cap | BIGINT |
| beta | FLOAT |

### Financials Tables
- `stock_financials_quarterly`: Quarterly income statement, balance sheet, cash flow
- `stock_financials_yearly`: Annual financial statements

## Environment Variables

Required in `.env`:
```
DB_USER=postgres
DB_PASSWORD=your_password
DB_HOST=127.0.0.1
DB_PORT=5431
DB_NAME=sp1500_1d
```

Optional:
```
OLLAMA_MODEL_ID=glm-5:cloud
OLLAMA_MODEL_ID_FALLBACK=glm-5:cloud
```

## Common Tasks

### Adding a New Technical Indicator
Edit `plot_ohlcv.py`:
1. Add indicator to `INDICATOR_HELP` dict with format: `{name: (category, description, params, data_requirements)}`
2. Add to `OVERLAY_INDICATORS` if it's an overlay (renders on price chart)
3. Create wrapper function if needed (see existing patterns for MACD, Bollinger, etc.)

### Adding a New Agent
Edit `agnoMultiAgentTrader_2.py` or `_3.py`:
1. Define tool function(s) with database queries
2. Create `Agent()` instance with `name`, `role`, `model`, `tools`, `instructions`
3. Add agent to `Team.members` list
4. Update team instructions to include the new agent in workflow

### Running Database Updates
```bash
# Daily price updates
python sp1500_database_technical.py

# Metadata updates (after adding new tickers)
python sp1500_database_metadata.py

# Financial statements (quarterly)
python sp1500_database_fundamental_qtrly.py
```

### Running the Screener
```bash
# General screening (v2)
python agnoMultiAgentTrader_2.py --cutoff-date 2024-01-15 --prompt "Find uptrending stocks"

# Dormant Giant pattern (v3)
python agnoMultiAgentTrader_3.py
```

### Running the Chart App
```bash
streamlit run chart_tradingview.py
```

## Technical Indicators Available

The `ta` library provides 43 indicators organized in 5 categories:

| Category | Key Indicators |
|----------|----------------|
| **Trend** | SMA, EMA, WMA, MACD, ADX, Aroon, Ichimoku, PSAR |
| **Momentum** | RSI, Stochastic, Williams %R, ROC, TSI, Awesome Oscillator |
| **Volatility** | Bollinger Bands, ATR, Keltner Channel, Donchian Channel |
| **Volume** | OBV, MFI, CMF, VWAP, Force Index |
| **Others** | Daily Return, Log Return |

See `docs/technical-analysis-library-in-python-readthedocs-io-en-latest.pdf` for full documentation.

## Code Patterns

### Database Connection Pattern
```python
from sqlalchemy import create_engine, text
import os

DB_URL = f'postgresql://{os.getenv("DB_USER")}:{os.getenv("DB_PASSWORD")}@{os.getenv("DB_HOST")}:{os.getenv("DB_PORT")}/{os.getenv("DB_NAME")}'
ENGINE = create_engine(DB_URL, poolclass=QueuePool, pool_size=10)

# Query with parameters
with ENGINE.connect() as conn:
    result = conn.execute(text("SELECT * FROM table WHERE ticker = :t"), {"t": ticker})
```

### Multiprocessing Pattern (for database scans)
```python
from concurrent.futures import ProcessPoolExecutor

def analyze_ticker(ticker):
    # Create new engine per worker
    worker_engine = create_engine(DB_URL, poolclass=QueuePool, pool_size=1)
    try:
        # ... analysis logic ...
        return result
    finally:
        worker_engine.dispose()

with ProcessPoolExecutor(max_workers=os.cpu_count()) as executor:
    results = list(executor.map(analyze_ticker, tickers))
```

### Agent Tool Pattern
```python
def my_tool_function(param: str) -> str:
    """Tool description for the agent."""
    # Query database
    df = pd.read_sql(query, ENGINE, params={"param": param})
    # Process data
    return df.to_csv(index=False)  # Return CSV for agent parsing

my_agent = Agent(
    name="Agent Name",
    role="Agent role description",
    model=Ollama(id="model-id"),
    tools=[my_tool_function],
    instructions=["Instruction 1", "Instruction 2"]
)
```

## Scheduler Setup

For automated daily updates, use launchd (macOS):
```bash
# Copy plist to ~/Library/LaunchAgents/
cp scripts/com.stockscreener.db-updater.plist ~/Library/LaunchAgents/

# Load the agent
launchctl load ~/Library/LaunchAgents/com.stockscreener.db-updater.plist
```

See `scripts/INSTALL.md` for detailed setup.

## Dependencies

Core: `pandas`, `sqlalchemy`, `yfinance`, `ta`, `tqdm`
AI/Agent: `agno`, `ollama`
Visualization: `plotly`, `streamlit`, `streamlit-lightweight-charts-pro`

See `requirements.txt` for complete list.