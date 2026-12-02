# StockScreener_2

A multi-agent stock screening system with technical and fundamental analysis powered by AI.

## Features

- **Multi-Agent Analysis**: Uses Agno framework with specialized agents for technical, fundamental, and risk analysis
- **Technical Indicators**: Full suite of 40+ indicators from the `ta` library (RSI, MACD, Bollinger Bands, etc.)
- **Database Integration**: PostgreSQL backend for historical price data (S&P 1500 universe)
- **Interactive Charts**: TradingView-style candlestick charts with indicator overlays via Streamlit
- **Scheduler Support**: Launchd integration for automated daily data updates

## Project Structure

```
StockScreener_2/
├── agnoMultiAgentTrader_2.py   # Multi-agent v2: Technical + Fundamental + Risk agents
├── agnoMultiAgentTrader_3.py   # Multi-agent v3: Dormant Giant screener with EPS verification
├── chart_tradingview.py        # Streamlit TradingView-style charting app
├── plot_ohlcv.py               # OHLCV plotting with 43 technical indicators
├── sp1500_database_technical.py      # Price data updater (OHLCV)
├── sp1500_database_metadata.py       # Company metadata fetcher
├── sp1500_database_fundamental_qtrly.py  # Quarterly fundamentals
├── sp1500_database_fundamental_yearly.py  # Yearly fundamentals
├── scripts/                    # Scheduler scripts for automated updates
├── docs/                       # Documentation and PDFs
└── .env                        # Environment variables (create from .env.example)
```

## Setup

### 1. Create Virtual Environment

```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Configure Environment

```bash
cp .env.example .env
# Edit .env with your database credentials
```

### 3. Database Setup

The system expects a PostgreSQL database with the following tables:
- Individual stock tables (lowercase ticker names)
- `stock_metadata` - Company metadata (sector, industry, market cap, beta)
- `stock_financials_quarterly` - Quarterly financial statements
- `stock_financials_yearly` - Annual financial statements

### 4. Run Data Updates

```bash
# Update price data
python sp1500_database_technical.py

# Update metadata
python sp1500_database_metadata.py

# Update fundamentals
python sp1500_database_fundamental_qtrly.py
python sp1500_database_fundamental_yearly.py
```

## Usage

### Multi-Agent Stock Screener

```bash
# Version 2: General screening with technical + fundamental + risk analysis
python agnoMultiAgentTrader_2.py --cutoff-date 2024-01-15 --prompt "Find uptrending stocks with revenue growth"

# Version 3: Dormant Giant screener (volatility contraction + EPS acceleration)
python agnoMultiAgentTrader_3.py
```

### Interactive Charts

```bash
streamlit run chart_tradingview.py
```

### OHLCV Plotting

```bash
python plot_ohlcv.py AAPL --period 365
```

## Technical Indicators

The project uses the `ta` library with 43 indicators across 5 categories:

| Category | Indicators |
|----------|------------|
| **Trend** (15) | SMA, EMA, WMA, KAMA, MACD, ADX, Aroon, CCI, DPO, Ichimoku, KST, Mass Index, PSAR, STC, TRIX, Vortex |
| **Momentum** (11) | RSI, Stochastic, StochRSI, TSI, KAMA, ROC, Williams %R, Awesome Oscillator, Ultimate Oscillator, PPO, PVO |
| **Volatility** (5) | Bollinger Bands, ATR, Keltner Channel, Donchian Channel, Ulcer Index |
| **Volume** (9) | OBV, MFI, CMF, VWAP, Force Index, Accumulation/Distribution, Ease of Movement, VPT, NVI |
| **Others** (3) | Daily Return, Daily Log Return, Cumulative Return |

## Dependencies

- Python 3.10+
- PostgreSQL 14+
- Ollama (for local LLM inference)

## License

Private repository - All rights reserved.