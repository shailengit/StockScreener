# Contributing to StockScreener_2

## Development Setup

1. **Clone and setup virtual environment:**
   ```bash
   python -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```

2. **Configure environment:**
   ```bash
   cp .env.example .env
   # Edit .env with your database credentials
   ```

3. **Database setup:**
   - Requires PostgreSQL 14+
   - Create database: `createdb sp1500_1d`
   - Run data updaters to populate tables

## Code Style

- **Imports:** Standard library first, then third-party, then local modules
- **Database connections:** Always use environment variables, never hardcode credentials
- **Connection pooling:** Use `QueuePool` with `pool_pre_ping=True`
- **Multiprocessing:** Create new engine per worker, dispose in `finally` block

## Adding New Features

### New Technical Indicator
1. Add to `INDICATOR_HELP` dict in `plot_ohlcv.py`
2. If overlay indicator, add to `OVERLAY_INDICATORS` set
3. Create calculation wrapper if needed

### New Agent
1. Define tool function with database access
2. Create `Agent()` instance in agent file
3. Add to `Team.members`
4. Update team instructions

### New Database Table
1. Follow naming convention: `snake_case`
2. Add appropriate indexes on query columns
3. Update `skip_tables` list in database scripts

## Testing

Before committing:
```bash
# Verify Python syntax
python -m py_compile *.py

# Check database connectivity
python -c "from sqlalchemy import create_engine; import os; engine = create_engine(f'postgresql://{os.getenv(\"DB_USER\")}:{os.getenv(\"DB_PASSWORD\")}@{os.getenv(\"DB_HOST\")}:{os.getenv(\"DB_PORT\")}/postgres')"
```

## Git Workflow

- Create feature branch from `master`
- Make atomic commits with descriptive messages
- Run `git status` before committing to ensure no secrets are staged
- Never commit `.env` files or database files

## Security

- **Never** hardcode database credentials
- **Never** commit `.env` files
- Use parameterized queries (`text()` with params dict) to prevent SQL injection
- Validate ticker symbols before using in queries