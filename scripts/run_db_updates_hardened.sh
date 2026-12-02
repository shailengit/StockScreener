#!/bin/bash
# TradeCraft / StockScreener Daily Database Update Wrapper (hardened)
# Runs all four database update scripts sequentially with retry logic,
# writes a persistent status file, and alerts on failure or stale data.

set -euo pipefail

SCRIPT_DIR="/Users/shailendrakaushik/Documents/Python/AlgoTrading/StockScreener_2"
LOG_DIR="$HOME/Library/Logs/StockScreener"
STATUS_DIR="$LOG_DIR"
VENV_PYTHON="$SCRIPT_DIR/venv/bin/python"
TIMESTAMP=$(date +"%Y-%m-%d_%H-%M-%S")
LOG_FILE="$LOG_DIR/update_$TIMESTAMP.log"
STATUS_FILE="$STATUS_DIR/db_update_status.json"
LAST_RUN_FILE="$STATUS_DIR/db_update_last_run.txt"
PID_FILE="$STATUS_DIR/db_update.pid"

mkdir -p "$LOG_DIR" "$STATUS_DIR"

# Prevent concurrent update runs (e.g. daily + freshness monitor)
if [ -f "$PID_FILE" ]; then
    OLD_PID=$(cat "$PID_FILE" 2>/dev/null || echo "")
    if [ -n "$OLD_PID" ] && kill -0 "$OLD_PID" 2>/dev/null; then
        echo "[$(date)] Another update is already running (PID $OLD_PID). Exiting." | tee -a "$LOG_FILE"
        exit 0
    fi
fi
echo $$ > "$PID_FILE"

# Scripts to run in order
SCRIPTS=(
    "sp1500_database_technical.py"
    "sp1500_database_metadata.py"
    "sp1500_database_fundamental_qtrly.py"
    "sp1500_database_fundamental_yearly.py"
)

send_notification() {
    local title="$1"
    local message="$2"
    osascript -e "display notification \"$message\" with title \"$title\"" 2>/dev/null || true
}

write_status() {
    local overall="$1"  # success | partial | failed
    local details="$2"
    local aapl_max_date="$3"
    cat > "$STATUS_FILE" <<EOF
{
  "timestamp": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "local_time": "$(date +%Y-%m-%dT%H:%M:%S%z)",
  "overall": "$overall",
  "log_file": "$LOG_FILE",
  "aapl_max_date": "$aapl_max_date",
  "details": "$details"
}
EOF
    date +"%Y-%m-%d %H:%M:%S" > "$LAST_RUN_FILE"
}

run_script() {
    local script="$1"
    local script_path="$SCRIPT_DIR/$script"
    local max_retries=1
    local attempt=0

    while [ "$attempt" -le "$max_retries" ]; do
        attempt=$((attempt + 1))

        echo "========================================" | tee -a "$LOG_FILE"
        echo "[$(date)] Running $script (attempt $attempt of $((max_retries + 1)))" | tee -a "$LOG_FILE"
        echo "========================================" | tee -a "$LOG_FILE"

        # Note: yfinance calls in sp1500_database_technical.py now use a 60s
        # per-request timeout, so individual hung tickers cannot block forever.
        if "$VENV_PYTHON" "$script_path" 2>&1 | tee -a "$LOG_FILE"; then
            echo "[$(date)] $script completed successfully" | tee -a "$LOG_FILE"
            return 0
        else
            local exit_code=$?
            echo "[$(date)] $script failed on attempt $attempt (exit code $exit_code)" | tee -a "$LOG_FILE"
            if [ "$attempt" -le "$max_retries" ]; then
                echo "[$(date)] Retrying in 10 seconds..." | tee -a "$LOG_FILE"
                sleep 10
            fi
        fi
    done

    echo "[$(date)] $script failed after $((max_retries + 1)) attempts" | tee -a "$LOG_FILE"
    return 1
}

# Main execution
echo "========================================" | tee -a "$LOG_FILE"
echo "[$(date)] Starting database update batch" | tee -a "$LOG_FILE"
echo "[$(date)] Log: $LOG_FILE" | tee -a "$LOG_FILE"
echo "========================================" | tee -a "$LOG_FILE"

FAILED_SCRIPTS=()
SUCCESS_COUNT=0

for script in "${SCRIPTS[@]}"; do
    if run_script "$script"; then
        SUCCESS_COUNT=$((SUCCESS_COUNT + 1))
    else
        FAILED_SCRIPTS+=("$script")
        echo "[$(date)] Stopping due to failure in $script" | tee -a "$LOG_FILE"
        break
    fi
done

# Summary
echo "" | tee -a "$LOG_FILE"
echo "========================================" | tee -a "$LOG_FILE"
echo "[$(date)] Batch complete: $SUCCESS_COUNT/${#SCRIPTS[@]} succeeded" | tee -a "$LOG_FILE"
echo "========================================" | tee -a "$LOG_FILE"

# Capture AAPL max date as a freshness proxy
AAPL_MAX_DATE=$("$VENV_PYTHON" - <<'PY' 2>/dev/null
import os
os.environ.setdefault('DB_PASSWORD', 'sarina00')
os.environ.setdefault('DB_HOST', '127.0.0.1')
os.environ.setdefault('DB_PORT', '5431')
os.environ.setdefault('DB_NAME', 'sp1500_1d')
from sqlalchemy import create_engine, text
try:
    engine = create_engine('postgresql://postgres:sarina00@127.0.0.1:5431/sp1500_1d')
    with engine.connect() as conn:
        result = conn.execute(text('SELECT MAX("Date") FROM aapl')).fetchone()
        print(result[0].strftime('%Y-%m-%d') if result and result[0] else 'unknown')
except Exception as e:
    print(f'error:{e}')
PY
)
[ -z "$AAPL_MAX_DATE" ] && AAPL_MAX_DATE="unknown"
echo "[$(date)] AAPL max date captured: $AAPL_MAX_DATE" | tee -a "$LOG_FILE"

# Notify and write status
# Clean up PID file on exit
trap 'rm -f "$PID_FILE"' EXIT

if [ ${#FAILED_SCRIPTS[@]} -eq 0 ]; then
    send_notification "Database Update" "All ${#SCRIPTS[@]} scripts completed (AAPL: $AAPL_MAX_DATE)"
    write_status "success" "All ${#SCRIPTS[@]} scripts completed" "$AAPL_MAX_DATE"
else
    send_notification "Database Update Failed" "Failed: ${FAILED_SCRIPTS[*]} (AAPL: $AAPL_MAX_DATE)"
    write_status "failed" "Failed scripts: ${FAILED_SCRIPTS[*]}" "$AAPL_MAX_DATE"
    exit 1
fi

exit 0
