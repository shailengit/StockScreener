#!/bin/bash

# Intraday (1-Minute) Database Update Wrapper
# Runs the sp1500_database_intraday.py script with logging and notification.
# Scheduled daily at 8:00 AM via launchd.

# Configuration
SCRIPT_DIR="/Users/shailendrakaushik/Documents/Python/AlgoTrading/StockScreener_2"
LOG_DIR="$HOME/Library/Logs/StockScreener"
VENV_PYTHON="$SCRIPT_DIR/venv/bin/python"
SCRIPT="sp1500_database_intraday.py"

# Create log directory if it doesn't exist
mkdir -p "$LOG_DIR"

# Generate timestamp for log file
TIMESTAMP=$(date +"%Y-%m-%d_%H-%M-%S")
LOG_FILE="$LOG_DIR/intraday_update_$TIMESTAMP.log"

# Send macOS notification
send_notification() {
    local title="$1"
    local message="$2"
    osascript -e "display notification \"$message\" with title \"$title\""
}

echo "========================================" | tee -a "$LOG_FILE"
echo "[$(date)] Starting intraday (1m) database update" | tee -a "$LOG_FILE"
echo "========================================" | tee -a "$LOG_FILE"

# Run the script
if "$VENV_PYTHON" "$SCRIPT_DIR/$SCRIPT" 2>&1 | tee -a "$LOG_FILE"; then
    echo "[$(date)] Intraday update completed successfully" | tee -a "$LOG_FILE"
    send_notification "Intraday DB Updated" "SP1500 1-minute data refreshed"
    exit 0
else
    echo "[$(date)] Intraday update FAILED" | tee -a "$LOG_FILE"
    send_notification "Intraday DB Update FAILED" "Check logs: $LOG_FILE"
    exit 1
fi
