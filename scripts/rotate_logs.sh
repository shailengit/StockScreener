#!/bin/bash
# Rotate oversized StockScreener logs so launchd does not choke on multi-GB files.
# Keeps the last 14 daily update logs and the last 30 intraday logs.
# Compresses removed logs into monthly archives.

set -euo pipefail

LOG_DIR="$HOME/Library/Logs/StockScreener"
ARCHIVE_DIR="$LOG_DIR/archives"
mkdir -p "$ARCHIVE_DIR"

cd "$LOG_DIR"

# Archive launchd aggregate logs if they exceed 500 MB
for f in launchd.out.log launchd.err.log intraday-launchd.out.log intraday-launchd.err.log; do
    if [ -f "$f" ]; then
        size=$(stat -f%z "$f" 2>/dev/null || stat -c%s "$f" 2>/dev/null || echo 0)
        if [ "$size" -gt 524288000 ]; then  # 500 MB
            stamp=$(date +%Y%m%d_%H%M%S)
            mv "$f" "$ARCHIVE_DIR/${f%.log}_${stamp}.log"
            gzip "$ARCHIVE_DIR/${f%.log}_${stamp}.log"
            touch "$f"
        fi
    fi
done

# Keep only the newest 14 daily update logs, archive the rest
ls -1t update_*.log 2>/dev/null | tail -n +15 | while read -r f; do
    mv "$f" "$ARCHIVE_DIR/"
    gzip -f "$ARCHIVE_DIR/$f" 2>/dev/null || true
done

# Keep only the newest 30 intraday logs
ls -1t intraday_update_*.log 2>/dev/null | tail -n +31 | while read -r f; do
    mv "$f" "$ARCHIVE_DIR/"
    gzip -f "$ARCHIVE_DIR/$f" 2>/dev/null || true
done

# Keep only the newest 30 freshness check logs
ls -1t freshness_check_*.log 2>/dev/null | tail -n +31 | while read -r f; do
    mv "$f" "$ARCHIVE_DIR/"
    gzip -f "$ARCHIVE_DIR/$f" 2>/dev/null || true
done

# Clean archives older than 90 days
find "$ARCHIVE_DIR" -type f -mtime +90 -delete

echo "[$(date)] Log rotation complete"
