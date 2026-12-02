# Database Scheduler Installation (hardened)

These LaunchAgents keep the shared `sp1500_1d` OHLCV database current.

## Files

| File | Purpose |
|------|---------|
| `com.stockscreener.db-updater.plist` | Runs full daily update at **18:00** and on login/reboot |
| `com.stockscreener.freshness-monitor.plist` | Checks OHLCV freshness at **09:00 and 12:00**; triggers update if stale |
| `com.stockscreener.log-rotator.plist` | Rotates oversized logs at **03:00** daily |
| `run_db_updates_hardened.sh` | Hardened wrapper that writes a status file and alerts on failure |
| `check_data_freshness.sh` | Detects stale data and triggers the update |
| `rotate_logs.sh` | Archives and compresses old logs |

## Install / reload

```bash
# Link plists into LaunchAgents
ln -sf /Users/shailendrakaushik/Documents/Python/AlgoTrading/StockScreener_2/scripts/com.stockscreener.db-updater.plist \
       ~/Library/LaunchAgents/
ln -sf /Users/shailendrakaushik/Documents/Python/AlgoTrading/StockScreener_2/scripts/com.stockscreener.freshness-monitor.plist \
       ~/Library/LaunchAgents/
ln -sf /Users/shailendrakaushik/Documents/Python/AlgoTrading/StockScreener_2/scripts/com.stockscreener.log-rotator.plist \
       ~/Library/LaunchAgents/

# Load / reload
launchctl unload ~/Library/LaunchAgents/com.stockscreener.db-updater.plist 2>/dev/null || true
launchctl unload ~/Library/LaunchAgents/com.stockscreener.freshness-monitor.plist 2>/dev/null || true
launchctl unload ~/Library/LaunchAgents/com.stockscreener.log-rotator.plist 2>/dev/null || true

launchctl load ~/Library/LaunchAgents/com.stockscreener.db-updater.plist
launchctl load ~/Library/LaunchAgents/com.stockscreener.freshness-monitor.plist
launchctl load ~/Library/LaunchAgents/com.stockscreener.log-rotator.plist

# Verify
launchctl list | grep stockscreener
```

Expected output (when no job is currently running):
```
-  0  com.stockscreener.db-updater
-  0  com.stockscreener.freshness-monitor
-  0  com.stockscreener.intraday-updater
-  0  com.stockscreener.log-rotator
```

## Manual commands

```bash
# Trigger daily update now
launchctl start com.stockscreener.db-updater

# Check freshness now
/Users/shailendrakaushik/Documents/Python/AlgoTrading/StockScreener_2/scripts/check_data_freshness.sh

# Rotate logs now
/Users/shailendrakaushik/Documents/Python/AlgoTrading/StockScreener_2/scripts/rotate_logs.sh
```

## Logs

```bash
ls -lt ~/Library/Logs/StockScreener/update_*.log | head
ls -lt ~/Library/Logs/StockScreener/freshness_check_*.log | head
cat ~/Library/Logs/StockScreener/db_update_status.json
```

## Why this is more reliable than the old setup

1. **No `osascript` wrapper.** The old plist ran `osascript -e 'do shell script ... &'`, which was fragile and caused exit code 78 after reboots.
2. **Runs on login/reboot.** `RunAtLoad=true` catches up after the Mac restarts.
3. **Freshness monitor.** A separate agent checks twice daily and triggers an update if data is more than 2 trading days old.
4. **Status file.** Every run writes `~/Library/Logs/StockScreener/db_update_status.json` so you can verify freshness at a glance.
5. **Log rotation.** Prevents the 2 GB `intraday-launchd.out.log` files that can slow down or confuse launchd.
