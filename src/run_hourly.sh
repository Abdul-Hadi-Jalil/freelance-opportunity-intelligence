#!/usr/bin/env bash
# Hourly Upwork scraper runner - ensures WARP + an X display, then scrapes.
# Runs visible under Xvfb: headless never mounts Cloudflare's Turnstile widget.
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR" || exit 1

# Per-pass watchdog budgets (minutes). Healthy runs finish in ~10-35 min;
# the cap exists only to break hangs (e.g. a DB socket that never returns)
# so one stuck pass cannot hold the flock and block every future run.
SEARCH_MAX_MINUTES="${SEARCH_MAX_MINUTES:-20}"
DETAIL_MAX_MINUTES="${DETAIL_MAX_MINUTES:-30}"
# Alert about an overlapping run only once per OVERLAP_ALERT_AFTER_MIN window,
# instead of on every 30-min cron tick while a long (or hung) run is in flight.
OVERLAP_ALERT_AFTER_MIN="${OVERLAP_ALERT_AFTER_MIN:-30}"

# 0) Overlap guard: if the previous hourly run is still going, skip this one
#    (two Chrome instances would fight over the same Xvfb display + pointer).
#    flock releases automatically when the previous process exits, even on a
#    crash, so there is no stale-lock problem. The watchdog below guarantees
#    a hung run eventually exits, releasing the lock.
#    The lock file's mtime doubles as "last time we alerted about overlap":
#    flock itself never touches mtime, and we touch it when we take the lock
#    and again when we alert, so the alert fires once per window, not per tick.
exec 9>/tmp/upwork_run.lock
if ! flock -n 9; then
    now=$(date +%s)
    mtime=$(stat -c %Y /tmp/upwork_run.lock 2>/dev/null || echo "$now")
    age=$((now - mtime))
    if [ "$age" -ge $((OVERLAP_ALERT_AFTER_MIN * 60)) ]; then
        .venv/bin/python run_health.py alert "⚠️ Upwork health: skipped run - previous run still in progress (overlap)."
        touch /tmp/upwork_run.lock
    fi
    exit 0
fi
touch /tmp/upwork_run.lock

# run_with_timeout MINUTES CMD... - run CMD in its own session; if it is still
# alive after MINUTES, TERM (then KILL) its whole process tree (python ->
# chromedriver -> chrome) and return 124. Without setsid the browser could
# survive the kill and hold the Xvfb display hostage.
kill_tree() { # PID SIGNAL
    kill "-$2" -- "-$1" 2>/dev/null || kill "-$2" "$1" 2>/dev/null
}
run_with_timeout() {
    local limit_min="$1"; shift
    setsid "$@" &
    local cmd_pid=$!
    local limit=$((limit_min * 60)) waited=0
    while kill -0 "$cmd_pid" 2>/dev/null; do
        sleep 10
        waited=$((waited + 10))
        if [ "$waited" -ge "$limit" ]; then
            echo "$(date '+%F %T') watchdog: pass exceeded ${limit_min}m - killing process tree (pid $cmd_pid)"
            kill_tree "$cmd_pid" TERM
            sleep 10
            kill_tree "$cmd_pid" KILL
            wait "$cmd_pid" 2>/dev/null
            return 124
        fi
    done
    wait "$cmd_pid"
}

# 0.5) Deploy the latest code from GitHub (read-only deploy key). A failed
# pull is logged but never blocks the run - the current code stays in place.
if ! git pull --ff-only origin main >/dev/null 2>&1; then
    echo "$(date '+%F %T') git pull failed - continuing with current code"
fi

# 1) WARP must be up - all browser traffic goes through its SOCKS5 proxy.
#    checkip.amazonaws.com instead of api.ipify.org: ipify rate-limits (HTTP
#    429) shared WARP egress IPs, which made a healthy WARP look dead and
#    triggered pointless reconnects every run.
if ! curl -s --max-time 10 --socks5-hostname 127.0.0.1:1080 https://checkip.amazonaws.com >/dev/null 2>&1; then
    echo "$(date '+%F %T') WARP proxy not responding - attempting reconnect"
    sudo warp-cli --accept-tos connect >/dev/null 2>&1 || true
    sleep 5
fi

# 2) X display for the Cloudflare checkbox click (real X11 pointer via xdotool).
if ! pgrep -f "Xvfb :99" >/dev/null 2>&1; then
    (Xvfb :99 -screen 0 1920x1080x24 >/tmp/xvfb.log 2>&1 &)
    sleep 2
fi

# 2.5) Reclaim /tmp space leaked by Chrome temp profiles from crashed or
#      watchdog-killed runs (they are not always auto-removed). Only dirs
#      older than a day that look like Chrome profiles (contain Default/)
#      are deleted, so anything another process created stays untouched.
#      /tmp is tmpfs here - when it fills, Chrome misbehaves and OOMs follow.
find /tmp -maxdepth 1 -name 'tmp*' -type d -mmin +1440 -exec sh -c \
    '[ -d "$1/Default" ] && rm -rf "$1"' _ {} \; 2>/dev/null || true

# 3) Scrape search results, alert immediately, then scrape details.
#    The search scraper sends its own alert as soon as the search pass ends;
#    the slower detail scraper sends a separate alert when its pass completes.
#    Each pass runs under the watchdog: a hang is killed at its budget and
#    recorded as a failure (rc 124) instead of blocking all future runs.
SEARCH_REPORT="/tmp/upwork_search_report.json"
# Clear any stale report from a previous run so the diagnostic artifact always
# belongs to this search pass.
rm -f "$SEARCH_REPORT"
DISPLAY=:99 run_with_timeout "$SEARCH_MAX_MINUTES" .venv/bin/python upwork_search_scraper.py --visible --report-file "$SEARCH_REPORT"
search_rc=$?
if [ "$search_rc" -eq 124 ]; then
    .venv/bin/python run_health.py alert "⚠️ Upwork watchdog: search pass exceeded ${SEARCH_MAX_MINUTES}m and was killed."
fi
# Detail pass runs even if the search pass failed - it independently picks
# every job_search_results row whose details are still missing. Uncapped job
# count so a job that matched a profile in the search alert gets its details
# (and thus a proposal) in the SAME run, not delayed to a later one. A killed
# detail pass is self-healing: unfinished rows are retried next run.
DISPLAY=:99 run_with_timeout "$DETAIL_MAX_MINUTES" .venv/bin/python upwork_detail_scraper.py --visible --max-jobs 0
detail_rc=$?
if [ "$detail_rc" -eq 124 ]; then
    .venv/bin/python run_health.py alert "⚠️ Upwork watchdog: detail pass exceeded ${DETAIL_MAX_MINUTES}m and was killed; remaining jobs retry next run."
fi
# Generate proposals only for jobs from this exact search pass that had a
# profile match at or above the configured threshold and now have successful
# details. The generator is fail-open for scraping health: its failure is
# logged but does not change the search/detail exit status.
if [ "$search_rc" -eq 0 ] && [ -s "$SEARCH_REPORT" ]; then
    .venv/bin/python generate_proposals.py --job-ids-file "$SEARCH_REPORT"
    proposal_rc=$?
else
    proposal_rc=0
fi

# 4) Health tracking: consecutive-failure counters, alerted separately per
#    scraper after HEALTH_FAILURE_THRESHOLD (default 3) failures in a row.
#    A watchdog kill (rc 124) counts as a failure, so repeated hangs surface
#    through the existing consecutive-failure alerts too.
.venv/bin/python run_health.py record search "$search_rc"
.venv/bin/python run_health.py record detail "$detail_rc"
.venv/bin/python run_health.py record proposal "$proposal_rc"
# Backlog-growth warning: alerts once when pending-detail jobs cross the
# BACKLOG_ALERT_THRESHOLD (default 50), i.e. failures outpacing retries.
.venv/bin/python run_health.py backlog

# 5) Combined exit code (0 only if both passes succeeded) -> cron.log.
[ "$search_rc" -eq 0 ] && [ "$detail_rc" -eq 0 ] && [ "$proposal_rc" -eq 0 ]
