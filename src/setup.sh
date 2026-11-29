#!/usr/bin/env bash
# ============================================================================
# Upwork Search Scraper - production setup for a FRESH Ubuntu server.
# Tested on Ubuntu 22.04 / 24.04 / 26.04. Idempotent - safe to re-run.
#
#   Upload this folder to the server, then:
#       bash setup.sh
#
# It installs: system deps + Google Chrome, Cloudflare WARP in SOCKS5 proxy
# mode (SSH stays on the native IP - never full tunnel), Xvfb + xdotool for
# the Cloudflare checkbox click, the Python venv, .env, the hourly cron job,
# and finishes with a live validation run.
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="${PROJECT_DIR:-$HOME/upwork}"
CRON_SCHEDULE="0 * * * *"
WARP_PROXY="socks5://127.0.0.1:1080"

say() { printf '\n\033[1;32m==> %s\033[0m\n' "$*"; }
die() { printf '\033[1;31mERROR: %s\033[0m\n' "$*" >&2; exit 1; }

command -v sudo >/dev/null 2>&1 || die "sudo is required for the setup"
[ "$(id -u)" -eq 0 ] && die "run as a normal sudo user, not root"

# --- 1. System packages ------------------------------------------------------
say "Updating system packages"
sudo apt-get update -y
sudo DEBIAN_FRONTEND=noninteractive apt-get upgrade -y

say "Installing base dependencies, Chrome deps, Xvfb + xdotool + Vulkan"
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y \
    curl wget unzip ca-certificates gnupg \
    python3 python3-venv python3-pip \
    xvfb xdotool fonts-liberation libnss3 libatk1.0-0 libatk-bridge2.0-0 \
    libcups2 libdbus-1-3 libexpat1 libfontconfig1 libgbm1 libgtk-3-0 \
    libnspr4 libxcomposite1 libxdamage1 libxkbcommon0 libxrandr2 \
    mesa-vulkan-drivers

if ! command -v google-chrome >/dev/null 2>&1; then
    say "Installing Google Chrome (stable)"
    wget -q https://dl.google.com/linux/direct/google-chrome-stable_current_amd64.deb -O /tmp/google-chrome.deb
    sudo apt-get install -y /tmp/google-chrome.deb
    rm -f /tmp/google-chrome.deb
fi
google-chrome --version

# --- 2. Cloudflare WARP (proxy mode ONLY - never full tunnel) ----------------
# The scraper routes ALL browser traffic through WARP so Upwork only ever sees
# a Cloudflare IP. Proxy mode keeps the routing table untouched, so your SSH
# session keeps working on the box's native IP while WARP is connected.
if ! command -v warp-cli >/dev/null 2>&1; then
    say "Installing Cloudflare WARP client"
    curl -fsSL https://pkg.cloudflareclient.com/pubkey.gpg | \
        sudo gpg --yes --dearmor -o /usr/share/keyrings/cloudflare-warp-archive-keyring.gpg
    CODENAME=$(. /etc/os-release && echo "$VERSION_CODENAME")
    # Cloudflare's repo may not carry a suite for the newest Ubuntu releases;
    # fall back to the last LTS ('noble' = 24.04) if needed.
    if ! curl -fsSI "https://pkg.cloudflareclient.com/dists/${CODENAME}/main/binary-amd64/Packages.gz" >/dev/null 2>&1; then
        echo "    (no suite for '${CODENAME}' - using noble)"
        CODENAME=noble
    fi
    echo "deb [signed-by=/usr/share/keyrings/cloudflare-warp-archive-keyring.gpg] https://pkg.cloudflareclient.com/ ${CODENAME} main" | \
        sudo tee /etc/apt/sources.list.d/cloudflare-client.list >/dev/null
    sudo apt-get update -y
    sudo apt-get install -y cloudflare-warp
fi

say "Registering WARP and switching to SOCKS5 proxy mode (port 1080)"
sudo warp-cli --accept-tos registration new 2>/dev/null || true
sudo warp-cli --accept-tos mode proxy 2>/dev/null || true
sudo warp-cli --accept-tos connect 2>/dev/null || true
sleep 3
sudo warp-cli --accept-tos status || true

# Let the hourly cron wrapper reconnect WARP without a password.
# Scoped to the warp-cli binary only - nothing else gains passwordless sudo.
if ! sudo -n true 2>/dev/null; then
    say "Adding passwordless sudo for warp-cli only (so cron can reconnect WARP)"
    echo "$USER ALL=(root) NOPASSWD: /usr/bin/warp-cli" | sudo tee /etc/sudoers.d/warp-cli >/dev/null
    sudo chmod 440 /etc/sudoers.d/warp-cli
    sudo visudo -cf /etc/sudoers.d/warp-cli
fi

echo "    WARP egress IP via proxy: $(curl -s --max-time 15 --socks5-hostname 127.0.0.1:1080 https://checkip.amazonaws.com)"

# --- 3. Project files + virtualenv -------------------------------------------
say "Setting up project in ${PROJECT_DIR}"
mkdir -p "$PROJECT_DIR"
if [ -f "$SCRIPT_DIR/upwork_search_scraper.py" ]; then
    cp -f "$SCRIPT_DIR/upwork_search_scraper.py" \
          "$SCRIPT_DIR/requirements.txt" \
          "$SCRIPT_DIR/run_hourly.sh" \
          "$SCRIPT_DIR/.env.example" \
          "$SCRIPT_DIR/SETUP.md" "$PROJECT_DIR/"
fi
cd "$PROJECT_DIR"

[ -d .venv ] || python3 -m venv .venv
.venv/bin/pip install --upgrade pip -q
.venv/bin/pip install -r requirements.txt -q
chmod +x run_hourly.sh

# --- 4. Environment file ------------------------------------------------------
if [ ! -f .env ]; then
    cp .env.example .env
    say "Created ${PROJECT_DIR}/.env from the example."
    echo "    >>> EDIT IT NOW:  nano ${PROJECT_DIR}/.env"
    echo "    >>> Fill in TURSO_DATABASE_URL, TURSO_AUTH_TOKEN and SLACK_WEBHOOK_URL"
    echo "    >>> Then re-run:  bash setup.sh   (or run the validation step manually)"
    exit 0
else
    say ".env already exists - leaving it untouched (keys present:)"
    grep -oE '^[A-Z_]+=' .env || true
fi
chmod 600 .env 2>/dev/null || true

# --- 5. Hourly cron ------------------------------------------------------------
say "Installing hourly cron job (${CRON_SCHEDULE})"
crontab -l 2>/dev/null | grep -v "upwork/run_hourly.sh" > /tmp/cron.new || true
grep -q "^PATH=" /tmp/cron.new 2>/dev/null || echo "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" >> /tmp/cron.new
echo "${CRON_SCHEDULE} ${PROJECT_DIR}/run_hourly.sh >> ${PROJECT_DIR}/cron.log 2>&1" >> /tmp/cron.new
crontab /tmp/cron.new
rm -f /tmp/cron.new
crontab -l

# --- 6. Validation run ----------------------------------------------------------
say "Validation run (takes ~2-3 min) - watch the Slack alert arrive"
cd "$PROJECT_DIR"
DISPLAY=:99 ./run_hourly.sh
echo "--- last lines of cron.log ---"
tail -6 cron.log
say "Done. Hourly runs land in ${PROJECT_DIR}/cron.log"
