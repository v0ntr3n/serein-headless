#!/usr/bin/env bash
# Install serein-headless on a Debian/Ubuntu VPS. Run as root from this bundle directory.
# It starts the service once either a saved QR session exists or the env file
# contains a real token; otherwise it prints the one-time QR login command.
set -euo pipefail
cd "$(dirname "$0")"

id serein >/dev/null 2>&1 || useradd --system --no-create-home --shell /usr/sbin/nologin serein
install -m 0755 serein-headless /usr/local/bin/serein-headless
install -m 0644 serein-headless.service /etc/systemd/system/serein-headless.service
touch /var/log/serein-headless.ndjson
chown serein:serein /var/log/serein-headless.ndjson
chmod 0640 /var/log/serein-headless.ndjson

install -d -m 0700 -o serein -g serein /var/lib/serein-headless
if [ ! -f /etc/serein-headless.env ]; then
	install -m 0600 -o serein -g serein serein-headless.env.example /etc/serein-headless.env
	echo "Created /etc/serein-headless.env — QR login needs no token; Telegram/target IDs are optional edits."
fi

systemctl daemon-reload
systemctl enable serein-headless

if [ -f /var/lib/serein-headless/session ] || grep -Eq '^DISCORD_USER_TOKEN=.+' /etc/serein-headless.env; then
	systemctl restart serein-headless
	echo "Started. Logs: journalctl -u serein-headless -f"
	echo "Messages: tail -f /var/log/serein-headless.ndjson"
else
	echo "Not starting yet: no saved QR session and no DISCORD_USER_TOKEN."
	echo "Sign in once by QR (scan with the Discord app), then start:"
	echo "  sudo -u serein /usr/local/bin/serein-headless --login-qr"
	echo "  systemctl start serein-headless && journalctl -u serein-headless -f"
fi
