#!/usr/bin/env bash
# Install serein-headless on a Debian/Ubuntu VPS. Run as root from this bundle directory.
# It does NOT start the service until /etc/serein-headless.env contains a real token.
set -euo pipefail
cd "$(dirname "$0")"

id serein >/dev/null 2>&1 || useradd --system --no-create-home --shell /usr/sbin/nologin serein
install -m 0755 serein-headless /usr/local/bin/serein-headless
install -m 0644 serein-headless.service /etc/systemd/system/serein-headless.service
touch /var/log/serein-headless.ndjson
chown serein:serein /var/log/serein-headless.ndjson
chmod 0640 /var/log/serein-headless.ndjson

if [ ! -f /etc/serein-headless.env ]; then
	install -m 0600 -o serein -g serein serein-headless.env.example /etc/serein-headless.env
	echo "Created /etc/serein-headless.env — edit it and replace REPLACE_ME with the token."
fi

systemctl daemon-reload
systemctl enable serein-headless

if grep -q 'REPLACE_ME' /etc/serein-headless.env; then
	echo "Not starting: token still REPLACE_ME in /etc/serein-headless.env"
	echo "After editing it, run: systemctl start serein-headless && journalctl -u serein-headless -f"
else
	systemctl restart serein-headless
	echo "Started. Logs: journalctl -u serein-headless -f"
	echo "Messages: tail -f /var/log/serein-headless.ndjson"
fi
