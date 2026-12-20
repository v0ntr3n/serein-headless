# serein-headless

Headless Discord channel listener built on [Serein](https://github.com/ViceVerse-cz/Serein): reuses its `discord-gateway`/`discord-api`/`client-core`/`model` crates, filters one target channel on the hot path, and emits single-line NDJSON. No token is included anywhere in this repository.

## Contents

- `serein-headless.service` — systemd unit (NDJSON to `/var/log/serein-headless.ndjson`, errors to journal).
- `serein-headless.env.example` — token + target guild/channel IDs.
- `install.sh` — creates the `serein` system user and state directory, installs binary/unit/log file, enables the service, and starts it once a saved QR session or a real token is in place.
- `apps/headless/` + `workspace.patch` — the source change, to rebuild or commit elsewhere.

## Deploy

Build the binary first (below), place it next to `install.sh` as `./serein-headless`, copy this directory to the VPS, then:

```sh
sudo ./install.sh
sudo -u serein /usr/local/bin/serein-headless --login-qr   # scan once with the Discord app
sudo systemctl start serein-headless
journalctl -u serein-headless -f
tail -f /var/log/serein-headless.ndjson
```

## QR login (no manual token)

First run, sign in by scanning a QR code; the session is saved and every later
start (including systemd restarts and reboots) reuses it — scan once, it runs
on the VPS from then on.

```sh
sudo -u serein /usr/local/bin/serein-headless --login-qr
# QR code + https://discord.com/ra/... URL appear on stderr; scan with the
# Discord mobile app and confirm. The listener starts immediately after.
sudo systemctl start serein-headless
```

On Windows, run `serein-headless-x86_64-windows.exe --login-qr` in a terminal;
the session is saved to `.\serein-headless.session` beside the working
directory (or `SESSION_FILE` if set).

Authentication precedence: `DISCORD_USER_TOKEN` if set, else the saved session
file, else QR sign-in. `--login-qr` (or `LOGIN_QR=1`) forces a fresh QR
sign-in and overwrites the saved session; `--logout` deletes it. Expired codes
renew automatically a few times. If Discord asks for a captcha, headless login
cannot solve it — retry later or use the env token.

The session file (`/var/lib/serein-headless/session` under systemd,
`SESSION_FILE` to override) contains the account token: **whoever can read it
has full account access**. It is written owner-only (0600) in a 0700 state
directory; keep it that way, never commit or share it. Deleting it
(`--logout`) or changing the Discord password revokes the saved session.

## Telegram forwarding (optional)

Set both variables in the env file to also forward every matched message to a
Telegram chat as plain text (content, embeds, attachment links). Leave both
empty to keep NDJSON-only output. Setting only one is a startup error.

```sh
TELEGRAM_BOT_TOKEN=<token from @BotFather>
TELEGRAM_CHAT_ID=<numeric chat id>
```

Setup:

1. Message [@BotFather](https://t.me/BotFather) on Telegram, send `/newbot`,
   and copy the bot token it gives you.
2. Open your new bot and send it `/start` — a bot cannot message you first.
3. Get your chat id: open
   `https://api.telegram.org/bot<TELEGRAM_BOT_TOKEN>/getUpdates` in a browser
   and read `result[0].message.chat.id`. For a group, add the bot to the group,
   send a message there, and read the (negative) group chat id the same way.
4. Put both values in `/etc/serein-headless.env` (mode 0600) and restart:
   `sudo systemctl restart serein-headless`.

Forwarding runs on its own bounded queue, so a slow Telegram API never delays
the NDJSON output; failures are logged to the journal without the bot token.

## Rebuild from source instead

In a clean Serein clone:

```sh
git apply /path/to/workspace.patch
cp -r /path/to/apps/headless apps/headless
cargo build --release -p serein-headless
```

Then copy `target/release/serein-headless` next to `install.sh` and deploy as above.

## Notes

- Verified before packaging: `cargo fmt --check`, `cargo check`, clippy `-D warnings`, and release build for `serein-headless` all passed; dependency tree has no GUI/audio/keyring/Wasm/SQLite crates.
- Not live-verified against Discord — no token was used.
- This is a 24/7 user-account session through an unofficial client: outside Discord's official bot API/ToS, and the account may be challenged or restricted. A dedicated account is safer.

## License

MIT OR Apache-2.0, same as Serein (see `LICENSE-MIT` and `LICENSE-APACHE`).
