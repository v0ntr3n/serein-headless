# serein-headless

Headless Discord channel listener built on [Serein](https://github.com/ViceVerse-cz/Serein): reuses its `discord-gateway`/`client-core`/`model` crates, filters one target channel on the hot path, and emits single-line NDJSON. No token is included anywhere in this repository.

## Contents

- `serein-headless.service` — systemd unit (NDJSON to `/var/log/serein-headless.ndjson`, errors to journal).
- `serein-headless.env.example` — token + target guild/channel IDs.
- `install.sh` — creates the `serein` system user, installs binary/unit/log file, enables the service, and only starts it once a real token is in place.
- `apps/headless/` + `workspace.patch` — the source change, to rebuild or commit elsewhere.

## Deploy

Build the binary first (below), place it next to `install.sh` as `./serein-headless`, copy this directory to the VPS, then:

```sh
sudo ./install.sh
sudoedit /etc/serein-headless.env   # replace REPLACE_ME, keep mode 0600
sudo systemctl start serein-headless
journalctl -u serein-headless -f
tail -f /var/log/serein-headless.ndjson
```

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
