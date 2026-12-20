//! Headless listener for one Discord channel, built on Serein's existing Gateway session.
//!
//! Authentication, in precedence order: `DISCORD_USER_TOKEN` from the environment, a
//! saved session file, or QR sign-in (`--login-qr` / `LOGIN_QR=1` forces it; the scanned
//! session is saved so restarts need no scan). Tokens are never logged. Other
//! configuration is environment-only: the optional `TARGET_GUILD_ID` /
//! `TARGET_CHANNEL_ID` overrides, and optional Telegram forwarding via
//! `TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID` (both or neither; the bot token is never
//! logged). Matching messages are written to stdout as one NDJSON record per line;
//! status, errors and the QR code go to stderr. If Discord answers the QR exchange
//! with a captcha, it is shown to the owner on a one-shot localhost page (see
//! `CAPTCHA_PORT`) to solve in a browser; it is never solved automatically.

use client_core::{
	Event,
	auth::SessionSecret,
	captcha::{Challenge, Solution, Solved},
};
use discord_api::login::{Exchange, LoginApi};
use discord_gateway::remote_auth::{Progress, RemoteAuth, Stop};
use model::{AccountKind, Message};
use serde::Serialize;
use std::{
	env, fs,
	io::Write as _,
	path::{Path, PathBuf},
	process::ExitCode,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
	time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
	io::AsyncWriteExt,
	sync::{mpsc, watch},
};

const DEFAULT_GUILD_ID: u64 = 1_457_906_097_682_645_187;
const DEFAULT_CHANNEL_ID: u64 = 1_457_908_487_089_815_759;
/// Bounded so a stalled stdout consumer can never grow memory without limit; overflow is
/// dropped and reported on stderr instead of blocking the Gateway event sink.
const QUEUE_CAPACITY: usize = 1024;

struct TelegramConfig {
	bot_token: String,
	chat_id: i64,
}

struct Config {
	guild_id: u64,
	channel_id: u64,
	telegram: Option<TelegramConfig>,
	captcha_port: u16,
}

/// Telegram forwarding is opt-in: both variables set enables it, neither keeps the
/// NDJSON-only behaviour, and exactly one is a configuration error.
fn parse_telegram_config(
	bot_token: Option<String>,
	chat_id: Option<String>,
) -> Result<Option<TelegramConfig>, String> {
	let bot_token = bot_token.filter(|value| !value.trim().is_empty());
	let chat_id = chat_id.filter(|value| !value.trim().is_empty());
	match (bot_token, chat_id) {
		(None, None) => Ok(None),
		(Some(bot_token), Some(chat_id)) => {
			let chat_id = chat_id
				.trim()
				.parse::<i64>()
				.ok()
				.filter(|id| *id != 0)
				.ok_or_else(|| "TELEGRAM_CHAT_ID must be a non-zero numeric chat ID".to_owned())?;
			Ok(Some(TelegramConfig {
				bot_token: bot_token.trim().to_owned(),
				chat_id,
			}))
		}
		_ => Err(
			"TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID must be set together (or both unset)"
				.to_owned(),
		),
	}
}

fn telegram_config_from_env() -> Result<Option<TelegramConfig>, String> {
	let read = |name: &str| match env::var(name) {
		Err(env::VarError::NotPresent) => Ok(None),
		Err(env::VarError::NotUnicode(_)) => Err(format!("{name} is not valid Unicode")),
		Ok(value) => Ok(Some(value)),
	};
	parse_telegram_config(read("TELEGRAM_BOT_TOKEN")?, read("TELEGRAM_CHAT_ID")?)
}

fn parse_id(name: &str, default: u64) -> Result<u64, String> {
	match env::var(name) {
		Err(env::VarError::NotPresent) => Ok(default),
		Err(env::VarError::NotUnicode(_)) => Err(format!("{name} is not valid Unicode")),
		Ok(value) => value
			.trim()
			.parse::<u64>()
			.ok()
			.filter(|id| *id != 0)
			.ok_or_else(|| format!("{name} must be a non-zero numeric Discord ID")),
	}
}

const USAGE: &str = "usage: serein-headless [--login-qr | --logout]\n\
	--login-qr  sign in by QR code now and save the session for restarts\n\
	--logout    delete the saved session file and exit\n\
	environment: DISCORD_USER_TOKEN, LOGIN_QR=1, SESSION_FILE, TARGET_GUILD_ID,\n\
	TARGET_CHANNEL_ID, TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID, CAPTCHA_PORT";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
	Run { force_qr: bool },
	Logout,
	Help,
}

fn parse_args<I: Iterator<Item = String>>(args: I) -> Result<Action, String> {
	let mut action = Action::Run { force_qr: false };
	for arg in args {
		let next = match arg.as_str() {
			"--login-qr" => Action::Run { force_qr: true },
			"--logout" => Action::Logout,
			"--help" | "-h" => Action::Help,
			other => return Err(format!("unknown argument {other:?}\n{USAGE}")),
		};
		if action != (Action::Run { force_qr: false }) && next != action {
			return Err(format!("conflicting arguments\n{USAGE}"));
		}
		action = next;
	}
	Ok(action)
}

fn parse_login_qr(value: Option<&str>) -> Result<bool, String> {
	match value.map(str::trim) {
		None | Some("" | "0" | "false" | "no" | "off") => Ok(false),
		Some("1" | "true" | "yes" | "on") => Ok(true),
		Some(_) => Err("LOGIN_QR must be 1/true/yes/on or 0/false/no/off".to_owned()),
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AuthSource {
	EnvToken,
	SessionFile,
	Qr,
}

/// Precedence: a forced QR sign-in wins, then the environment token, then the saved
/// session, and only then an interactive QR sign-in.
fn select_auth(force_qr: bool, env_token: bool, session_file: bool) -> AuthSource {
	if force_qr {
		AuthSource::Qr
	} else if env_token {
		AuthSource::EnvToken
	} else if session_file {
		AuthSource::SessionFile
	} else {
		AuthSource::Qr
	}
}

/// `SESSION_FILE` wins; under systemd the state directory is next; otherwise the
/// working directory, so a manual first run saves beside wherever it was started.
fn session_path_from(session_file: Option<&str>, state_directory: Option<&str>) -> PathBuf {
	if let Some(path) = session_file.map(str::trim).filter(|path| !path.is_empty()) {
		return PathBuf::from(path);
	}
	if let Some(dir) = state_directory
		.and_then(|dirs| dirs.split(':').next())
		.map(str::trim)
		.filter(|dir| !dir.is_empty())
	{
		return Path::new(dir).join("session");
	}
	PathBuf::from("serein-headless.session")
}

fn session_path() -> Result<PathBuf, String> {
	let read = |name: &str| match env::var(name) {
		Err(env::VarError::NotPresent) => Ok(None),
		Err(env::VarError::NotUnicode(_)) => Err(format!("{name} is not valid Unicode")),
		Ok(value) => Ok(Some(value)),
	};
	Ok(session_path_from(
		read("SESSION_FILE")?.as_deref(),
		read("STATE_DIRECTORY")?.as_deref(),
	))
}

fn load_session(path: &Path) -> Result<SessionSecret, String> {
	let invalid = || {
		format!(
			"saved session in {} is unreadable or invalid; run with --logout to delete it, \
			 or --login-qr to sign in again",
			path.display()
		)
	};
	let token = fs::read_to_string(path).map_err(|_| invalid())?;
	SessionSecret::from_owner_input(token.trim().to_owned()).map_err(|_| invalid())
}

/// Atomic (temp file + rename), owner-only on Unix. The file holds the raw token:
/// whoever can read it owns the account, so it is never written world-readable.
fn save_session(path: &Path, secret: &SessionSecret) -> std::io::Result<()> {
	if let Some(parent) = path
		.parent()
		.filter(|parent| !parent.as_os_str().is_empty())
	{
		fs::create_dir_all(parent)?;
		#[cfg(unix)]
		{
			use std::os::unix::fs::PermissionsExt as _;
			let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
		}
	}
	let temp = path.with_extension(format!("tmp{}", std::process::id()));
	let write = || -> std::io::Result<()> {
		let mut options = fs::OpenOptions::new();
		options.write(true).create(true).truncate(true);
		#[cfg(unix)]
		{
			use std::os::unix::fs::OpenOptionsExt as _;
			options.mode(0o600);
		}
		let mut file = options.open(&temp)?;
		file.write_all(secret.expose().as_bytes())?;
		file.write_all(b"\n")?;
		file.sync_all()
	};
	if let Err(error) = write() {
		let _ = fs::remove_file(&temp);
		return Err(error);
	}
	// Windows rename cannot replace an existing file; Unix rename can and must, so the
	// old session is never briefly missing there.
	#[cfg(not(unix))]
	let _ = fs::remove_file(path);
	fs::rename(&temp, path).inspect_err(|_| {
		let _ = fs::remove_file(&temp);
	})
}

/// Terminal QR: two module rows per text row via half blocks, four-module quiet zone.
/// Dark modules are full/half blocks; the caller paints black-on-white with ANSI so the
/// code scans regardless of the terminal theme.
fn render_qr(url: &str) -> Result<Vec<String>, String> {
	let code = qrcodegen::QrCode::encode_text(url, qrcodegen::QrCodeEcc::Medium)
		.map_err(|_| "could not render the QR code".to_owned())?;
	let size = code.size();
	let quiet = 4;
	let module =
		|x: i32, y: i32| (0..size).contains(&x) && (0..size).contains(&y) && code.get_module(x, y);
	let mut lines = Vec::new();
	let mut y = -quiet;
	while y < size + quiet {
		let mut line = String::new();
		for x in -quiet..size + quiet {
			line.push(match (module(x, y), module(x, y + 1)) {
				(true, true) => '\u{2588}',
				(true, false) => '\u{2580}',
				(false, true) => '\u{2584}',
				(false, false) => ' ',
			});
		}
		lines.push(line);
		y += 2;
	}
	Ok(lines)
}

fn show_qr(url: &str) {
	eprintln!("serein-headless: scan this QR code with the Discord app to sign in:");
	match render_qr(url) {
		Ok(lines) => {
			for line in lines {
				eprintln!("\x1b[47m\x1b[30m{line}\x1b[0m");
			}
		}
		Err(message) => eprintln!("serein-headless: {message}"),
	}
	eprintln!("serein-headless: or open {url}");
	eprintln!("serein-headless: waiting for scan...");
}

/// `CAPTCHA_PORT` picks the localhost port for the one-shot captcha page; unset or
/// `0` asks the OS for an ephemeral port. Validated before any QR scan so a typo
/// fails fast instead of after the phone approval.
fn parse_captcha_port(value: Option<&str>) -> Result<u16, String> {
	match value.map(str::trim) {
		None | Some("") => Ok(0),
		Some(value) => value.parse::<u16>().map_err(|_| {
			"CAPTCHA_PORT must be a port number from 0 to 65535 (0 picks a free port)".to_owned()
		}),
	}
}

fn captcha_port_from_env() -> Result<u16, String> {
	match env::var("CAPTCHA_PORT") {
		Err(env::VarError::NotPresent) => parse_captcha_port(None),
		Err(env::VarError::NotUnicode(_)) => Err("CAPTCHA_PORT is not valid Unicode".to_owned()),
		Ok(value) => parse_captcha_port(Some(&value)),
	}
}

/// Bounds for the hand-rolled HTTP server: headers and body each fit in 16 KiB
/// (a captcha solution is at most 8 KiB, so this leaves ample room).
const CAPTCHA_HTTP_LIMIT: usize = 16 * 1024;

const CAPTCHA_CSP: &str = "default-src 'none'; \
	script-src 'unsafe-inline' https://hcaptcha.com https://*.hcaptcha.com; \
	frame-src https://hcaptcha.com https://*.hcaptcha.com; \
	connect-src 'self' https://hcaptcha.com https://*.hcaptcha.com; \
	style-src 'unsafe-inline' https://hcaptcha.com https://*.hcaptcha.com; \
	img-src data: https://hcaptcha.com https://*.hcaptcha.com; \
	base-uri 'none'; form-action 'none'";

/// The page the owner opens to solve Discord's hCaptcha challenge themselves.
/// Mirrors the desktop captcha page (`crates/platform/src/captcha.html`/`.js`):
/// explicit render, `setData` for rqdata, execute-on-click when invisible, and the
/// same solution length/charset validation. The only difference is delivery: the
/// solution is POSTed back to this same capability path instead of over IPC.
/// Challenge material reaches the page only as JSON with `<` escaped, so it can
/// never break out of the inline script element.
fn captcha_page(sitekey: &str, rqdata: Option<&str>, invisible: bool) -> String {
	let config = serde_json::json!({
		"sitekey": sitekey,
		"rqdata": rqdata,
		"invisible": invisible,
	})
	.to_string()
	.replace('<', "\\u003c")
	.replace('>', "\\u003e")
	.replace('&', "\\u0026")
	.replace('\u{2028}', "\\u2028")
	.replace('\u{2029}', "\\u2029");
	format!(
		r#"<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="{CAPTCHA_CSP}">
<title>Discord verification</title>
<style>
:root{{color-scheme:dark}}*{{box-sizing:border-box}}body{{margin:0;background:#1e1f22;color:#f2f3f5;font:15px system-ui,sans-serif}}main{{min-height:100vh;display:flex;flex-direction:column;align-items:center;padding:32px 12px;gap:18px}}h1{{font-size:20px;margin:0}}#status{{margin:0;text-align:center;line-height:1.5;max-width:440px}}#captcha{{min-height:78px}}button{{border:0;border-radius:8px;background:#5865f2;color:white;padding:10px 18px;font:inherit;cursor:pointer}}button:focus-visible{{outline:3px solid #8ea1ff;outline-offset:3px}}.note{{color:#b5bac1;font-size:13px;max-width:440px;text-align:center;line-height:1.5;margin:0}}
</style></head><body><main>
<h1>Discord verification</h1>
<p id="status" role="status" aria-live="polite">Loading secure verification…</p>
<div id="captcha"></div>
<button id="verify" hidden>Start verification</button>
<p class="note">Discord asked for this check during QR sign-in. Solve it here and sign-in continues on the server. If the widget refuses to load, hCaptcha may be rejecting this non-Discord page origin; close this tab and retry sign-in later.</p>
</main>
<script>
(() => {{
  "use strict";
  const config = {config};
  let widget = null;
  let sending = false;
  const status = document.getElementById("status");
  const button = document.getElementById("verify");
  function reset(message) {{
    sending = false;
    status.textContent = message;
    try {{ if (widget !== null) window.hcaptcha.reset(widget); }} catch (_) {{}}
    if (config.invisible) button.hidden = false;
  }}
  function submit(value) {{
    if (typeof value !== "string" || value.length < 1 || value.length > 8192 || !/^[\x21-\x7e]+$/.test(value)) {{
      reset("Verification returned an invalid result. Please try again.");
      return;
    }}
    if (sending) return;
    sending = true;
    button.hidden = true;
    status.textContent = "Verified. Sending the result back to the server…";
    fetch(location.pathname, {{
      method: "POST",
      headers: {{"Content-Type": "application/json"}},
      body: JSON.stringify({{solution: value}})
    }}).then(response => {{
      if (response.ok) {{
        status.textContent = "Done. Sign-in is continuing on the server; you can close this tab.";
      }} else {{
        reset("The server did not accept that result. Please try again.");
      }}
    }}).catch(() => reset("Could not reach the server. Check the SSH tunnel and try again."));
  }}
  window.sereinCaptchaLoaded = () => {{
    try {{
      widget = window.hcaptcha.render("captcha", {{
        sitekey: config.sitekey,
        theme: "dark",
        size: config.invisible ? "invisible" : (window.innerWidth < 330 ? "compact" : "normal"),
        callback: submit,
        "expired-callback": () => reset("Verification expired. Please complete it again."),
        "chalexpired-callback": () => reset("Verification expired. Please complete it again."),
        "error-callback": () => reset("Verification hit an error. Please try again.")
      }});
      if (config.rqdata) window.hcaptcha.setData(widget, {{rqdata: config.rqdata}});
      status.textContent = config.invisible
        ? "Press the button to start verification."
        : "Complete the check below to finish signing in.";
      if (config.invisible) {{
        button.hidden = false;
        button.addEventListener("click", () => {{
          try {{
            if (config.rqdata) window.hcaptcha.setData(widget, {{rqdata: config.rqdata}});
            window.hcaptcha.execute(widget);
          }} catch (_) {{ reset("Verification could not start. Please try again."); }}
        }});
      }}
    }} catch (_) {{
      status.textContent = "Verification could not load. hCaptcha may be rejecting this page origin; close this tab and retry sign-in later.";
    }}
  }};
  const script = document.createElement("script");
  script.src = "https://js.hcaptcha.com/1/api.js?onload=sereinCaptchaLoaded&render=explicit&recaptchacompat=off";
  script.async = true;
  script.onerror = () => {{
    status.textContent = "Verification could not load. Check your connection, or close this tab and retry sign-in later.";
  }};
  document.head.appendChild(script);
}})();
</script></body></html>
"#
	)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CaptchaRoute {
	Page,
	Solution,
	NotFound,
}

/// Only the exact capability path serves anything; every other path or method is
/// a plain 404 that reveals nothing about the real path.
fn captcha_route(method: &str, path: &str, capability: &str) -> CaptchaRoute {
	let path = path.split('?').next().unwrap_or(path);
	if path.len() != capability.len() + 2
		|| !path.starts_with('/')
		|| !path.ends_with('/')
		|| &path[1..path.len() - 1] != capability
	{
		return CaptchaRoute::NotFound;
	}
	match method {
		"GET" => CaptchaRoute::Page,
		"POST" => CaptchaRoute::Solution,
		_ => CaptchaRoute::NotFound,
	}
}

/// Parses `{"solution": "..."}` from a bounded body. Anything else — malformed
/// JSON, a missing/non-string field, or a value `Solution::new` rejects — is
/// invalid and the server keeps waiting.
fn parse_solution_body(body: &[u8]) -> Option<Solution> {
	if body.is_empty() || body.len() > CAPTCHA_HTTP_LIMIT {
		return None;
	}
	let value: serde_json::Value = serde_json::from_slice(body).ok()?;
	let solution = value.get("solution")?.as_str()?;
	Solution::new(solution.to_owned())
}

/// Parses an HTTP request head (request line + headers, without the final blank
/// line) into method, path and declared body length. Chunked bodies and other
/// shapes this one-shot server never needs are rejected.
fn parse_request_head(head: &[u8]) -> Option<(String, String, Option<usize>)> {
	let head = std::str::from_utf8(head).ok()?;
	let mut lines = head.split("\r\n");
	let mut request_line = lines.next()?.split(' ');
	let method = request_line.next()?;
	let path = request_line.next()?;
	let version = request_line.next()?;
	if request_line.next().is_some()
		|| method.is_empty()
		|| !method.bytes().all(|byte| byte.is_ascii_uppercase())
		|| !path.starts_with('/')
		|| path.bytes().any(|byte| byte <= b' ')
		|| !matches!(version, "HTTP/1.1" | "HTTP/1.0")
	{
		return None;
	}
	let mut content_length = None;
	for line in lines {
		let (name, value) = line.split_once(':')?;
		let name = name.trim().to_ascii_lowercase();
		let value = value.trim();
		match name.as_str() {
			"content-length" => {
				if content_length.is_some() {
					return None;
				}
				content_length = Some(value.parse::<usize>().ok()?);
			}
			"transfer-encoding" => return None,
			_ => {}
		}
	}
	Some((method.to_owned(), path.to_owned(), content_length))
}

fn http_response(status: &str, content_type: &str, body: &[u8]) -> Vec<u8> {
	let mut response = format!(
		"HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\
		 Connection: close\r\nCache-Control: no-store\r\n\
		 X-Content-Type-Options: nosniff\r\nReferrer-Policy: no-referrer\r\n\
		 Content-Security-Policy: {CAPTCHA_CSP}\r\n\r\n",
		body.len()
	)
	.into_bytes();
	response.extend_from_slice(body);
	response
}

/// Serves one connection. Returns the solved solution only for a valid POST on
/// the capability path; every other outcome answers (or just closes) and the
/// caller keeps waiting. Nothing about the request is logged: the path carries
/// the capability and the body carries the solution.
async fn handle_captcha_connection(
	mut stream: tokio::net::TcpStream,
	capability: &str,
	page: &str,
) -> Option<Solution> {
	use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
	let read_timeout = std::time::Duration::from_secs(10);
	let mut buffer = Vec::new();
	let mut chunk = [0u8; 4096];
	// Read until the header block ends, bounded.
	let head_end = loop {
		if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
			break position + 4;
		}
		if buffer.len() > CAPTCHA_HTTP_LIMIT {
			let _ = stream
				.write_all(&http_response(
					"413 Payload Too Large",
					"text/plain",
					b"too large\n",
				))
				.await;
			return None;
		}
		match tokio::time::timeout(read_timeout, stream.read(&mut chunk)).await {
			Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return None,
			Ok(Ok(read)) => buffer.extend_from_slice(&chunk[..read]),
		}
	};
	if head_end > CAPTCHA_HTTP_LIMIT {
		let _ = stream
			.write_all(&http_response(
				"413 Payload Too Large",
				"text/plain",
				b"too large\n",
			))
			.await;
		return None;
	}
	let Some((method, path, content_length)) = parse_request_head(&buffer[..head_end - 4]) else {
		let _ = stream
			.write_all(&http_response(
				"400 Bad Request",
				"text/plain",
				b"bad request\n",
			))
			.await;
		return None;
	};
	match captcha_route(&method, &path, capability) {
		CaptchaRoute::NotFound => {
			let _ = stream
				.write_all(&http_response(
					"404 Not Found",
					"text/plain",
					b"not found\n",
				))
				.await;
			None
		}
		CaptchaRoute::Page => {
			let _ = stream
				.write_all(&http_response(
					"200 OK",
					"text/html; charset=utf-8",
					page.as_bytes(),
				))
				.await;
			None
		}
		CaptchaRoute::Solution => {
			let Some(content_length) = content_length else {
				let _ = stream
					.write_all(&http_response(
						"400 Bad Request",
						"text/plain",
						b"bad request\n",
					))
					.await;
				return None;
			};
			if content_length > CAPTCHA_HTTP_LIMIT {
				let _ = stream
					.write_all(&http_response(
						"413 Payload Too Large",
						"text/plain",
						b"too large\n",
					))
					.await;
				return None;
			}
			while buffer.len() < head_end + content_length {
				match tokio::time::timeout(read_timeout, stream.read(&mut chunk)).await {
					Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return None,
					Ok(Ok(read)) => buffer.extend_from_slice(&chunk[..read]),
				}
			}
			let body = &buffer[head_end..head_end + content_length];
			match parse_solution_body(body) {
				Some(solution) => {
					let _ = stream
						.write_all(&http_response("200 OK", "text/plain", b"ok\n"))
						.await;
					Some(solution)
				}
				None => {
					let _ = stream
						.write_all(&http_response(
							"400 Bad Request",
							"text/plain",
							b"invalid solution\n",
						))
						.await;
					None
				}
			}
		}
	}
}

/// Shows Discord's captcha challenge to the owner on a one-shot localhost page
/// and waits for them to solve it. The server binds 127.0.0.1 only, under a
/// random 32-byte capability path printed once to stderr; reaching it from
/// another machine takes an SSH tunnel, never a public port. Gives up after
/// the challenge lifetime (5 minutes) or on Ctrl+C.
async fn solve_captcha(challenge: Challenge, port: u16) -> Result<Solved, String> {
	let mut random = [0u8; 32];
	getrandom::fill(&mut random)
		.map_err(|_| "could not generate the captcha page address".to_owned())?;
	let capability: String = random.iter().map(|byte| format!("{byte:02x}")).collect();
	let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
		.await
		.map_err(|error| {
			format!(
				"could not open the captcha page on 127.0.0.1:{port} ({error}); \
				 set CAPTCHA_PORT to a free port and retry"
			)
		})?;
	let port = listener
		.local_addr()
		.map_err(|_| "could not read the captcha page address".to_owned())?
		.port();
	let page = captcha_page(
		challenge.sitekey(),
		challenge.rqdata(),
		challenge.invisible(),
	);
	eprintln!("serein-headless: Discord asked for a captcha to finish QR sign-in.");
	eprintln!(
		"serein-headless: open http://127.0.0.1:{port}/{capability}/ in a browser and solve it there."
	);
	eprintln!(
		"serein-headless: on a VPS, tunnel first from your own machine: \
		 ssh -L {port}:127.0.0.1:{port} user@your-vps  (then open the same URL locally)"
	);
	eprintln!(
		"serein-headless: keep that URL private and do not expose the port publicly; \
		 the page listens on localhost only and stops after one solution or 5 minutes."
	);
	eprintln!(
		"serein-headless: note hCaptcha domain restrictions may reject this non-Discord \
		 page origin; if the widget will not load, retry sign-in later or set DISCORD_USER_TOKEN."
	);
	eprintln!("serein-headless: waiting for the captcha to be solved (Ctrl+C cancels)...");
	let deadline = tokio::time::Instant::now() + client_core::captcha::LIFETIME;
	loop {
		let accepted = tokio::select! {
			() = tokio::time::sleep_until(deadline) => {
				return Err(
					"captcha was not solved within 5 minutes; run QR sign-in again when ready"
						.to_owned(),
				);
			}
			_ = tokio::signal::ctrl_c() => {
				return Err("captcha solving interrupted".to_owned());
			}
			accepted = listener.accept() => accepted,
		};
		let stream = match accepted {
			Ok((stream, _peer)) => stream,
			Err(_) => {
				// Transient accept failure; brief pause so it cannot spin, the
				// deadline above still bounds the wait.
				tokio::time::sleep(std::time::Duration::from_millis(100)).await;
				continue;
			}
		};
		let handled = tokio::select! {
			() = tokio::time::sleep_until(deadline) => {
				return Err(
					"captcha was not solved within 5 minutes; run QR sign-in again when ready"
						.to_owned(),
				);
			}
			_ = tokio::signal::ctrl_c() => {
				return Err("captcha solving interrupted".to_owned());
			}
			solution = handle_captcha_connection(stream, &capability, &page) => solution,
		};
		if let Some(solution) = handled {
			eprintln!("serein-headless: captcha solved; finishing sign-in");
			return Ok(Solved::new(challenge, solution));
		}
	}
}

/// One bounded QR sign-in: expired codes renew a few times. A captcha challenge is
/// shown to the owner on a one-shot localhost page to solve themselves, then the
/// exchange is retried once with their solution; a second challenge is reported,
/// never looped on or bypassed.
async fn qr_login(captcha_port: u16) -> Result<SessionSecret, String> {
	const MAX_CODES: u32 = 5;
	for attempt in 1..=MAX_CODES {
		let auth = tokio::task::spawn_blocking(RemoteAuth::new)
			.await
			.map_err(|_| "QR sign-in key generation failed".to_owned())?
			.map_err(stop_message)?;
		let progress = |progress| match progress {
			Progress::Code(url) => show_qr(&url),
			Progress::Scanned(Some(account)) => {
				eprintln!(
					"serein-headless: scanned by {}; confirm on the phone to finish",
					account.name
				);
			}
			Progress::Scanned(None) => {
				eprintln!("serein-headless: scanned; confirm on the phone to finish");
			}
		};
		let ticket = match auth.approve(progress).await {
			Ok(ticket) => ticket,
			Err(Stop::Expired) if attempt < MAX_CODES => {
				eprintln!("serein-headless: QR code expired; showing a fresh one");
				continue;
			}
			Err(Stop::Expired) => {
				return Err(format!(
					"QR sign-in expired {MAX_CODES} times without a scan; run again when ready"
				));
			}
			Err(stop) => return Err(stop_message(stop)),
		};
		eprintln!("serein-headless: approved; finishing sign-in");
		let api = LoginApi::new().map_err(|_| "could not start QR sign-in exchange".to_owned())?;
		let open = |encrypted: &str| {
			auth.open_token(encrypted).ok_or_else(|| {
				"Discord approved QR sign-in but its answer could not be opened".to_owned()
			})
		};
		return match api.remote_auth(&ticket, None).await {
			Ok(Exchange::Encrypted(encrypted)) => open(&encrypted),
			Ok(Exchange::Captcha(challenge)) => {
				let solved = solve_captcha(challenge, captcha_port).await?;
				match api.remote_auth(&ticket, Some(&solved)).await {
					Ok(Exchange::Encrypted(encrypted)) => open(&encrypted),
					Ok(Exchange::Captcha(_)) => {
						Err("Discord asked for another captcha after the solved one; \
						 wait a moment and run QR sign-in again, or set DISCORD_USER_TOKEN"
							.to_owned())
					}
					Err(error) => Err(format!("QR sign-in exchange failed: {error}")),
				}
			}
			Err(error) => Err(format!("QR sign-in exchange failed: {error}")),
		};
	}
	unreachable!("the bounded loop always returns")
}

fn stop_message(stop: Stop) -> String {
	match stop {
		Stop::Cancelled => "QR sign-in was declined on the phone".to_owned(),
		Stop::Expired => "QR sign-in expired before it was scanned".to_owned(),
		Stop::Failed(message) => message.to_owned(),
	}
}

async fn load_config(force_qr: bool) -> Result<(Config, SessionSecret), String> {
	// Validate the rest of the configuration before authentication so a half-configured
	// Telegram setup reports itself instead of after a QR scan.
	let telegram = telegram_config_from_env()?;
	let config = Config {
		guild_id: parse_id("TARGET_GUILD_ID", DEFAULT_GUILD_ID)?,
		channel_id: parse_id("TARGET_CHANNEL_ID", DEFAULT_CHANNEL_ID)?,
		telegram,
		captcha_port: captcha_port_from_env()?,
	};
	// Adopt Discord's current web build before anything identifies itself, as
	// the desktop client does by loading its page first. Without this the QR
	// exchange's super-properties and the Gateway identify would report the
	// stale fallback build number baked into client-core. Best effort: a
	// failed read keeps the fallback and startup continues.
	discord_api::ensure_build_number().await;
	eprintln!(
		"serein-headless: client_build_number {}",
		client_core::fingerprint::client_build_number()
	);
	let env_token = match env::var("DISCORD_USER_TOKEN") {
		Err(env::VarError::NotPresent) => None,
		Err(env::VarError::NotUnicode(_)) => {
			return Err("DISCORD_USER_TOKEN is not valid Unicode".to_owned());
		}
		Ok(value) if value.trim().is_empty() => None,
		Ok(value) => Some(value),
	};
	let path = session_path()?;
	let secret = match select_auth(force_qr, env_token.is_some(), path.is_file()) {
		AuthSource::EnvToken => SessionSecret::from_owner_input(env_token.expect("checked above"))
			.map_err(|_| "DISCORD_USER_TOKEN is not a valid user session token".to_owned())?,
		AuthSource::SessionFile => {
			eprintln!(
				"serein-headless: using saved session from {}",
				path.display()
			);
			load_session(&path)?
		}
		AuthSource::Qr => {
			let secret = tokio::select! {
				result = qr_login(config.captcha_port) => result?,
				() = shutdown_signal() => return Err("QR sign-in interrupted".to_owned()),
			};
			match save_session(&path, &secret) {
				Ok(()) => eprintln!(
					"serein-headless: signed in; session saved to {} (keep it private: it is full account access)",
					path.display()
				),
				Err(error) => eprintln!(
					"serein-headless: signed in, but saving the session to {} failed ({error}); \
					 this run continues, the next start will need QR again",
					path.display()
				),
			}
			secret
		}
	};
	Ok((config, secret))
}

#[derive(Serialize)]
struct EmbedFieldRecord<'a> {
	name: &'a str,
	value: &'a str,
	inline: bool,
}

#[derive(Serialize)]
struct EmbedRecord<'a> {
	title: Option<&'a str>,
	description: Option<&'a str>,
	url: Option<&'a str>,
	fields: Vec<EmbedFieldRecord<'a>>,
}

#[derive(Serialize)]
struct AttachmentRecord<'a> {
	filename: &'a str,
	url: Option<&'a str>,
}

#[derive(Serialize)]
struct Record<'a> {
	received_at_unix_ms: u64,
	message_id: u64,
	guild_id: u64,
	channel_id: u64,
	author_id: u64,
	author_name: &'a str,
	is_bot: bool,
	content: &'a str,
	embeds: Vec<EmbedRecord<'a>>,
	attachments: Vec<AttachmentRecord<'a>>,
}

/// Downstream hook for one message that passed the channel/guild filter. The default
/// implementation writes one flushed NDJSON line to stdout; plug webhook/socket execution
/// in here without touching the Gateway loop.
async fn on_target_message(
	received_at_unix_ms: u64,
	guild_id: u64,
	message: &Message,
	telegram: Option<&mpsc::Sender<String>>,
) -> std::io::Result<()> {
	let record = Record {
		received_at_unix_ms,
		message_id: message.id.0,
		guild_id,
		channel_id: message.channel.0,
		author_id: message.author.id.0,
		author_name: message
			.author
			.username
			.as_deref()
			.unwrap_or(&message.author.name),
		// Webhook and bot authors are kept on purpose: alerts often arrive through them.
		is_bot: message.author.kind != AccountKind::Human || message.author.webhook,
		content: &message.content,
		embeds: message
			.embeds
			.iter()
			.map(|embed| EmbedRecord {
				title: embed.title.as_deref(),
				description: embed.description.as_deref(),
				url: embed.url.as_deref(),
				fields: embed
					.fields
					.iter()
					.map(|field| EmbedFieldRecord {
						name: &field.name,
						value: &field.value,
						inline: field.inline,
					})
					.collect(),
			})
			.collect(),
		attachments: message
			.attachments
			.iter()
			.map(|attachment| AttachmentRecord {
				filename: &attachment.filename,
				url: attachment.media.url.as_deref(),
			})
			.collect(),
	};
	let mut line = serde_json::to_vec(&record).map_err(std::io::Error::other)?;
	line.push(b'\n');
	let mut stdout = tokio::io::stdout();
	stdout.write_all(&line).await?;
	stdout.flush().await?;
	// Forwarding is queued, never awaited here: a slow Telegram API must not stall
	// NDJSON output or the Gateway loop. Overflow drops with a note, like the main queue.
	if let Some(sender) = telegram
		&& sender
			.try_send(format_telegram_message(guild_id, message))
			.is_err()
	{
		eprintln!("serein-headless: telegram queue full; dropped a forwarded message");
	}
	Ok(())
}

/// Telegram's sendMessage text limit, in characters.
const TELEGRAM_TEXT_LIMIT: usize = 4096;

/// Human-readable plain-text rendering for Telegram. Plain text on purpose: no HTML or
/// Markdown escaping pitfalls with arbitrary Discord content, and Telegram still
/// auto-links bare URLs in the text.
fn format_telegram_message(guild_id: u64, message: &Message) -> String {
	let author = message
		.author
		.username
		.as_deref()
		.unwrap_or(&message.author.name);
	let is_bot = message.author.kind != AccountKind::Human || message.author.webhook;
	let mut text = format!(
		"Discord message in guild {guild_id} channel {}\nFrom: {author}{}",
		message.channel.0,
		if is_bot { " (bot)" } else { "" }
	);
	if !message.content.is_empty() {
		text.push_str("\n\n");
		text.push_str(&message.content);
	}
	for embed in &message.embeds {
		text.push_str("\n\n[embed]");
		if let Some(title) = &embed.title {
			text.push_str(&format!("\n{title}"));
		}
		if let Some(description) = &embed.description {
			text.push_str(&format!("\n{description}"));
		}
		if let Some(url) = &embed.url {
			text.push_str(&format!("\n{url}"));
		}
		for field in &embed.fields {
			text.push_str(&format!("\n{}: {}", field.name, field.value));
		}
	}
	for attachment in &message.attachments {
		text.push_str(&format!("\n\n[attachment] {}", attachment.filename));
		if let Some(url) = &attachment.media.url {
			text.push_str(&format!("\n{url}"));
		}
	}
	truncate_telegram_text(text)
}

fn truncate_telegram_text(text: String) -> String {
	if text.chars().count() <= TELEGRAM_TEXT_LIMIT {
		return text;
	}
	const NOTE: &str = "\n\u{2026}[truncated]";
	let keep = TELEGRAM_TEXT_LIMIT - NOTE.chars().count();
	let mut truncated: String = text.chars().take(keep).collect();
	truncated.push_str(NOTE);
	truncated
}

/// Dedicated Telegram sender: one bounded queue, per-send timeout, small retry budget.
/// Failures log status only — never the request URL, which contains the bot token.
async fn telegram_sender(config: TelegramConfig, mut receiver: mpsc::Receiver<String>) {
	let client = match wreq::Client::builder()
		.timeout(std::time::Duration::from_secs(10))
		.build()
	{
		Ok(client) => client,
		Err(_) => {
			eprintln!("serein-headless: could not build telegram HTTP client; forwarding disabled");
			return;
		}
	};
	let url = format!(
		"https://api.telegram.org/bot{}/sendMessage",
		config.bot_token
	);
	while let Some(text) = receiver.recv().await {
		let mut attempt = 0;
		loop {
			attempt += 1;
			let response = client
				.post(&url)
				.json(&serde_json::json!({
					"chat_id": config.chat_id,
					"text": text,
					"disable_web_page_preview": false,
				}))
				.send()
				.await;
			match response {
				Ok(response) if response.status().is_success() => break,
				Ok(response) => {
					let status = response.status();
					let retry_after = response
						.json::<serde_json::Value>()
						.await
						.ok()
						.and_then(|body| body.get("parameters")?.get("retry_after")?.as_u64());
					let retryable = status.as_u16() == 429 || status.is_server_error();
					if retryable && attempt < 3 {
						let wait = retry_after
							.map(|seconds| seconds.min(60))
							.unwrap_or(attempt);
						tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
						continue;
					}
					eprintln!(
						"serein-headless: telegram sendMessage failed with status {status}; dropped a forwarded message"
					);
					break;
				}
				Err(_) => {
					// Deliberately no error detail: transport errors can embed the URL,
					// and the URL contains the bot token.
					if attempt < 3 {
						tokio::time::sleep(std::time::Duration::from_secs(attempt)).await;
						continue;
					}
					eprintln!(
						"serein-headless: telegram sendMessage request failed; dropped a forwarded message"
					);
					break;
				}
			}
		}
	}
}

fn now_unix_ms() -> u64 {
	SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.map_or(0, |elapsed| elapsed.as_millis() as u64)
}

async fn shutdown_signal() {
	let ctrl_c = tokio::signal::ctrl_c();
	#[cfg(unix)]
	{
		let mut terminate =
			match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
				Ok(signal) => signal,
				Err(_) => {
					let _ = ctrl_c.await;
					return;
				}
			};
		tokio::select! {
			_ = ctrl_c => {}
			_ = terminate.recv() => {}
		}
	}
	#[cfg(not(unix))]
	{
		let _ = ctrl_c.await;
	}
}

#[tokio::main]
async fn main() -> ExitCode {
	let action = match parse_args(env::args().skip(1)) {
		Ok(action) => action,
		Err(message) => {
			eprintln!("serein-headless: {message}");
			return ExitCode::from(2);
		}
	};
	let force_qr = match action {
		Action::Help => {
			println!("{USAGE}");
			return ExitCode::SUCCESS;
		}
		Action::Logout => {
			let path = match session_path() {
				Ok(path) => path,
				Err(message) => {
					eprintln!("serein-headless: {message}");
					return ExitCode::from(2);
				}
			};
			return match fs::remove_file(&path) {
				Ok(()) => {
					eprintln!("serein-headless: deleted saved session {}", path.display());
					ExitCode::SUCCESS
				}
				Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
					eprintln!("serein-headless: no saved session at {}", path.display());
					ExitCode::SUCCESS
				}
				Err(error) => {
					eprintln!(
						"serein-headless: could not delete saved session {}: {error}",
						path.display()
					);
					ExitCode::FAILURE
				}
			};
		}
		Action::Run { force_qr } => {
			let login_qr = match env::var("LOGIN_QR") {
				Err(env::VarError::NotPresent) => parse_login_qr(None),
				Err(env::VarError::NotUnicode(_)) => {
					Err("LOGIN_QR is not valid Unicode".to_owned())
				}
				Ok(value) => parse_login_qr(Some(&value)),
			};
			match login_qr {
				Ok(login_qr) => force_qr || login_qr,
				Err(message) => {
					eprintln!("serein-headless: {message}");
					return ExitCode::from(2);
				}
			}
		}
	};
	let (config, secret) = match load_config(force_qr).await {
		Ok(loaded) => loaded,
		Err(message) => {
			eprintln!("serein-headless: {message}");
			return ExitCode::from(2);
		}
	};
	let secret = Arc::new(secret);
	// Ask Discord for this device's installation ID before the Gateway
	// identifies, mirroring desktop ordering, so identify properties carry it
	// when issued. Best effort and bounded inside ensure_installation; the
	// value itself is never logged, only whether one is present.
	match discord_api::DiscordApi::new(Arc::clone(&secret)) {
		Ok(api) => api.ensure_installation().await,
		Err(_) => eprintln!(
			"serein-headless: could not build REST client for installation check; continuing"
		),
	}
	eprintln!(
		"serein-headless: installation_id present: {}",
		client_core::fingerprint::installation_id().is_some()
	);
	eprintln!(
		"serein-headless: listening on guild {} channel {}{}",
		config.guild_id,
		config.channel_id,
		if config.telegram.is_some() {
			" with telegram forwarding"
		} else {
			""
		}
	);
	let (telegram_sender_handle, telegram_task) = match config.telegram {
		Some(telegram) => {
			let (sender, receiver) = mpsc::channel::<String>(QUEUE_CAPACITY);
			(
				Some(sender),
				Some(tokio::spawn(telegram_sender(telegram, receiver))),
			)
		}
		None => (None, None),
	};

	let (sender, mut receiver) = mpsc::channel::<(u64, u64, Message)>(QUEUE_CAPACITY);
	// model::Message carries no guild_id (the protocol layer drops it), so the guild of the
	// target channel is learned from READY/CHANNEL_CREATE navigation data when present.
	// Zero means unknown; the numeric channel filter alone then decides.
	let known_guild = Arc::new(AtomicU64::new(0));
	let emit_guild = Arc::clone(&known_guild);
	let target_guild = config.guild_id;
	let target_channel = config.channel_id;
	let emit = move |event: Event| {
		if let Some((_, _, channels)) = event.ready_navigation() {
			for channel in channels {
				if channel.id.0 == target_channel
					&& let Some(guild) = channel.guild
				{
					emit_guild.store(guild.0, Ordering::Relaxed);
				}
			}
		}
		match event {
			Event::ChannelCreated(channel) => {
				if channel.id.0 == target_channel
					&& let Some(guild) = channel.guild
				{
					emit_guild.store(guild.0, Ordering::Relaxed);
				}
			}
			// Hot path: numeric ID comparison before any cloning or formatting.
			Event::Message(message) if message.channel.0 == target_channel => {
				let guild = emit_guild.load(Ordering::Relaxed);
				if guild != 0 && guild != target_guild {
					return Ok(());
				}
				let guild_id = if guild == 0 { target_guild } else { guild };
				if sender.try_send((now_unix_ms(), guild_id, message)).is_err() {
					eprintln!("serein-headless: output queue full; dropped a message");
				}
			}
			Event::Disconnected => eprintln!("serein-headless: gateway disconnected"),
			Event::Resumed => eprintln!("serein-headless: gateway resumed"),
			_ => {}
		}
		Ok(())
	};

	// No member-list subscription: keep the sender alive for the session's lifetime.
	let (_subscriptions, subscription_receiver) = watch::channel(None);
	let mut gateway = tokio::spawn(discord_gateway::run(
		secret,
		discord_gateway::GATEWAY_URL.to_owned(),
		subscription_receiver,
		emit,
	));
	let mut output = tokio::spawn(async move {
		while let Some((received_at_unix_ms, guild_id, message)) = receiver.recv().await {
			if let Err(error) = on_target_message(
				received_at_unix_ms,
				guild_id,
				&message,
				telegram_sender_handle.as_ref(),
			)
			.await
			{
				eprintln!("serein-headless: writing stdout failed: {error}");
				break;
			}
		}
	});

	let exit = tokio::select! {
		result = &mut gateway => {
			match result {
				Ok(Ok(())) => ExitCode::SUCCESS,
				Ok(Err(failure)) => {
					eprintln!("serein-headless: gateway stopped: {}", failure.label());
					ExitCode::FAILURE
				}
				Err(error) => {
					eprintln!("serein-headless: gateway task failed: {error}");
					ExitCode::FAILURE
				}
			}
		}
		_ = shutdown_signal() => {
			eprintln!("serein-headless: shutdown signal received; closing gateway");
			gateway.abort();
			let _ = gateway.await;
			ExitCode::SUCCESS
		}
		_ = &mut output => {
			eprintln!("serein-headless: output closed; closing gateway");
			gateway.abort();
			let _ = gateway.await;
			ExitCode::FAILURE
		}
	};
	output.abort();
	if let Some(task) = telegram_task {
		task.abort();
	}
	exit
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn telegram_config_requires_both_or_neither() {
		assert!(matches!(parse_telegram_config(None, None), Ok(None)));
		assert!(parse_telegram_config(Some("token".into()), None).is_err());
		assert!(parse_telegram_config(None, Some("123".into())).is_err());
		assert!(parse_telegram_config(Some("  ".into()), Some("123".into())).is_err());
		let parsed = parse_telegram_config(Some(" token ".into()), Some(" -100123 ".into()))
			.expect("both set parses")
			.expect("enabled");
		assert_eq!(parsed.bot_token, "token");
		assert_eq!(parsed.chat_id, -100123);
		assert!(parse_telegram_config(Some("token".into()), Some("0".into())).is_err());
		assert!(parse_telegram_config(Some("token".into()), Some("abc".into())).is_err());
	}

	#[test]
	fn auth_precedence_is_forced_qr_then_env_then_session_then_qr() {
		assert_eq!(select_auth(true, true, true), AuthSource::Qr);
		assert_eq!(select_auth(false, true, true), AuthSource::EnvToken);
		assert_eq!(select_auth(false, false, true), AuthSource::SessionFile);
		assert_eq!(select_auth(false, false, false), AuthSource::Qr);
	}

	#[test]
	fn args_and_login_qr_env_parse_strictly() {
		let parse = |args: &[&str]| parse_args(args.iter().map(|arg| (*arg).to_owned()));
		assert_eq!(parse(&[]), Ok(Action::Run { force_qr: false }));
		assert_eq!(parse(&["--login-qr"]), Ok(Action::Run { force_qr: true }));
		assert_eq!(parse(&["--logout"]), Ok(Action::Logout));
		assert!(parse(&["--login-qr", "--logout"]).is_err());
		assert!(parse(&["--nope"]).is_err());
		assert_eq!(parse_login_qr(None), Ok(false));
		assert_eq!(parse_login_qr(Some("1")), Ok(true));
		assert_eq!(parse_login_qr(Some(" off ")), Ok(false));
		assert!(parse_login_qr(Some("maybe")).is_err());
	}

	#[test]
	fn session_path_prefers_explicit_then_state_directory() {
		assert_eq!(
			session_path_from(Some("/tmp/s"), Some("/var/lib/x")),
			PathBuf::from("/tmp/s")
		);
		assert_eq!(
			session_path_from(None, Some("/var/lib/x:/var/lib/y")),
			PathBuf::from("/var/lib/x/session")
		);
		assert_eq!(
			session_path_from(Some(" "), None),
			PathBuf::from("serein-headless.session")
		);
	}

	#[test]
	fn session_file_round_trips_owner_only() {
		let dir = env::temp_dir().join(format!("serein-headless-test-{}", std::process::id()));
		let path = dir.join("nested/session");
		let secret = SessionSecret::from_owner_input("synthetic-token.not-a-credential".to_owned())
			.expect("synthetic token shape");
		save_session(&path, &secret).expect("save");
		assert_eq!(load_session(&path).expect("load").expose(), secret.expose());
		#[cfg(unix)]
		{
			use std::os::unix::fs::PermissionsExt as _;
			let mode = fs::metadata(&path).expect("metadata").permissions().mode();
			assert_eq!(mode & 0o777, 0o600);
		}
		fs::write(&path, "not a token with spaces").expect("corrupt");
		assert!(load_session(&path).is_err());
		let _ = fs::remove_dir_all(&dir);
	}

	#[test]
	fn qr_rendering_has_quiet_zone_and_square_modules() {
		let lines = render_qr("https://discord.com/ra/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
			.expect("render");
		let width = lines[0].chars().count();
		assert!(
			width >= 29 + 8,
			"at least version 3 plus quiet zone: {width}"
		);
		assert!(lines.iter().all(|line| line.chars().count() == width));
		// Top quiet rows are blank; some row carries dark modules.
		assert!(lines[0].trim().is_empty() && lines[1].trim().is_empty());
		assert!(lines.iter().any(|line| line.contains('\u{2588}')));
	}

	#[test]
	fn captcha_port_parses_strictly() {
		assert_eq!(parse_captcha_port(None), Ok(0));
		assert_eq!(parse_captcha_port(Some("")), Ok(0));
		assert_eq!(parse_captcha_port(Some(" 0 ")), Ok(0));
		assert_eq!(parse_captcha_port(Some("18080")), Ok(18080));
		assert_eq!(parse_captcha_port(Some("65535")), Ok(65535));
		assert!(parse_captcha_port(Some("65536")).is_err());
		assert!(parse_captcha_port(Some("-1")).is_err());
		assert!(parse_captcha_port(Some("http")).is_err());
		assert!(parse_captcha_port(Some("80.0")).is_err());
	}

	#[test]
	fn captcha_page_escapes_challenge_material_and_carries_csp() {
		let page = captcha_page(
			"site-key</script><script>alert(1)</script>",
			Some("rq</script>data\"&<>"),
			true,
		);
		// Only the page's own closing script tag may appear literally.
		assert_eq!(page.matches("</script>").count(), 1);
		assert!(!page.contains("alert(1)</script>"));
		assert!(page.contains("\\u003c/script\\u003e"));
		assert!(page.contains("Content-Security-Policy"));
		assert!(page.contains("default-src 'none'"));
		assert!(page.contains("connect-src 'self' https://hcaptcha.com"));
		assert!(page.contains("https://js.hcaptcha.com/1/api.js?onload=sereinCaptchaLoaded"));
		assert!(page.contains("\"invisible\":true"));
		// No external assets beyond hCaptcha.
		assert!(!page.contains("src=\"http") && !page.contains("href=\"http"));
	}

	#[test]
	fn captcha_routing_only_serves_the_capability_path() {
		let capability = "ab".repeat(32);
		let path = format!("/{capability}/");
		assert_eq!(captcha_route("GET", &path, &capability), CaptchaRoute::Page);
		assert_eq!(
			captcha_route("POST", &path, &capability),
			CaptchaRoute::Solution
		);
		assert_eq!(
			captcha_route("GET", &format!("{path}?x=1"), &capability),
			CaptchaRoute::Page
		);
		for (method, wrong) in [
			("GET", "/".to_owned()),
			("GET", format!("/{capability}")),
			("GET", format!("/{}/", "cd".repeat(32))),
			("GET", format!("{path}extra")),
			("POST", "/favicon.ico".to_owned()),
			("DELETE", path.clone()),
			("PUT", path.clone()),
		] {
			assert_eq!(
				captcha_route(method, &wrong, &capability),
				CaptchaRoute::NotFound,
				"{method} {wrong}"
			);
		}
	}

	#[test]
	fn solution_body_parsing_is_bounded_and_validated() {
		assert!(parse_solution_body(br#"{"solution":"P1_abc-XYZ.123"}"#).is_some());
		for body in [
			&b""[..],
			b"not json",
			b"{}",
			br#"{"solution":42}"#,
			br#"{"solution":""}"#,
			br#"{"solution":"has space and\ttab"}"#,
			br#"{"other":"P1_abc"}"#,
		] {
			assert!(parse_solution_body(body).is_none(), "{body:?}");
		}
		let oversized = format!("{{\"solution\":\"{}\"}}", "a".repeat(CAPTCHA_HTTP_LIMIT));
		assert!(parse_solution_body(oversized.as_bytes()).is_none());
	}

	#[test]
	fn request_head_parsing_rejects_unsupported_shapes() {
		let (method, path, length) = parse_request_head(
			b"POST /abc/ HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 21\r\nContent-Type: application/json",
		)
		.expect("well-formed head");
		assert_eq!(
			(method.as_str(), path.as_str(), length),
			("POST", "/abc/", Some(21))
		);
		assert!(parse_request_head(b"GET / HTTP/1.1\r\nHost: x").is_some());
		for head in [
			&b"GET / HTTP/2.0"[..],
			b"get / HTTP/1.1",
			b"GET http://example.com/ HTTP/1.1",
			b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked",
			b"POST / HTTP/1.1\r\nContent-Length: nope",
			b"POST / HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2",
			b"POST / HTTP/1.1\r\nbroken-header",
		] {
			assert!(parse_request_head(head).is_none(), "{head:?}");
		}
	}

	#[tokio::test]
	async fn captcha_server_serves_page_and_accepts_one_valid_solution() {
		use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
		async fn exchange(address: std::net::SocketAddr, request: &str) -> String {
			let mut stream = tokio::net::TcpStream::connect(address)
				.await
				.expect("connect");
			stream
				.write_all(request.as_bytes())
				.await
				.expect("write request");
			let mut response = String::new();
			stream
				.read_to_string(&mut response)
				.await
				.expect("read response");
			response
		}
		let capability = "ab".repeat(32);
		let page = captcha_page("site-key", None, false);
		let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
			.await
			.expect("bind loopback");
		let address = listener.local_addr().expect("address");
		let serve_once = |listener: tokio::net::TcpListener, capability: String, page: String| {
			tokio::spawn(async move {
				let (stream, _) = listener.accept().await.expect("accept");
				let solution = handle_captcha_connection(stream, &capability, &page).await;
				(listener, solution)
			})
		};

		// Wrong path: 404, no solution, server would keep waiting.
		let task = serve_once(listener, capability.clone(), page.clone());
		let response = exchange(address, "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").await;
		assert!(response.starts_with("HTTP/1.1 404"), "{response}");
		let (listener, solution) = task.await.expect("server task");
		assert!(solution.is_none());

		// Capability path: the page, with CSP header.
		let task = serve_once(listener, capability.clone(), page.clone());
		let response = exchange(
			address,
			&format!("GET /{capability}/ HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"),
		)
		.await;
		assert!(response.starts_with("HTTP/1.1 200"), "{response}");
		assert!(response.contains("Content-Security-Policy: default-src 'none'"));
		assert!(response.contains("site-key"));
		let (listener, solution) = task.await.expect("server task");
		assert!(solution.is_none());

		// Invalid solution: 400 and still waiting.
		let task = serve_once(listener, capability.clone(), page.clone());
		let body = r#"{"solution":""}"#;
		let response = exchange(
			address,
			&format!(
				"POST /{capability}/ HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {}\r\n\r\n{body}",
				body.len()
			),
		)
		.await;
		assert!(response.starts_with("HTTP/1.1 400"), "{response}");
		let (listener, solution) = task.await.expect("server task");
		assert!(solution.is_none());

		// Valid solution: 200 and handed back exactly once.
		let task = serve_once(listener, capability.clone(), page);
		let body = r#"{"solution":"P1_synthetic-solution"}"#;
		let response = exchange(
			address,
			&format!(
				"POST /{capability}/ HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {}\r\n\r\n{body}",
				body.len()
			),
		)
		.await;
		assert!(response.starts_with("HTTP/1.1 200"), "{response}");
		let (_listener, solution) = task.await.expect("server task");
		assert!(solution.is_some());
	}

	#[test]
	fn telegram_text_truncates_on_char_boundary_within_limit() {
		let text = truncate_telegram_text("\u{00e9}".repeat(5000));
		assert!(text.chars().count() <= TELEGRAM_TEXT_LIMIT);
		assert!(text.ends_with("[truncated]"));
		assert_eq!(truncate_telegram_text("short".into()), "short");
	}
}
