//! Headless listener for one Discord channel, built on Serein's existing Gateway session.
//!
//! Authentication, in precedence order: `DISCORD_USER_TOKEN` from the environment, a
//! saved session file, or QR sign-in (`--login-qr` / `LOGIN_QR=1` forces it; the scanned
//! session is saved so restarts need no scan). Tokens are never logged. Other
//! configuration is environment-only: the optional `TARGET_GUILD_ID` /
//! `TARGET_CHANNEL_ID` overrides, and optional Telegram forwarding via
//! `TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID` (both or neither; the bot token is never
//! logged). Matching messages are written to stdout as one NDJSON record per line;
//! status, errors and the QR code go to stderr.

use client_core::{Event, auth::SessionSecret};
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
	TARGET_CHANNEL_ID, TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID";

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

/// One bounded QR sign-in: expired codes renew a few times, a captcha challenge cannot
/// be solved headless and is reported, never bypassed.
async fn qr_login() -> Result<SessionSecret, String> {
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
		return match api.remote_auth(&ticket, None).await {
			Ok(Exchange::Encrypted(encrypted)) => auth.open_token(&encrypted).ok_or_else(|| {
				"Discord approved QR sign-in but its answer could not be opened".to_owned()
			}),
			Ok(Exchange::Captcha(_)) => Err(
				"Discord asked for a captcha, which cannot be solved headless; \
				 retry later or set DISCORD_USER_TOKEN"
					.to_owned(),
			),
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
	};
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
				result = qr_login() => result?,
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
		Arc::new(secret),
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
	fn telegram_text_truncates_on_char_boundary_within_limit() {
		let text = truncate_telegram_text("\u{00e9}".repeat(5000));
		assert!(text.chars().count() <= TELEGRAM_TEXT_LIMIT);
		assert!(text.ends_with("[truncated]"));
		assert_eq!(truncate_telegram_text("short".into()), "short");
	}
}
