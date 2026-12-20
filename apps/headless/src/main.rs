//! Headless listener for one Discord channel, built on Serein's existing Gateway session.
//!
//! Configuration is environment-only: `DISCORD_USER_TOKEN` (required, never logged), the
//! optional `TARGET_GUILD_ID` / `TARGET_CHANNEL_ID` overrides, and optional Telegram
//! forwarding via `TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID` (both or neither; the bot
//! token is never logged). Matching messages are written to stdout as one NDJSON record
//! per line; status and errors go to stderr.

use client_core::{Event, auth::SessionSecret};
use model::{AccountKind, Message};
use serde::Serialize;
use std::{
	env,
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

fn load_config() -> Result<(Config, SessionSecret), String> {
	let token = match env::var("DISCORD_USER_TOKEN") {
		Err(env::VarError::NotPresent) => {
			return Err(
				"DISCORD_USER_TOKEN is not set; export an existing user account token".to_owned(),
			);
		}
		Err(env::VarError::NotUnicode(_)) => {
			return Err("DISCORD_USER_TOKEN is not valid Unicode".to_owned());
		}
		Ok(value) if value.trim().is_empty() => {
			return Err(
				"DISCORD_USER_TOKEN is empty; export an existing user account token".to_owned(),
			);
		}
		Ok(value) => value,
	};
	// Validate the rest of the configuration before the token so a half-configured
	// Telegram setup reports itself instead of a token error.
	let telegram = telegram_config_from_env()?;
	// Rejects bot/bearer prefixes and malformed values; the token itself is never printed.
	let secret = SessionSecret::from_owner_input(token)
		.map_err(|_| "DISCORD_USER_TOKEN is not a valid user session token".to_owned())?;
	Ok((
		Config {
			guild_id: parse_id("TARGET_GUILD_ID", DEFAULT_GUILD_ID)?,
			channel_id: parse_id("TARGET_CHANNEL_ID", DEFAULT_CHANNEL_ID)?,
			telegram,
		},
		secret,
	))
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
	let (config, secret) = match load_config() {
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
	fn telegram_text_truncates_on_char_boundary_within_limit() {
		let text = truncate_telegram_text("\u{00e9}".repeat(5000));
		assert!(text.chars().count() <= TELEGRAM_TEXT_LIMIT);
		assert!(text.ends_with("[truncated]"));
		assert_eq!(truncate_telegram_text("short".into()), "short");
	}
}
