//! Headless listener for one Discord channel, built on Serein's existing Gateway session.
//!
//! Configuration is environment-only: `DISCORD_USER_TOKEN` (required, never logged) and the
//! optional `TARGET_GUILD_ID` / `TARGET_CHANNEL_ID` overrides. Matching messages are written
//! to stdout as one NDJSON record per line; status and errors go to stderr.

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

struct Config {
	guild_id: u64,
	channel_id: u64,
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
	// Rejects bot/bearer prefixes and malformed values; the token itself is never printed.
	let secret = SessionSecret::from_owner_input(token)
		.map_err(|_| "DISCORD_USER_TOKEN is not a valid user session token".to_owned())?;
	Ok((
		Config {
			guild_id: parse_id("TARGET_GUILD_ID", DEFAULT_GUILD_ID)?,
			channel_id: parse_id("TARGET_CHANNEL_ID", DEFAULT_CHANNEL_ID)?,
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
	stdout.flush().await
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
		"serein-headless: listening on guild {} channel {}",
		config.guild_id, config.channel_id
	);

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
			if let Err(error) = on_target_message(received_at_unix_ms, guild_id, &message).await {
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
	exit
}
