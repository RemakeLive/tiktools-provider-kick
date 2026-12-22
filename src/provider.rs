#[path = "directory.rs"]
mod directory;
use crate::{chat, transport};
use std::{collections::VecDeque, sync::atomic::Ordering, time::Duration};
use tiktools_provider_sdk::{
    api::{
        live::{
            Capabilities, ChannelInput, PlatformError, PlatformIngestMessage as Message,
            SessionState,
        },
        ProviderError,
    },
    serve, Session,
};
use tokio::time::sleep;
use tracing::warn;

const ID: &str = "org.remakelive.kick";

pub fn run() -> std::io::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(serve(ID, async |mut session, request| {
        if let tiktools_provider_sdk::Request::Browse {
            session_cookie,
            keyword,
            offset,
        } = request
        {
            let result = directory::browse(&session_cookie, &keyword, offset).await;
            return session
                .send(tiktools_provider_sdk::Frame::Rooms { result })
                .await;
        }
        session.subscribe(request, subscribe).await
    }));
    // Tokio stdin and libcurl can outlive the one request served by this process.
    runtime.shutdown_background();
    result
}

fn login(input: &str) -> Option<String> {
    let channel = input.strip_prefix('@').unwrap_or(input);
    ((1..=64).contains(&channel.len())
        && channel
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')))
    .then(|| channel.to_ascii_lowercase())
}

async fn push(session: &mut Session, msg: Message) -> Result<(), ProviderError> {
    session
        .ingest(vec![msg])
        .await
        .map_err(|_| ProviderError::Task("Host disconnected".into()))
}

async fn subscribe(
    session: &mut Session,
    stream: String,
    requested: String,
) -> Result<(), ProviderError> {
    let channel =
        login(&requested).ok_or_else(|| ProviderError::Task("Invalid Kick channel".into()))?;
    let mut room = None;
    let mut last_error: Option<String> = None;
    let mut seen = VecDeque::new();
    for attempt in 0..=3 {
        if attempt > 0 {
            let delay = 1000u64 << (attempt - 1);
            push(
                session,
                Message::SessionState {
                    stream: stream.clone(),
                    state: SessionState::Reconnecting,
                    reconnect_attempt: attempt,
                    retry_after_ms: Some(delay),
                    error: None,
                },
            )
            .await?;
            sleep(Duration::from_millis(delay)).await;
        }
        let mut connection = match transport::connect(channel.clone()).await {
            Ok(connection) => connection,
            Err(error) => {
                warn!("Kick connect failed for '{channel}': {error}");
                if room.is_none() {
                    return Err(ProviderError::Transport(error));
                }
                last_error = Some(error);
                continue;
            }
        };
        if room.is_some_and(|old| old != connection.room) {
            last_error = Some("resolved chatroom changed during reconnect".into());
            connection.close().await;
            break;
        }
        last_error = None;
        let start = if room.is_none() {
            room = Some(connection.room);
            Message::SessionStart {
                stream: stream.clone(),
                channel: ChannelInput {
                    id: requested.clone(),
                    handle: channel.clone(),
                    room_id: connection.room.to_string(),
                },
                capabilities: Capabilities {
                    chat: true,
                    discovery: true,
                    ..Default::default()
                },
            }
        } else {
            Message::SessionState {
                stream: stream.clone(),
                state: SessionState::Connected,
                reconnect_attempt: attempt,
                retry_after_ms: None,
                error: None,
            }
        };
        push(session, start).await?;
        loop {
            let data = tokio::select! {
                // The reader can finish while its bounded queue still has messages.
                // Drain it before reconnecting, even when both futures are ready.
                biased;
                Some(data) = connection.messages.recv() => Some(data),
                _ = &mut connection.closed => None,
            };
            let lost = connection.lost.swap(0, Ordering::Relaxed);
            if lost > 0 {
                push(
                    session,
                    Message::Gap {
                        stream: stream.clone(),
                        lost,
                    },
                )
                .await?;
            }
            // The reader can drop its last publication while the queue is
            // full, after the consumer's previous counter swap.
            let Some(data) = data else { break };
            let Some(event) = chat::decode(&data, connection.room) else {
                continue;
            };
            if let Some(id) = &event.source_event_id {
                if seen.contains(id) {
                    continue;
                }
                if seen.len() == 512 {
                    seen.pop_front();
                }
                seen.push_back(id.clone());
            }
            push(
                session,
                Message::Event {
                    stream: stream.clone(),
                    event: Box::new(event),
                },
            )
            .await?;
        }
        connection.close().await;
    }
    let message = match last_error {
        Some(error) => format!("Kick chat disconnected: {error}"),
        None => "Kick chat disconnected".into(),
    };
    push(
        session,
        Message::SessionEnd {
            stream,
            error: Some(PlatformError {
                code: "transport".into(),
                message,
            }),
        },
    )
    .await
}
