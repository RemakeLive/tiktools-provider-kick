use serde::Deserialize;
use tiktools_provider_sdk::api::live::{LiveEventInput, LivePayload, ViewerInput};

#[derive(Deserialize)]
struct Chat {
    id: String,
    content: String,
    chatroom_id: u64,
    sender: Sender,
    created_at: Option<String>,
}

#[derive(Deserialize)]
struct Sender {
    id: u64,
    username: String,
    slug: Option<String>,
}

fn valid(text: &str, limit: usize) -> bool {
    !text.is_empty()
        && text.len() <= limit
        && text.trim() == text
        && !text.chars().any(char::is_control)
}

// Pusher may encode the data field as an object or a JSON string.
pub fn decode(data: &str, room: u64) -> Option<LiveEventInput> {
    let inner;
    let json = if data.starts_with('"') {
        inner = serde_json::from_str::<String>(data).ok()?;
        &inner
    } else {
        data
    };
    let chat: Chat = serde_json::from_str(json).ok()?;
    if chat.chatroom_id != room
        || chat.sender.id == 0
        || !valid(&chat.id, 256)
        || !valid(&chat.sender.username, 128)
        || chat.content.len() > 4096
        || chat.content.trim().is_empty()
    {
        return None;
    }
    let occurred_at = chat
        .created_at
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(&s).ok())
        .and_then(|t| u64::try_from(t.timestamp_millis()).ok());
    Some(LiveEventInput {
        source_event_id: Some(chat.id),
        occurred_at,
        is_history: false,
        user: Some(ViewerInput {
            id: chat.sender.id.to_string(),
            handle: chat
                .sender
                .slug
                .filter(|s| valid(s, 128))
                .unwrap_or_default(),
            display_name: chat.sender.username,
            avatar_url: None,
        }),
        payload: LivePayload::Chat {
            comment: chat.content,
        },
        extensions: Default::default(),
    })
}
