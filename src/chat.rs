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

// The desktop matches exact marker text at UTF-16 offsets. Preserve the
// original comment as the fallback when artwork cannot be displayed.
fn emotes(comment: &str) -> Vec<serde_json::Value> {
    let mut found = Vec::new();
    let mut offset = 0;
    for segment in comment.split_inclusive(']') {
        let base = offset;
        offset += segment.encode_utf16().count();
        let Some((before, tail)) = segment.rsplit_once("[emote:") else {
            continue;
        };
        let Some((id, name)) = tail.strip_suffix(']').and_then(|s| s.split_once(':')) else {
            continue;
        };
        let marker = &segment[before.len()..];
        if marker.len() > 128
            || !id.bytes().all(|b| b.is_ascii_digit())
            || !id.parse::<u64>().is_ok_and(|n| n > 0)
            || !valid(name, 128)
            || name.contains(['[', ':'])
        {
            continue;
        }
        found.push(serde_json::json!({
            "id": id,
            "shortcode": marker,
            "index": base + before.encode_utf16().count(),
            "imageUrl": format!("https://files.kick.com/emotes/{id}/fullsize"),
        }));
        if found.len() == 64 {
            break;
        }
    }
    found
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
    let mut extensions = serde_json::Map::new();
    let occurrences = emotes(&chat.content);
    if !occurrences.is_empty() {
        extensions.insert("chatEmotes".into(), occurrences.into());
    }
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
        extensions,
    })
}
