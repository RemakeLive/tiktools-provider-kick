#![forbid(unsafe_code)]
mod chat;
mod provider;
mod transport;

fn main() -> std::io::Result<()> {
    provider::run()
}

#[cfg(test)]
mod tests {
    use crate::chat::decode;
    use serde_json::json;

    fn message() -> serde_json::Value {
        json!({"id":"event", "chatroom_id":42,"content":"hola", "sender":{"id":123,"username":"Demo"}})
    }

    #[test]
    fn accepts_string_encoded_data_and_exact_byte_limit() {
        let mut chat = message();
        chat["content"] = "🎵".repeat(1024).into();
        let data = serde_json::to_string(&chat.to_string()).unwrap();
        assert!(decode(&data, 42).is_some());
        chat["content"] = "🎵".repeat(1025).into();
        assert!(decode(&chat.to_string(), 42).is_none());
    }

    #[test]
    fn rejects_cross_room_messages_and_unstable_identity() {
        let mut chat = message();
        assert!(decode(&chat.to_string(), 43).is_none());
        chat["sender"]["id"] = 0.into();
        assert!(decode(&chat.to_string(), 42).is_none());
        let mut chat = message();
        chat["id"] = "".into();
        assert!(decode(&chat.to_string(), 42).is_none());
    }
}

#[cfg(test)]
mod emote_tests {
    use crate::chat::decode;
    use serde_json::{json, Value};

    fn metadata(text: &str) -> Value {
        let message = json!({"id":"m", "chatroom_id":42, "content":text,
            "sender":{"id":1,"username":"Demo"}});
        let event = decode(&message.to_string(), 42).unwrap();
        let wire = serde_json::to_value(event).unwrap();
        assert_eq!(wire["payload"]["comment"], text);
        wire["extensions"]["chatEmotes"].clone()
    }

    #[test]
    fn preserves_repeated_markers_after_unicode_and_ignores_plain_names() {
        let token = "[emote:37236:ThisIsFine]";
        let prefix = "🎵 ThisIsFine ";
        let items = metadata(&format!("{prefix}{token}{token}"));
        let index = prefix.encode_utf16().count();
        assert_eq!(
            items[0],
            json!({"id":"37236","shortcode":token,"index":index,
            "imageUrl":"https://files.kick.com/emotes/37236/fullsize"})
        );
        assert_eq!(items[1]["index"], index + token.len());
        assert_eq!(items.as_array().unwrap().len(), 2);
    }

    #[test]
    fn malformed_markers_stay_plain_text_and_occurrences_are_bounded() {
        for text in [
            "[emote:0:a]",
            "[emote:1:]",
            "[emote:1:x:y]",
            "[emote:../:x]",
            "[emote:2:x",
        ] {
            assert!(metadata(text).is_null());
        }
        assert_eq!(
            metadata(&"[emote:1:x]".repeat(65))
                .as_array()
                .unwrap()
                .len(),
            64
        );
    }
}
