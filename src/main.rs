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
