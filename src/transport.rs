use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot},
    time::{sleep_until, timeout, Instant},
};
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};
use tracing::warn;

const RESOLVE_URL: &str = "https://kick.com/api/v2/channels";
const API_BASE: &str = "https://web.kick.com/api/v1";
const USER_AGENT: &str =
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36";
const STARTUP_BUDGET: Duration = Duration::from_secs(8);
static GUEST_COUNTER: AtomicU64 = AtomicU64::new(0);

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub struct Connection {
    pub room: u64,
    pub messages: mpsc::Receiver<String>,
    pub lost: Arc<AtomicU64>,
    pub closed: oneshot::Receiver<()>,
    shutdown: Option<oneshot::Sender<()>>,
}

impl Connection {
    pub async fn close(mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
    }
}

#[derive(Clone, Copy)]
enum Stage {
    Resolve,
    Negotiate,
    Token,
    Connect,
    Subscribe,
}

impl Stage {
    fn label(self) -> &'static str {
        match self {
            Stage::Resolve => "channel resolve",
            Stage::Negotiate => "realtime negotiate",
            Stage::Token => "realtime token",
            Stage::Connect => "websocket connect",
            Stage::Subscribe => "chat subscription",
        }
    }
}

pub async fn connect(channel: String) -> Result<Connection, String> {
    let stage = Arc::new(Mutex::new(Stage::Resolve));
    let guarded = stage.clone();
    match timeout(STARTUP_BUDGET, open(channel, guarded)).await {
        Ok(result) => result,
        Err(_) => Err(format!(
            "Kick {} timed out after {}s startup budget",
            stage.lock().unwrap().label(),
            STARTUP_BUDGET.as_secs()
        )),
    }
}

fn guest_id() -> String {
    let counter = GUEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    format!("guest-{}-{nanos}-{counter}", std::process::id())
}

fn http_client() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .user_agent(USER_AGENT)
        .build()
        .map_err(|e| format!("Kick HTTP client failed: {e}"))
}

async fn post_json(
    client: &reqwest::Client,
    path: &str,
    body: Value,
    stage: Stage,
) -> Result<Value, String> {
    let response = client
        .post(format!("{API_BASE}{path}"))
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("Kick {} failed: {e}", stage.label()))?;
    let status = response.status();
    let value: Value = response
        .json()
        .await
        .map_err(|e| format!("Kick {} returned invalid JSON: {e}", stage.label()))?;
    if !status.is_success() {
        return Err(format!(
            "Kick {} failed with HTTP {status}: {}",
            stage.label(),
            value
        ));
    }
    Ok(value)
}

async fn fetch_token(client: &reqwest::Client, client_id: &str) -> Result<String, String> {
    let value = post_json(
        client,
        "/realtime/auth/connection",
        json!({"client_id": client_id}),
        Stage::Token,
    )
    .await?;
    value
        .get("data")
        .and_then(|d| d.get("token"))
        .and_then(|t| t.as_str())
        .filter(|t| !t.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("Kick {} returned no token: {value}", Stage::Token.label()))
}

async fn await_reply(socket: &mut Socket, id: u64) -> Result<Value, String> {
    loop {
        let frame = socket
            .next()
            .await
            .ok_or_else(|| "Kick websocket closed during handshake".to_string())?
            .map_err(|e| format!("Kick websocket failed during handshake: {e}"))?;
        let text = match frame {
            Message::Text(text) => text,
            Message::Ping(data) => {
                socket
                    .send(Message::Pong(data))
                    .await
                    .map_err(|e| format!("Kick websocket pong failed: {e}"))?;
                continue;
            }
            Message::Close(_) => return Err("Kick websocket closed during handshake".into()),
            _ => continue,
        };
        for line in text.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(line)
                .map_err(|e| format!("Kick websocket returned invalid JSON: {e}"))?;
            if is_server_ping(&value) {
                socket
                    .send(Message::Text("{}".into()))
                    .await
                    .map_err(|e| format!("Kick websocket pong failed: {e}"))?;
                continue;
            }
            if value.get("id").and_then(Value::as_u64) == Some(id) {
                return Ok(value);
            }
        }
    }
}

/// Centrifugo server pings arrive as frames without `id`/`push` (often `{}`;
/// the web client answers any such frame with an empty `{}` pong).
fn is_server_ping(value: &Value) -> bool {
    value.get("ping").is_some()
        || (value.get("id").is_none()
            && value.get("push").is_none()
            && value.get("error").is_none())
}

fn reply_error(value: &Value) -> Option<String> {
    value.get("error").map(|e| e.to_string())
}

async fn open(channel: String, stage: Arc<Mutex<Stage>>) -> Result<Connection, String> {
    let client = http_client()?;

    *stage.lock().unwrap() = Stage::Resolve;
    let resolved = client
        .get(format!("{RESOLVE_URL}/{channel}"))
        .send()
        .await
        .map_err(|e| {
            format!(
                "Kick {} failed for '{channel}': {e}",
                Stage::Resolve.label()
            )
        })?;
    let status = resolved.status();
    let info: Value = resolved
        .json()
        .await
        .map_err(|e| format!("Kick {} returned invalid JSON: {e}", Stage::Resolve.label()))?;
    if !status.is_success() {
        return Err(format!(
            "Kick {} failed for '{channel}' with HTTP {status}",
            Stage::Resolve.label()
        ));
    }
    let channel_id = info.get("id").and_then(Value::as_u64).ok_or_else(|| {
        format!(
            "Kick {} returned no channel id for '{channel}'",
            Stage::Resolve.label()
        )
    })?;
    let room = info
        .get("chatroom")
        .and_then(|r| r.get("id"))
        .and_then(Value::as_u64)
        .filter(|id| *id != 0)
        .ok_or_else(|| {
            format!(
                "Kick {} returned no chatroom id for '{channel}'",
                Stage::Resolve.label()
            )
        })?;

    *stage.lock().unwrap() = Stage::Negotiate;
    let client_id = guest_id();
    let negotiated = post_json(
        &client,
        &format!("/realtime/channels/{channel_id}/chat/connection"),
        json!({
            "client": {"id": client_id, "type": "web"},
            "capabilities": {"accepted_providers": [{"provider": "pusher"}, {"provider": "centrifugo"}]},
        }),
        Stage::Negotiate,
    )
    .await?;
    let connections = negotiated
        .get("data")
        .and_then(|d| d.get("connections"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let url = connections
        .iter()
        .find(|c| c.get("provider").and_then(Value::as_str) == Some("centrifugo"))
        .and_then(|c| c.get("credentials"))
        .and_then(|c| c.get("url"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| {
            let providers: Vec<&str> = connections
                .iter()
                .filter_map(|c| c.get("provider").and_then(Value::as_str))
                .collect();
            format!(
                "Kick {} returned no Centrifugo connection (providers: {})",
                Stage::Negotiate.label(),
                providers.join(", ")
            )
        })?;

    *stage.lock().unwrap() = Stage::Token;
    let token = fetch_token(&client, &client_id).await?;

    *stage.lock().unwrap() = Stage::Connect;
    let (mut socket, _) = connect_async(url.as_str())
        .await
        .map_err(|e| format!("Kick {} failed: {e}", Stage::Connect.label()))?;
    socket
        .send(Message::Text(
            json!({"id": 1, "connect": {"token": token}}).to_string(),
        ))
        .await
        .map_err(|e| format!("Kick {} send failed: {e}", Stage::Connect.label()))?;
    let reply = await_reply(&mut socket, 1).await?;
    if let Some(error) = reply_error(&reply) {
        return Err(format!("Kick {} rejected: {error}", Stage::Connect.label()));
    }
    let connect = reply
        .get("connect")
        .ok_or_else(|| {
            format!(
                "Kick {} returned no connect reply: {reply}",
                Stage::Connect.label()
            )
        })?
        .clone();
    let ttl = connect.get("ttl").and_then(Value::as_u64).unwrap_or(0);
    let expires = connect
        .get("expires")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    *stage.lock().unwrap() = Stage::Subscribe;
    let channel_name = format!("chatrooms.{room}.v2");
    socket
        .send(Message::Text(
            json!({"id": 2, "subscribe": {"channel": channel_name}}).to_string(),
        ))
        .await
        .map_err(|e| format!("Kick {} send failed: {e}", Stage::Subscribe.label()))?;
    let reply = await_reply(&mut socket, 2).await?;
    if let Some(error) = reply_error(&reply) {
        return Err(format!(
            "Kick {} rejected for '{channel}': {error}",
            Stage::Subscribe.label()
        ));
    }

    let (tx, messages) = mpsc::channel(128);
    let lost = Arc::new(AtomicU64::new(0));
    let (done, closed) = oneshot::channel();
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    tokio::spawn(read_loop(
        socket,
        tx,
        lost.clone(),
        done,
        shutdown_rx,
        client,
        client_id,
        expires,
        ttl,
    ));
    Ok(Connection {
        room,
        messages,
        lost,
        closed,
        shutdown: Some(shutdown_tx),
    })
}

fn push_payload(publication: &Value) -> Option<String> {
    let data = publication.get("data")?;
    if let Some(envelope) = data.as_object() {
        if envelope.contains_key("event") {
            if let Some(event) = envelope.get("event").and_then(Value::as_str) {
                if event != r"App\Events\ChatMessageEvent" {
                    return None;
                }
            }
            return match envelope.get("data") {
                Some(Value::String(text)) => Some(text.clone()),
                Some(other) => Some(other.to_string()),
                None => None,
            };
        }
    }
    Some(data.to_string())
}

fn refresh_deadline(expires: bool, ttl: u64) -> Option<Instant> {
    (expires && ttl > 0)
        .then(|| Instant::now() + Duration::from_secs(ttl.saturating_sub(60).max(30)))
}

#[allow(clippy::too_many_arguments)]
async fn read_loop(
    mut socket: Socket,
    tx: mpsc::Sender<String>,
    lost: Arc<AtomicU64>,
    done: oneshot::Sender<()>,
    mut shutdown: oneshot::Receiver<()>,
    client: reqwest::Client,
    client_id: String,
    expires: bool,
    ttl: u64,
) {
    let mut next_id = 3u64;
    let mut refresh_at = refresh_deadline(expires, ttl);
    'outer: loop {
        tokio::select! {
            _ = &mut shutdown => break,
            _ = async {
                match refresh_at {
                    Some(at) => sleep_until(at).await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                match fetch_token(&client, &client_id).await {
                    Ok(token) => {
                        let frame = json!({"id": next_id, "refresh": {"token": token}});
                        next_id += 1;
                        if socket.send(Message::Text(frame.to_string())).await.is_err() {
                            break;
                        }
                        refresh_at = refresh_deadline(expires, ttl);
                    }
                    Err(error) => {
                        warn!("Kick realtime token refresh failed: {error}");
                        break;
                    }
                }
            }
            frame = socket.next() => {
                let Some(frame) = frame else { break };
                let text = match frame {
                    Ok(Message::Text(text)) => text,
                    Ok(Message::Ping(data)) => {
                        if socket.send(Message::Pong(data)).await.is_err() {
                            break;
                        }
                        continue;
                    }
                    Ok(_) => continue,
                    Err(error) => {
                        warn!("Kick websocket failed: {error}");
                        break;
                    }
                };
                for line in text.lines() {
                    if line.trim().is_empty() {
                        continue;
                    }
                    let Ok(value) = serde_json::from_str::<Value>(line) else {
                        warn!("Kick websocket returned invalid JSON");
                        continue;
                    };
                    if is_server_ping(&value) {
                        // Centrifugo expects an empty frame as the pong reply.
                        if socket.send(Message::Text("{}".into())).await.is_err() {
                            break 'outer;
                        }
                        continue;
                    }
                    if let Some(error) = reply_error(&value) {
                        warn!("Kick realtime command failed: {error}");
                        break 'outer;
                    }
                    let Some(push) = value.get("push") else { continue };
                    if push.get("unsubscribe").is_some() {
                        warn!("Kick realtime subscription ended by server");
                        break 'outer;
                    }
                    let Some(publication) = push.get("pub") else { continue };
                    let Some(payload) = push_payload(publication) else { continue };
                    if tx.try_send(payload).is_err() {
                        lost.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }
    }
    let _ = done.send(());
}

#[cfg(test)]
mod tests {
    use super::{guest_id, is_server_ping, push_payload, reply_error};
    use serde_json::json;

    #[test]
    fn extracts_chat_payload_from_centrifugo_envelope() {
        let publication = json!({
            "data": {
                "event": "App\\Events\\ChatMessageEvent",
                "data": "{\"id\":\"m1\"}"
            }
        });
        assert_eq!(
            push_payload(&publication).as_deref(),
            Some("{\"id\":\"m1\"}")
        );
    }

    #[test]
    fn ignores_non_chat_envelopes_and_surfaces_reply_errors() {
        let other = json!({"data": {"event": "App\\Events\\Other", "data": "{}"}});
        assert!(push_payload(&other).is_none());
        let reply = json!({"id": 2, "error": {"code": 103, "message": "bad channel"}});
        assert_eq!(
            reply_error(&reply).as_deref(),
            Some("{\"code\":103,\"message\":\"bad channel\"}")
        );
    }

    #[test]
    fn server_ping_is_frame_without_id_or_push() {
        assert!(is_server_ping(&json!({})));
        assert!(is_server_ping(&json!({"ping": {}})));
        assert!(!is_server_ping(&json!({"id": 3, "refresh": {}})));
        assert!(!is_server_ping(&json!({"push": {"pub": {}}})));
        assert!(!is_server_ping(&json!({"id": 2, "error": {"code": 103}})));
    }

    #[test]
    fn guest_ids_are_unique() {
        assert_ne!(guest_id(), guest_id());
    }
}
