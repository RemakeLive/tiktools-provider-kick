use kick_rust::{KickClient, KickWebSocketOptions};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
use tokio::sync::{mpsc, oneshot};

pub struct Connection {
    pub room: u64,
    pub messages: mpsc::Receiver<String>,
    pub lost: Arc<AtomicU64>,
    pub closed: oneshot::Receiver<()>,
    client: KickClient,
}

impl Connection {
    pub async fn close(self) {
        let _ = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            self.client.disconnect(),
        )
        .await;
    }
}

pub async fn connect(channel: String) -> Option<Connection> {
    // The library's room lookup can block in libcurl. Keep the SDK timeout
    // and host EOF reader responsive even while DNS or HTTP is stalled.
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || runtime.block_on(open(channel)))
        .await
        .ok()?
}

async fn open(channel: String) -> Option<Connection> {
    let client = KickClient::with_options(KickWebSocketOptions {
        auto_reconnect: false,
        rotate_user_agent: false,
        custom_user_agent: Some("tiktools-provider-kick/0.1.0".into()),
        ..Default::default()
    });
    let (tx, messages) = mpsc::channel(128);
    let lost = Arc::new(AtomicU64::new(0));
    let dropped = lost.clone();
    let subscribed = Arc::new(AtomicBool::new(false));
    let confirmed = subscribed.clone();
    let (ready, mut ack) = mpsc::channel(1);
    let (done, mut closed) = oneshot::channel();
    let done = std::sync::Mutex::new(Some(done));
    client
        .on_disconnected(move |_| {
            if let Some(sender) = done.lock().unwrap().take() {
                let _ = sender.send(());
            }
        })
        .await;
    client
        .on_ready(move |_| {
            confirmed.store(true, Ordering::Release);
            let _ = ready.try_send(());
        })
        .await;
    client
        .on_raw_message(move |msg| {
            if subscribed.load(Ordering::Acquire)
                && msg.event_type == r"App\Events\ChatMessageEvent"
                && (msg.data.len() > 65536 || tx.try_send(msg.data).is_err())
            {
                dropped.fetch_add(1, Ordering::Relaxed);
            }
        })
        .await;
    client.connect(&channel).await.ok()?;
    let room = client.get_channel_id().await;
    if room == 0 {
        return None;
    }
    tokio::select! {
        biased;
        _ = &mut closed => return None,
        Some(()) = ack.recv() => {},
        _ = tokio::time::sleep(std::time::Duration::from_secs(6)) => return None,
    }
    Some(Connection {
        room,
        messages,
        lost,
        closed,
        client,
    })
}
