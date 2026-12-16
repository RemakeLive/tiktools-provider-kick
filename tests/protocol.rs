// Same SDK and subscription handler, with a deterministic transport in a child process.
#[path = "../src/chat.rs"]
mod chat;
#[path = "../src/provider.rs"]
mod provider;
use serde_json::{json, Value};
use std::{
    io::{Read, Write},
    process::{Command, Stdio},
};

mod transport {
    use std::sync::atomic::AtomicU64;
    use tokio::sync::mpsc;
    pub struct Connection {
        pub room: u64,
        pub messages: mpsc::Receiver<String>,
        pub lost: AtomicU64,
        pub closed: std::future::Pending<()>,
    }
    impl Connection {
        pub async fn close(self) {}
    }
    pub async fn connect(name: String) -> Result<Connection, String> {
        assert_eq!(name, "demo");
        let (tx, messages) = mpsc::channel(8);
        let first = serde_json::json!({
            "id":"m1","chatroom_id":42,"content":"hola 🎵",
            "created_at":"2026-01-01T00:00:00Z",
            "sender":{"id":123,"username":"Demo","slug":"demo"}
        });
        let mut second = first.clone();
        second["id"] = "m2".into();
        for msg in [
            "broken".into(),
            first.to_string(),
            first.to_string(),
            second.to_string(),
        ] {
            tx.try_send(msg).unwrap();
        }
        Ok(Connection {
            room: 42,
            messages,
            lost: AtomicU64::new(2),
            closed: std::future::pending(),
        })
    }
}

fn frame(reader: &mut impl Read) -> Value {
    let mut header = [0; 4];
    reader.read_exact(&mut header).unwrap();
    let size = u32::from_be_bytes(header) as usize;
    assert!(size <= 4 * 1024 * 1024);
    let mut data = vec![0; size];
    reader.read_exact(&mut data).unwrap();
    serde_json::from_slice(&data).unwrap()
}

fn check(mock: bool) {
    let mut command = if mock {
        let mut c = Command::new(std::env::current_exe().unwrap());
        c.arg("--fixture");
        c
    } else {
        Command::new(env!("CARGO_BIN_EXE_tiktools-provider-kick"))
    };
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = child.stdout.take().unwrap();
    let mut input = child.stdin.take().unwrap();
    assert_eq!(
        frame(&mut output),
        json!({"kind":"hello","id":"org.remakelive.kick","protocol":1})
    );
    let channel = if mock { "@Demo" } else { "invalid channel" };
    let req = json!({"command":"subscribe","stream":"s1","channel":channel}).to_string();
    input.write_all(&(req.len() as u32).to_be_bytes()).unwrap();
    input.write_all(req.as_bytes()).unwrap();
    if mock {
        let mut next = || {
            let msg = frame(&mut output)["batch"]["messages"][0].clone();
            assert_eq!(msg["stream"], "s1");
            msg
        };
        let start = next();
        assert_eq!(start["kind"], "session_start");
        assert_eq!(start["channel"]["id"], "@Demo");
        assert_eq!(start["channel"]["roomId"], "42");
        assert_eq!(next()["lost"], 2);
        let chat = next();
        assert_eq!(chat["event"]["user"]["id"], "123");
        assert_eq!(chat["event"]["occurredAt"], 1767225600000u64);
        assert_eq!(chat["event"]["payload"]["comment"], "hola 🎵");
        assert_eq!(chat["event"]["sourceEventId"], "m1");
        assert_eq!(next()["event"]["sourceEventId"], "m2");
    } else {
        assert_eq!(frame(&mut output)["kind"], "failure");
    }
    drop(input);
    assert!(child.wait().unwrap().success());
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("--fixture") {
        provider::run().unwrap();
        return;
    }
    std::thread::spawn(|| {
        std::thread::sleep(std::time::Duration::from_secs(10));
        eprintln!("Provider did not complete the handshake or exit after EOF");
        std::process::exit(1);
    });
    check(false);
    check(true);
}
