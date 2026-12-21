//! WS ingress for overlay-telemetry acks (F6).

use axum::http::header;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use stream_sync_core::{OverlayConfig, OverlayServer};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);
static TEST_SETUP_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const DELIVERY_ID: &str = "aaaaaaaa-bbbb-4ccc-dddd-eeeeeeeeeeee";

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("workspace root")
        .to_path_buf()
}

fn test_userdata_dir() -> PathBuf {
    let n = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "streamsync-overlay-telemetry-ws-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("mkdir");
    dir
}

#[derive(Clone)]
struct CaptureLog(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CaptureLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CaptureLog {
    type Writer = Self;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

fn install_log_capture() -> Arc<Mutex<Vec<u8>>> {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let writer = CaptureLog(buf.clone());
    let _ = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_max_level(tracing::Level::INFO)
        .with_writer(writer)
        .try_init();
    buf
}

fn logs(buf: &Arc<Mutex<Vec<u8>>>) -> String {
    String::from_utf8_lossy(&buf.lock().unwrap()).into_owned()
}

async fn spawn_server() -> (
    u16,
    tokio::task::JoinHandle<()>,
) {
    let _guard = TEST_SETUP_LOCK.lock().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().unwrap().port();
    let config = OverlayConfig {
        port,
        repo_root: repo_root(),
        readonly: false,
        userdata_root: Some(test_userdata_dir()),
        secret_store: None,
    };
    let (router, _, _) = OverlayServer::new(config)
        .build_app()
        .await
        .expect("build");
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.ok();
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    (port, handle)
}

async fn connect_feed_public(
    port: u16,
    profile: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>
{
    let url = format!(
        "ws://127.0.0.1:{port}/ws/feed?profile={}&audience=overlay",
        urlencoding::encode(profile)
    );
    let origin = format!("http://127.0.0.1:{port}");
    let mut req = url.into_client_request().unwrap();
    req.headers_mut()
        .insert(header::ORIGIN, origin.parse().unwrap());
    let (ws, _) = tokio_tungstenite::connect_async(req)
        .await
        .expect("connect");
    ws
}

async fn drain_bootstrap(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) {
    let deadline = std::time::Instant::now() + Duration::from_millis(800);
    while std::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if let Ok(Some(Ok(Message::Text(t)))) = tokio::time::timeout(remaining, ws.next()).await {
            if let Ok(v) = serde_json::from_str::<Value>(&t) {
                if v.get("type").and_then(|x| x.as_str()) == Some("events-dock-config") {
                    return;
                }
            }
        }
    }
}

#[tokio::test]
async fn valid_overlay_telemetry_logged_with_registry_profile() {
    let log_buf = install_log_capture();
    let (port, handle) = spawn_server().await;
    let profile = "H&H2";
    let mut ws = connect_feed_public(port, profile).await;
    drain_bootstrap(&mut ws).await;

    let payload = json!({
        "type": "overlay-telemetry",
        "deliveryId": DELIVERY_ID,
        "phase": "ws_received",
        "reason": null,
        "profile_id": "evil-other",
        "source": "client-forged",
    });
    ws.send(Message::Text(payload.to_string()))
        .await
        .expect("send");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let captured = logs(&log_buf);
    assert!(
        captured.contains("phase=ws_received") && captured.contains(DELIVERY_ID),
        "expected accepted ack log line; got:\n{captured}"
    );
    assert!(
        captured.contains("profile_id=H&H2") || captured.contains("profile_id=H&amp;H2"),
        "profile must come from connection registry; got:\n{captured}"
    );
    assert!(
        !captured.contains("evil-other"),
        "client-supplied profile must be ignored"
    );
    assert!(!captured.contains("client-forged"));
    handle.abort();
}

#[tokio::test]
async fn invalid_overlay_telemetry_schema_single_reject_line() {
    let log_buf = install_log_capture();
    let (port, handle) = spawn_server().await;
    let mut ws = connect_feed_public(port, "default").await;
    drain_bootstrap(&mut ws).await;

    ws.send(Message::Text(
        json!({
            "type": "overlay-telemetry",
            "deliveryId": DELIVERY_ID,
            "phase": "not_a_real_phase",
        })
        .to_string(),
    ))
    .await
    .expect("send");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let captured = logs(&log_buf);
    assert!(
        captured.contains("phase=reject") && captured.contains("code=schema"),
        "expected bounded schema reject; got:\n{captured}"
    );
    assert!(
        !captured.contains("not_a_real_phase"),
        "reject line must not echo client phase"
    );
    handle.abort();
}

#[tokio::test]
async fn overlay_telemetry_dedupes_delivery_phase_per_connection() {
    let log_buf = install_log_capture();
    let (port, handle) = spawn_server().await;
    let mut ws = connect_feed_public(port, "default").await;
    drain_bootstrap(&mut ws).await;

    let payload = json!({
        "type": "overlay-telemetry",
        "deliveryId": DELIVERY_ID,
        "phase": "enqueued",
        "reason": null,
    });
    let text = payload.to_string();
    ws.send(Message::Text(text.clone())).await.expect("send1");
    ws.send(Message::Text(text)).await.expect("send2");
    tokio::time::sleep(Duration::from_millis(250)).await;

    let captured = logs(&log_buf);
    let accepted = captured.matches("phase=enqueued").count();
    assert_eq!(
        accepted, 1,
        "duplicate (deliveryId, phase) must dedupe; log:\n{captured}"
    );
    handle.abort();
}

#[tokio::test]
async fn overlay_telemetry_rate_cap_enforced_per_connection() {
    let log_buf = install_log_capture();
    let (port, handle) = spawn_server().await;
    let mut ws = connect_feed_public(port, "cap-test").await;
    drain_bootstrap(&mut ws).await;

    for i in 0..121 {
        let id = format!("{:08x}-bbbb-4ccc-dddd-eeeeeeeeeeee", i);
        let msg = json!({
            "type": "overlay-telemetry",
            "deliveryId": id,
            "phase": "ws_received",
            "reason": null,
        });
        ws.send(Message::Text(msg.to_string()))
            .await
            .expect("send");
    }
    tokio::time::sleep(Duration::from_millis(400)).await;

    let captured = logs(&log_buf);
    assert!(
        captured.contains("rate_limit") || captured.contains("rate_limit_exceeded"),
        "expected rate-limit diagnostic after 121 acks/min; got:\n{captured}"
    );
    let accepted = captured.matches("phase=ws_received").count();
    assert!(
        accepted <= 120,
        "at most 120 ws_received acks accepted per minute; saw {accepted}"
    );
    handle.abort();
}