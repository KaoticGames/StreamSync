//! WS ingress for overlay-telemetry acks (F6).

use axum::http::header;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use stream_sync_core::{OverlayConfig, OverlayServer};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tracing::instrument::WithSubscriber;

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

/// Per-test scoped subscriber (no global `try_init`). These tests use
/// `#[tokio::test(flavor = "current_thread")]` so spawned server tasks stay on this thread.
struct LogCaptureGuard {
    buf: Arc<Mutex<Vec<u8>>>,
    _subscriber_guard: tracing::subscriber::DefaultGuard,
}

fn begin_log_capture() -> LogCaptureGuard {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let writer = CaptureLog(buf.clone());
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_max_level(tracing::Level::INFO)
        .with_writer(writer)
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);
    LogCaptureGuard {
        buf,
        _subscriber_guard: guard,
    }
}

fn logs(buf: &Arc<Mutex<Vec<u8>>>) -> String {
    String::from_utf8_lossy(&buf.lock().unwrap()).into_owned()
}

fn parse_telemetry_line_fields(line: &str) -> HashMap<String, String> {
    let mut fields = HashMap::new();
    let mut i = 0usize;
    let bytes = line.as_bytes();
    while i < bytes.len() {
        while i < bytes.len() && bytes[i] == b' ' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let key_start = i;
        while i < bytes.len() && bytes[i] != b'=' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let key = &line[key_start..i];
        i += 1;
        let value = if i < bytes.len() && bytes[i] == b'"' {
            i += 1;
            let val_start = i;
            while i < bytes.len() && bytes[i] != b'"' {
                i += 1;
            }
            let v = line[val_start..i].to_string();
            if i < bytes.len() {
                i += 1;
            }
            v
        } else {
            let val_start = i;
            while i < bytes.len() && bytes[i] != b' ' {
                i += 1;
            }
            line[val_start..i].to_string()
        };
        fields.insert(key.to_string(), value);
    }
    fields
}

fn assert_exactly_one_telemetry_line(
    log: &str,
    required: &[(&str, &str)],
    context: &str,
) {
    let matches: Vec<_> = log
        .lines()
        .filter(|line| {
            let fields = parse_telemetry_line_fields(line);
            required
                .iter()
                .all(|(key, want)| fields.get(*key).map(String::as_str) == Some(*want))
        })
        .collect();
    assert_eq!(
        matches.len(),
        1,
        "{context}: expected exactly one telemetry line with {:?}; found {} in:\n{log}",
        required,
        matches.len()
    );
}

fn count_telemetry_lines_matching(log: &str, required: &[(&str, &str)]) -> usize {
    log.lines()
        .filter(|line| {
            let fields = parse_telemetry_line_fields(line);
            required
                .iter()
                .all(|(key, want)| fields.get(*key).map(String::as_str) == Some(*want))
        })
        .count()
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
    let handle = tokio::spawn(
        async move {
            axum::serve(listener, router).await.ok();
        }
        .with_current_subscriber(),
    );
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

#[tokio::test(flavor = "current_thread")]
async fn valid_overlay_telemetry_logged_with_registry_profile() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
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
    assert_exactly_one_telemetry_line(
        &captured,
        &[
            ("phase", "ws_received"),
            ("delivery_id", DELIVERY_ID),
            ("profile_id", "H&H2"),
        ],
        "accepted overlay-telemetry ws_received",
    );
    assert!(
        !captured.contains("evil-other"),
        "client-supplied profile must be ignored after positive telemetry; got:\n{captured}"
    );
    assert!(
        !captured.contains("client-forged"),
        "client-supplied source must not appear after positive telemetry; got:\n{captured}"
    );
    handle.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_overlay_telemetry_schema_single_reject_line() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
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
    assert_exactly_one_telemetry_line(
        &captured,
        &[("phase", "reject"), ("code", "schema")],
        "schema reject for invalid overlay-telemetry phase",
    );
    assert!(
        !captured.contains("not_a_real_phase"),
        "reject line must not echo client phase after positive reject telemetry; got:\n{captured}"
    );
    handle.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn overlay_telemetry_dedupes_delivery_phase_per_connection() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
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
    let accepted = count_telemetry_lines_matching(
        &captured,
        &[
            ("phase", "enqueued"),
            ("delivery_id", DELIVERY_ID),
        ],
    );
    assert_eq!(
        accepted, 1,
        "duplicate (deliveryId, phase) must dedupe to one line; log:\n{captured}"
    );
    handle.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn overlay_telemetry_rate_cap_enforced_per_connection() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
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
    let sample_id = "00000000-bbbb-4ccc-dddd-eeeeeeeeeeee";
    assert_exactly_one_telemetry_line(
        &captured,
        &[
            ("phase", "ws_received"),
            ("delivery_id", sample_id),
        ],
        "at least one accepted ws_received before rate-limit assertion",
    );
    assert!(
        captured.contains("rate_limit") || captured.contains("rate_limit_exceeded"),
        "expected rate-limit diagnostic after 121 acks/min; got:\n{captured}"
    );
    let accepted = count_telemetry_lines_matching(&captured, &[("phase", "ws_received")]);
    assert!(
        accepted <= 120,
        "at most 120 ws_received acks accepted per minute; saw {accepted} in:\n{captured}"
    );
    handle.abort();
}

const UNREACHABLE_REASONS: &[&str] = &[
    "missing_delivery_id",
    "ws_parse_error",
    "font_load_timeout",
];

async fn send_reason_ack(port: u16, reason: &str) {
    let mut ws = connect_feed_public(port, "default").await;
    drain_bootstrap(&mut ws).await;
    ws.send(Message::Text(
        json!({
            "type": "overlay-telemetry",
            "deliveryId": DELIVERY_ID,
            "phase": "render_failed",
            "reason": reason,
        })
        .to_string(),
    ))
    .await
    .expect("send");
    tokio::time::sleep(Duration::from_millis(200)).await;
}

fn assert_no_accepted_render_failed(log: &str, delivery_id: &str) {
    let accepted = count_telemetry_lines_matching(
        log,
        &[
            ("phase", "render_failed"),
            ("delivery_id", delivery_id),
        ],
    );
    assert_eq!(
        accepted, 0,
        "unreachable reason must not produce accepted render_failed; saw {accepted} in:\n{log}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn overlay_telemetry_rejects_unreachable_reason_missing_delivery_id() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
    let (port, handle) = spawn_server().await;
    send_reason_ack(port, UNREACHABLE_REASONS[0]).await;
    let captured = logs(&log_buf);
    assert_exactly_one_telemetry_line(
        &captured,
        &[("phase", "reject"), ("code", "schema")],
        "schema reject for missing_delivery_id reason",
    );
    assert_no_accepted_render_failed(&captured, DELIVERY_ID);
    handle.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn overlay_telemetry_rejects_unreachable_reason_ws_parse_error() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
    let (port, handle) = spawn_server().await;
    send_reason_ack(port, UNREACHABLE_REASONS[1]).await;
    let captured = logs(&log_buf);
    assert_exactly_one_telemetry_line(
        &captured,
        &[("phase", "reject"), ("code", "schema")],
        "schema reject for ws_parse_error reason",
    );
    assert_no_accepted_render_failed(&captured, DELIVERY_ID);
    handle.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn overlay_telemetry_rejects_unreachable_reason_font_load_timeout() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
    let (port, handle) = spawn_server().await;
    send_reason_ack(port, UNREACHABLE_REASONS[2]).await;
    let captured = logs(&log_buf);
    assert_exactly_one_telemetry_line(
        &captured,
        &[("phase", "reject"), ("code", "schema")],
        "schema reject for font_load_timeout reason",
    );
    assert_no_accepted_render_failed(&captured, DELIVERY_ID);
    handle.abort();
}