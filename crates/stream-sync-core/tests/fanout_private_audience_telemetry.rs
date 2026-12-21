//! Fanout telemetry must account for private-control-dock recipients (RED seam B).

use axum::http::header;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use stream_sync_core::test_support::handle_eventsub_notification;
use stream_sync_core::{AppState, OverlayConfig, OverlayServer};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tracing::instrument::WithSubscriber;
use uuid::Uuid;

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);
static TEST_SETUP_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const PII_PROBE_USER: &str = "ZzTelemetryPiiProbeUser_9xQ";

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
        "streamsync-private-audience-telemetry-{}-{n}",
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
) -> HashMap<String, String> {
    let mut matches: Vec<_> = log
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
    parse_telemetry_line_fields(matches.pop().expect("one line"))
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
    Arc<AppState>,
    tokio::task::JoinHandle<()>,
) {
    let _guard = TEST_SETUP_LOCK.lock().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().unwrap().port();
    let userdata = test_userdata_dir();
    let config = OverlayConfig {
        port,
        repo_root: repo_root(),
        readonly: false,
        userdata_root: Some(userdata),
        secret_store: None,
    };
    let (router, state, _) = OverlayServer::new(config)
        .build_app()
        .await
        .expect("build_app");
    let handle = tokio::spawn(
        async move {
            axum::serve(listener, router).await.ok();
        }
        .with_current_subscriber(),
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    (port, state, handle)
}

async fn connect_feed(
    port: u16,
    profile: &str,
    audience: Option<&str>,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>
{
    let mut url = format!(
        "ws://127.0.0.1:{port}/ws/feed?profile={}",
        urlencoding::encode(profile)
    );
    if let Some(audience) = audience {
        url.push_str("&audience=");
        url.push_str(audience);
    }
    let origin = format!("http://127.0.0.1:{port}");
    let mut req = url.into_client_request().unwrap();
    req.headers_mut()
        .insert(header::ORIGIN, origin.parse().unwrap());
    tokio_tungstenite::connect_async(req)
        .await
        .expect("ws connect")
        .0
}

async fn drain_bootstrap(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) {
    let deadline = std::time::Instant::now() + Duration::from_millis(800);
    while std::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let msg = tokio::time::timeout(remaining, ws.next()).await;
        let Ok(Some(Ok(Message::Text(t)))) = msg else {
            break;
        };
        if let Ok(v) = serde_json::from_str::<Value>(&t) {
            if v.get("type").and_then(|x| x.as_str()) == Some("events-dock-config") {
                return;
            }
        }
    }
}

async fn recv_json_of_type(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    ty: &str,
) -> Value {
    let deadline = std::time::Instant::now() + Duration::from_millis(1500);
    while std::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let msg = tokio::time::timeout(remaining, ws.next()).await;
        let Ok(Some(Ok(Message::Text(t)))) = msg else {
            continue;
        };
        if let Ok(v) = serde_json::from_str::<Value>(&t) {
            if v.get("type").and_then(|x| x.as_str()) == Some(ty) {
                return v;
            }
        }
    }
    panic!("timed out waiting for {ty}");
}

async fn authorize_private_dock(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    token: &str,
) {
    ws.send(Message::Text(
        json!({ "type": "auth", "token": token, "platform": "twitch" }).to_string(),
    ))
    .await
    .expect("auth send");
    let ok = recv_json_of_type(ws, "auth-ok").await;
    assert_eq!(ok.get("type"), Some(&json!("auth-ok")));
    assert_eq!(ok.get("privateFeed"), Some(&json!(true)));
}

#[tokio::test(flavor = "current_thread")]
async fn live_subscribe_fanout_logs_private_control_dock_when_recipient_present() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
    let (port, state, handle) = spawn_server().await;
    let profile = "H&H2";
    let dock = state.dock_credentials.issue("twitch", profile).unwrap();

    let mut overlay = connect_feed(port, profile, None).await;
    drain_bootstrap(&mut overlay).await;
    let mut private = connect_feed(port, profile, None).await;
    drain_bootstrap(&mut private).await;
    authorize_private_dock(&mut private, &dock.token).await;

    let event = json!({
        "user_name": PII_PROBE_USER,
        "tier": "1000",
        "is_gift": false,
    });
    handle_eventsub_notification(&state, &state.feed, "channel.subscribe", &event).await;

    let _alert_overlay = recv_json_of_type(&mut overlay, "event-alert").await;
    let _alert_private = recv_json_of_type(&mut private, "event-alert").await;
    let _dock_overlay = recv_json_of_type(&mut overlay, "dock-event").await;

    let captured = logs(&log_buf);
    let accepted = assert_exactly_one_telemetry_line(
        &captured,
        &[
            ("phase", "eventsub_accepted"),
            ("sub_type", "channel.subscribe"),
            ("event_type", "sub"),
            ("source", "live-twitch-eventsub"),
        ],
        "EventSub acceptance with private dock connected",
    );
    let delivery_id = accepted
        .get("delivery_id")
        .map(String::as_str)
        .expect("delivery_id");
    assert!(Uuid::parse_str(delivery_id).is_ok());

    assert_exactly_one_telemetry_line(
        &captured,
        &[
            ("delivery_id", delivery_id),
            ("profile_id", profile),
            ("audience", "public-overlay"),
            ("source", "live-twitch-eventsub"),
            ("event_type", "sub"),
        ],
        "public-overlay fanout bucket",
    );

    assert_exactly_one_telemetry_line(
        &captured,
        &[
            ("delivery_id", delivery_id),
            ("profile_id", profile),
            ("audience", "private-control-dock"),
            ("delivered", "1"),
            ("failed_or_timeout", "0"),
            ("source", "live-twitch-eventsub"),
            ("event_type", "sub"),
        ],
        "private-control-dock fanout bucket when private recipient present",
    );

    handle.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn live_subscribe_fanout_omits_private_control_dock_without_private_recipient() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
    let (port, state, handle) = spawn_server().await;
    let profile = "H&H2";

    let mut overlay = connect_feed(port, profile, None).await;
    drain_bootstrap(&mut overlay).await;

    let event = json!({
        "user_name": PII_PROBE_USER,
        "tier": "1000",
        "is_gift": false,
    });
    handle_eventsub_notification(&state, &state.feed, "channel.subscribe", &event).await;
    let alert = recv_json_of_type(&mut overlay, "event-alert").await;
    let _dock = recv_json_of_type(&mut overlay, "dock-event").await;
    let delivery_id = alert
        .get("deliveryId")
        .and_then(|v| v.as_str())
        .expect("deliveryId on alert");

    let captured = logs(&log_buf);
    assert_eq!(
        count_telemetry_lines_matching(
            &captured,
            &[
                ("delivery_id", delivery_id),
                ("audience", "private-control-dock"),
            ],
        ),
        0,
        "private-control-dock bucket must not appear without private recipients; log:\n{captured}"
    );

    handle.abort();
}