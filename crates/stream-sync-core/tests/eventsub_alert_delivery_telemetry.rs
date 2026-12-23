//! Live Twitch EventSub subscribe → event-alert stamping (F1) and privacy (A6).

use axum::http::header;
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use stream_sync_core::test_support::handle_eventsub_notification;
use stream_sync_core::{fs_secret_store, paths_for_root, AppState, OverlayConfig, OverlayServer};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tracing::instrument::WithSubscriber;
use uuid::Uuid;

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);
static TEST_SETUP_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const PII_PROBE_USER: &str = "ZzTelemetryPiiProbeUser_9xQ";
const PII_PROBE_MSG: &str = "ZzTelemetryPiiProbeMsg_9xQ";
const PII_PROBE_RECIPIENT: &str = "ZzTelemetryPiiProbeRecipient_9xQ";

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
        "streamsync-eventsub-telemetry-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create test userdata dir");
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

fn assert_log_contains_delivery_telemetry(log: &str, delivery_id: &str) {
    let has_line = log.lines().any(|line| {
        let fields = parse_telemetry_line_fields(line);
        fields.get("delivery_id").map(String::as_str) == Some(delivery_id)
    });
    assert!(
        has_line,
        "expected at least one telemetry line with delivery_id={delivery_id}; captured:\n{log}"
    );
}

async fn spawn_server() -> (u16, Arc<AppState>, tokio::task::JoinHandle<()>) {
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
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let url = format!(
        "ws://127.0.0.1:{port}/ws/feed?profile={}",
        urlencoding::encode(profile)
    );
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

async fn recv_typed(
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

fn assert_delivery_id_field(v: &Value, key: &str) {
    let id = v.get(key).and_then(|x| x.as_str());
    assert!(id.is_some(), "missing {key} on {v}");
    assert!(
        Uuid::parse_str(id.unwrap()).is_ok(),
        "{key} must be a UUID, got {:?}",
        id
    );
}

fn assert_subscribe_stamping(alert: &Value, dock: &Value, log_buf: &Arc<Mutex<Vec<u8>>>) {
    assert_eq!(
        alert.get("type").and_then(|v| v.as_str()),
        Some("event-alert")
    );
    assert_eq!(alert.get("eventType").and_then(|v| v.as_str()), Some("sub"));
    assert_delivery_id_field(alert, "deliveryId");
    assert_eq!(
        alert.get("source").and_then(|v| v.as_str()),
        Some("live-twitch-eventsub")
    );
    let vars = &alert["data"]["variables"];
    assert!(vars.get("name").is_some());
    assert_eq!(vars.get("amount").and_then(|v| v.as_str()), Some("1000"));

    assert_eq!(
        dock.get("type").and_then(|v| v.as_str()),
        Some("dock-event")
    );
    assert_eq!(dock.get("eventType").and_then(|v| v.as_str()), Some("sub"));
    assert_delivery_id_field(dock, "alertDeliveryId");
    assert_eq!(
        alert.get("deliveryId").and_then(|v| v.as_str()),
        dock.get("alertDeliveryId").and_then(|v| v.as_str())
    );

    let delivery_id = alert
        .get("deliveryId")
        .and_then(|v| v.as_str())
        .expect("deliveryId present after field check");
    let captured = logs(log_buf);

    assert_exactly_one_telemetry_line(
        &captured,
        &[
            ("phase", "eventsub_accepted"),
            ("delivery_id", delivery_id),
            ("sub_type", "channel.subscribe"),
            ("event_type", "sub"),
            ("source", "live-twitch-eventsub"),
            ("tier_class", "1"),
        ],
        "EventSub acceptance log",
    );

    let fanout_line = assert_exactly_one_telemetry_line(
        &captured,
        &[
            ("delivery_id", delivery_id),
            ("profile_id", "H&H2"),
            ("audience", "public-overlay"),
        ],
        "fanout summary for public-overlay",
    );
    assert_eq!(
        fanout_line.get("delivery_id").map(String::as_str),
        Some(delivery_id),
        "fanout delivery_id must match event-alert deliveryId"
    );

    assert_log_contains_delivery_telemetry(&captured, delivery_id);
    assert!(
        !captured.contains(PII_PROBE_USER),
        "logs must not contain viewer username after positive telemetry for delivery_id={delivery_id};\n{captured}"
    );
}

struct LiveEventsubStampingCase<'a> {
    sub_type: &'a str,
    event_type: &'a str,
    dock_event_type: &'a str,
    acceptance_extra: &'a [(&'a str, &'a str)],
    pii_probes: &'a [&'a str],
}

fn assert_live_eventsub_stamping(
    alert: &Value,
    dock: &Value,
    log_buf: &Arc<Mutex<Vec<u8>>>,
    case: LiveEventsubStampingCase<'_>,
) {
    let LiveEventsubStampingCase {
        sub_type,
        event_type,
        dock_event_type,
        acceptance_extra,
        pii_probes,
    } = case;
    assert_eq!(
        alert.get("type").and_then(|v| v.as_str()),
        Some("event-alert")
    );
    assert_eq!(
        alert.get("eventType").and_then(|v| v.as_str()),
        Some(event_type)
    );
    assert_delivery_id_field(alert, "deliveryId");
    assert_eq!(
        alert.get("source").and_then(|v| v.as_str()),
        Some("live-twitch-eventsub")
    );

    assert_eq!(
        dock.get("type").and_then(|v| v.as_str()),
        Some("dock-event")
    );
    assert_eq!(
        dock.get("eventType").and_then(|v| v.as_str()),
        Some(dock_event_type)
    );
    assert_delivery_id_field(dock, "alertDeliveryId");
    assert_eq!(
        alert.get("deliveryId").and_then(|v| v.as_str()),
        dock.get("alertDeliveryId").and_then(|v| v.as_str())
    );

    let delivery_id = alert
        .get("deliveryId")
        .and_then(|v| v.as_str())
        .expect("deliveryId present after field check");
    let captured = logs(log_buf);

    let mut acceptance_required = vec![
        ("phase", "eventsub_accepted"),
        ("delivery_id", delivery_id),
        ("sub_type", sub_type),
        ("event_type", event_type),
        ("source", "live-twitch-eventsub"),
    ];
    acceptance_required.extend(acceptance_extra.iter().copied());
    let acceptance_refs: Vec<(&str, &str)> =
        acceptance_required.iter().map(|(k, v)| (*k, *v)).collect();
    assert_exactly_one_telemetry_line(&captured, &acceptance_refs, "EventSub acceptance log");

    let fanout_line = assert_exactly_one_telemetry_line(
        &captured,
        &[
            ("delivery_id", delivery_id),
            ("profile_id", "H&H2"),
            ("audience", "public-overlay"),
        ],
        "fanout summary for public-overlay",
    );
    assert_eq!(
        fanout_line.get("delivery_id").map(String::as_str),
        Some(delivery_id),
        "fanout delivery_id must match event-alert deliveryId"
    );
    assert_eq!(
        fanout_line.get("event_type").map(String::as_str),
        Some(event_type)
    );

    assert_log_contains_delivery_telemetry(&captured, delivery_id);
    for probe in pii_probes {
        assert!(
            !captured.contains(probe),
            "logs must not contain PII probe {probe} after telemetry for delivery_id={delivery_id};\n{captured}"
        );
    }
}

async fn run_eventsub_server_case(
    sub_type: &str,
    event: Value,
    log_buf: Arc<Mutex<Vec<u8>>>,
    assert_fn: impl FnOnce(&Value, &Value, &Arc<Mutex<Vec<u8>>>),
) {
    let (port, state, handle) = spawn_server().await;
    let profile = "H&H2";
    let mut ws = connect_feed(port, profile).await;
    drain_bootstrap(&mut ws).await;

    handle_eventsub_notification(&state, &state.feed, sub_type, &event).await;

    let alert = recv_typed(&mut ws, "event-alert").await;
    let dock = recv_typed(&mut ws, "dock-event").await;
    assert_fn(&alert, &dock, &log_buf);
    handle.abort();
}

async fn run_subscribe_case(event: Value, log_buf: Arc<Mutex<Vec<u8>>>) {
    run_eventsub_server_case(
        "channel.subscribe",
        event,
        log_buf,
        |alert, dock, log_buf| {
            assert_subscribe_stamping(alert, dock, log_buf);
        },
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn twitch_tier1_subscribe_stamps_delivery_and_correlates_dock() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
    let event = json!({
        "user_name": PII_PROBE_USER,
        "tier": "1000",
        "is_gift": false,
    });
    run_subscribe_case(event, log_buf).await;
}

#[tokio::test(flavor = "current_thread")]
async fn minimal_app_state_subscribe_fanout_without_server() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
    let userdata = test_userdata_dir();
    let paths = paths_for_root(&userdata, false).expect("paths");
    let state = Arc::new(
        AppState::new(paths, repo_root(), 0, false, fs_secret_store(&userdata))
            .expect("AppState::new"),
    );
    let feed = state.feed.clone();
    let event = json!({
        "user_name": PII_PROBE_USER,
        "tier": "1000",
        "is_gift": false,
    });
    handle_eventsub_notification(&state, &feed, "channel.subscribe", &event).await;
    let captured = logs(&log_buf);

    let accepted = assert_exactly_one_telemetry_line(
        &captured,
        &[
            ("phase", "eventsub_accepted"),
            ("sub_type", "channel.subscribe"),
            ("event_type", "sub"),
            ("source", "live-twitch-eventsub"),
            ("tier_class", "1"),
        ],
        "EventSub acceptance without server",
    );
    let delivery_id = accepted
        .get("delivery_id")
        .map(String::as_str)
        .expect("eventsub_accepted line must include delivery_id");
    assert!(
        Uuid::parse_str(delivery_id).is_ok(),
        "delivery_id must be UUID, got {delivery_id}"
    );

    assert_exactly_one_telemetry_line(
        &captured,
        &[
            ("delivery_id", delivery_id),
            ("source", "live-twitch-eventsub"),
            ("event_type", "sub"),
        ],
        "fanout summary after subscribe dispatch without server",
    );

    assert_log_contains_delivery_telemetry(&captured, delivery_id);
    assert!(
        !captured.contains(PII_PROBE_USER),
        "logs must not contain viewer username after telemetry for delivery_id={delivery_id};\n{captured}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn twitch_follow_stamps_delivery_and_correlates_dock() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
    let event = json!({ "user_name": PII_PROBE_USER });
    run_eventsub_server_case("channel.follow", event, log_buf, |alert, dock, log_buf| {
        assert_eq!(dock.get("label").and_then(|v| v.as_str()), Some("Follow"));
        let vars = &alert["data"]["variables"];
        assert!(vars.get("name").is_some());
        assert_live_eventsub_stamping(
            alert,
            dock,
            log_buf,
            LiveEventsubStampingCase {
                sub_type: "channel.follow",
                event_type: "follow",
                dock_event_type: "follow",
                acceptance_extra: &[],
                pii_probes: &[PII_PROBE_USER],
            },
        );
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn twitch_cheer_stamps_delivery_and_correlates_dock() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
    let event = json!({ "user_name": PII_PROBE_USER, "bits": 500 });
    run_eventsub_server_case("channel.cheer", event, log_buf, |alert, dock, log_buf| {
        assert_eq!(
            alert.get("eventType").and_then(|v| v.as_str()),
            Some("cheer")
        );
        assert_eq!(dock.get("eventType").and_then(|v| v.as_str()), Some("bits"));
        assert_eq!(dock.get("label").and_then(|v| v.as_str()), Some("Bits"));
        assert_eq!(
            alert["data"]["variables"]
                .get("amount")
                .and_then(|v| v.as_u64()),
            Some(500)
        );
        assert_live_eventsub_stamping(
            alert,
            dock,
            log_buf,
            LiveEventsubStampingCase {
                sub_type: "channel.cheer",
                event_type: "cheer",
                dock_event_type: "bits",
                acceptance_extra: &[],
                pii_probes: &[PII_PROBE_USER],
            },
        );
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn twitch_resub_message_stamps_delivery_and_correlates_dock() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
    let event = json!({
        "user_name": PII_PROBE_USER,
        "tier": "1000",
        "cumulative_months": 12,
        "message": { "text": PII_PROBE_MSG },
    });
    run_eventsub_server_case(
        "channel.subscription.message",
        event,
        log_buf,
        |alert, dock, log_buf| {
            assert_eq!(dock.get("label").and_then(|v| v.as_str()), Some("Resub"));
            let vars = &alert["data"]["variables"];
            assert_eq!(vars.get("months").and_then(|v| v.as_u64()), Some(12));
            assert_eq!(
                vars.get("input").and_then(|v| v.as_str()),
                Some(PII_PROBE_MSG)
            );
            assert_live_eventsub_stamping(
                alert,
                dock,
                log_buf,
                LiveEventsubStampingCase {
                    sub_type: "channel.subscription.message",
                    event_type: "resub",
                    dock_event_type: "resub",
                    acceptance_extra: &[("tier_class", "1"), ("is_gift", "false")],
                    pii_probes: &[PII_PROBE_USER, PII_PROBE_MSG],
                },
            );
        },
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn twitch_subscription_gift_stamps_delivery_and_correlates_dock() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
    let event = json!({
        "user_name": PII_PROBE_USER,
        "recipient_user_name": PII_PROBE_RECIPIENT,
        "total": 5,
        "tier": "1000",
    });
    run_eventsub_server_case(
        "channel.subscription.gift",
        event,
        log_buf,
        |alert, dock, log_buf| {
            assert_eq!(
                alert.get("eventType").and_then(|v| v.as_str()),
                Some("gift")
            );
            assert_eq!(dock.get("eventType").and_then(|v| v.as_str()), Some("gift"));
            assert_eq!(dock.get("label").and_then(|v| v.as_str()), Some("Gift"));
            let vars = &alert["data"]["variables"];
            assert_eq!(
                vars.get("recipient").and_then(|v| v.as_str()),
                Some(PII_PROBE_RECIPIENT)
            );
            assert_live_eventsub_stamping(
                alert,
                dock,
                log_buf,
                LiveEventsubStampingCase {
                    sub_type: "channel.subscription.gift",
                    event_type: "gift",
                    dock_event_type: "gift",
                    acceptance_extra: &[("tier_class", "1"), ("is_gift", "true")],
                    pii_probes: &[PII_PROBE_USER, PII_PROBE_RECIPIENT],
                },
            );
        },
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn twitch_raid_stamps_delivery_and_correlates_dock() {
    let capture = begin_log_capture();
    let log_buf = capture.buf.clone();
    let _capture = capture;
    let event = json!({
        "from_broadcaster_user_name": PII_PROBE_USER,
        "viewers": 42,
    });
    run_eventsub_server_case("channel.raid", event, log_buf, |alert, dock, log_buf| {
        assert_eq!(dock.get("label").and_then(|v| v.as_str()), Some("Raid"));
        assert_eq!(
            alert["data"]["variables"]
                .get("amount")
                .and_then(|v| v.as_u64()),
            Some(42)
        );
        assert_live_eventsub_stamping(
            alert,
            dock,
            log_buf,
            LiveEventsubStampingCase {
                sub_type: "channel.raid",
                event_type: "raid",
                dock_event_type: "raid",
                acceptance_extra: &[],
                pii_probes: &[PII_PROBE_USER],
            },
        );
    })
    .await;
}
