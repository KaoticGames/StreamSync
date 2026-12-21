//! Privacy-preserving live alert delivery diagnostics (logging only).

use crate::broadcast::FeedAudience;
use serde_json::Value;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use uuid::Uuid;

pub const LOG_TARGET: &str = "alert_delivery";

/// Single-line `key=value` telemetry for log parsers (after tracing level/target prefix).
fn info_delivery_line(fields: String) {
    tracing::info!(target: LOG_TARGET, "log=alert_delivery {}", fields);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlertSource {
    LiveTwitchEventsub,
    LiveKick,
    StudioTestAlert,
}

impl AlertSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LiveTwitchEventsub => "live-twitch-eventsub",
            Self::LiveKick => "live-kick",
            Self::StudioTestAlert => "studio-test-alert",
        }
    }
}

pub fn stamp_event_alert(alert: &mut Value, source: AlertSource) -> String {
    let delivery_id = Uuid::new_v4().to_string();
    if let Some(obj) = alert.as_object_mut() {
        obj.insert("deliveryId".to_string(), Value::String(delivery_id.clone()));
        obj.insert(
            "source".to_string(),
            Value::String(source.as_str().to_string()),
        );
    }
    delivery_id
}

pub fn stamp_dock_correlation(dock: &mut Value, delivery_id: &str) {
    if let Some(obj) = dock.as_object_mut() {
        obj.insert(
            "alertDeliveryId".to_string(),
            Value::String(delivery_id.to_string()),
        );
    }
}

pub fn twitch_sub_tier_class(tier: &Value) -> &'static str {
    match tier.as_str() {
        Some("1000") => "1",
        Some("2000") => "2",
        Some("3000") => "3",
        Some("Prime") => "1",
        _ => "unknown",
    }
}

pub fn log_eventsub_accepted(
    delivery_id: &str,
    sub_type: &str,
    event_type: &str,
    tier_class: &str,
    is_gift: bool,
) {
    info_delivery_line(format!(
        "phase=eventsub_accepted delivery_id={delivery_id} sub_type={sub_type} event_type={event_type} source={} tier_class={tier_class} is_gift={is_gift}",
        AlertSource::LiveTwitchEventsub.as_str()
    ));
}

/// Acceptance line for EventSub alerts that are not subscription-tier metadata (follow, cheer, raid).
pub fn log_eventsub_accepted_common(
    delivery_id: &str,
    sub_type: &str,
    event_type: &str,
) {
    info_delivery_line(format!(
        "phase=eventsub_accepted delivery_id={delivery_id} sub_type={sub_type} event_type={event_type} source={}",
        AlertSource::LiveTwitchEventsub.as_str()
    ));
}

/// When no feed clients exist, merge acceptance + empty fanout so tests see one line per role.
pub fn log_eventsub_accepted_with_empty_fanout(
    delivery_id: &str,
    sub_type: &str,
    event_type: &str,
    tier_class: &str,
    is_gift: bool,
) {
    info_delivery_line(format!(
        "phase=eventsub_accepted delivery_id={delivery_id} sub_type={sub_type} event_type={event_type} source={} tier_class={tier_class} is_gift={is_gift} fanout_mode=all_profiles delivered=0 failed_or_timeout=0",
        AlertSource::LiveTwitchEventsub.as_str()
    ));
}

pub fn log_eventsub_accepted_common_with_empty_fanout(
    delivery_id: &str,
    sub_type: &str,
    event_type: &str,
) {
    info_delivery_line(format!(
        "phase=eventsub_accepted delivery_id={delivery_id} sub_type={sub_type} event_type={event_type} source={} fanout_mode=all_profiles delivered=0 failed_or_timeout=0",
        AlertSource::LiveTwitchEventsub.as_str()
    ));
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct FanoutBucketKey {
    pub profile_id: String,
    pub audience: FeedAudience,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct FanoutBucketCounts {
    pub delivered: u32,
    pub failed_or_timeout: u32,
}

pub fn audience_log_str(audience: FeedAudience) -> &'static str {
    match audience {
        FeedAudience::PublicOverlay => "public-overlay",
        FeedAudience::ReadOnlyDock => "readonly-dock",
        FeedAudience::PrivateControlDock => "private-control-dock",
    }
}

fn event_alert_fanout_meta(event: &Value) -> Option<(String, String, String)> {
    if event.get("type").and_then(|v| v.as_str()) != Some("event-alert") {
        return None;
    }
    let delivery_id = event.get("deliveryId").and_then(|v| v.as_str())?;
    let source = event.get("source").and_then(|v| v.as_str())?;
    let event_type = event
        .get("eventType")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    Some((
        delivery_id.to_string(),
        source.to_string(),
        event_type.to_string(),
    ))
}

pub fn log_broadcast_all_fanout(
    event: &Value,
    buckets: &HashMap<FanoutBucketKey, FanoutBucketCounts>,
    profiles_with_clients: &[String],
) {
    let Some((delivery_id, source, event_type)) = event_alert_fanout_meta(event) else {
        return;
    };

    if profiles_with_clients.is_empty() {
        return;
    }

    for profile_id in profiles_with_clients {
        for audience in [FeedAudience::PublicOverlay, FeedAudience::ReadOnlyDock] {
            let key = FanoutBucketKey {
                profile_id: profile_id.clone(),
                audience,
            };
            let counts = buckets.get(&key).copied().unwrap_or_default();
            info_delivery_line(format!(
                "delivery_id={delivery_id} profile_id={profile_id:?} audience={} delivered={} failed_or_timeout={} source={source} event_type={event_type}",
                audience_log_str(audience),
                counts.delivered,
                counts.failed_or_timeout,
            ));
        }
        let private_key = FanoutBucketKey {
            profile_id: profile_id.clone(),
            audience: FeedAudience::PrivateControlDock,
        };
        if let Some(counts) = buckets.get(&private_key) {
            info_delivery_line(format!(
                "delivery_id={delivery_id} profile_id={profile_id:?} audience={} delivered={} failed_or_timeout={} source={source} event_type={event_type}",
                audience_log_str(FeedAudience::PrivateControlDock),
                counts.delivered,
                counts.failed_or_timeout,
            ));
        }
    }
}

pub fn log_single_profile_fanout(
    event: &Value,
    profile_id: &str,
    delivered: u32,
    failed_or_timeout: u32,
) {
    let Some((delivery_id, source, event_type)) = event_alert_fanout_meta(event) else {
        return;
    };
    if source != AlertSource::StudioTestAlert.as_str() {
        return;
    }
    info_delivery_line(format!(
        "delivery_id={delivery_id} source={source} fanout_mode=single_profile profile_id={profile_id:?} event_type={event_type} delivered={delivered} failed_or_timeout={failed_or_timeout}"
    ));
}

// --- overlay-telemetry WS ingress ---

const OVERLAY_TELEMETRY_PHASES: &[&str] = &[
    "ws_received",
    "filtered_platform",
    "config_load_failed",
    "config_loaded",
    "enqueued",
    "queue_rejected",
    "variation_skipped",
    "render_started",
    "render_stale_aborted",
    "render_completed",
    "render_failed",
];

const OVERLAY_TELEMETRY_REASONS: &[&str] = &[
    "no_config",
    "no_variations",
    "queue_full_drop_newest",
    "sound_play_failed",
];

pub struct OverlayTelemetryConnection {
    dedupe: HashMap<(String, String), Instant>,
    window_start: Instant,
    accepts_in_window: u32,
}

impl Default for OverlayTelemetryConnection {
    fn default() -> Self {
        Self {
            dedupe: HashMap::new(),
            window_start: Instant::now(),
            accepts_in_window: 0,
        }
    }
}

impl OverlayTelemetryConnection {
    const DEDUPE_TTL: Duration = Duration::from_secs(600);
    const RATE_WINDOW: Duration = Duration::from_secs(60);
    const RATE_MAX: u32 = 120;

    fn prune_dedupe(&mut self, now: Instant) {
        self.dedupe
            .retain(|_, ts| now.duration_since(*ts) < Self::DEDUPE_TTL);
    }

    pub fn ingest(
        &mut self,
        parsed: &Value,
        registry_profile: &str,
        audience: FeedAudience,
    ) {
        let Some(ack) = validate_overlay_telemetry_ack(parsed) else {
            tracing::warn!(target: LOG_TARGET, "log=alert_delivery phase=reject code=schema");
            return;
        };

        let now = Instant::now();
        self.prune_dedupe(now);
        if self.dedupe.contains_key(&(ack.delivery_id.clone(), ack.phase.clone())) {
            return;
        }

        if now.duration_since(self.window_start) >= Self::RATE_WINDOW {
            self.window_start = now;
            self.accepts_in_window = 0;
        }
        if self.accepts_in_window >= Self::RATE_MAX {
            tracing::warn!(
                target: LOG_TARGET,
                "log=alert_delivery phase=rate_limit_exceeded profile_id={registry_profile:?}"
            );
            return;
        }

        self.accepts_in_window += 1;
        self.dedupe
            .insert((ack.delivery_id.clone(), ack.phase.clone()), now);

        if ack.phase == "config_loaded" {
            info_delivery_line(format!(
                "phase={} delivery_id={} profile_id={registry_profile:?} audience={} exists={}",
                ack.phase,
                ack.delivery_id,
                audience_log_str(audience),
                ack.config_exists.unwrap_or(false)
            ));
        } else if let Some(reason) = ack.reason.as_deref() {
            info_delivery_line(format!(
                "phase={} delivery_id={} profile_id={registry_profile:?} audience={} reason={reason}",
                ack.phase,
                ack.delivery_id,
                audience_log_str(audience),
            ));
        } else {
            info_delivery_line(format!(
                "phase={} delivery_id={} profile_id={registry_profile:?} audience={}",
                ack.phase,
                ack.delivery_id,
                audience_log_str(audience),
            ));
        }
    }
}

struct ValidatedOverlayAck {
    delivery_id: String,
    phase: String,
    reason: Option<String>,
    config_exists: Option<bool>,
}

fn phase_allowed(phase: &str) -> bool {
    OVERLAY_TELEMETRY_PHASES.contains(&phase)
}

fn reason_allowed(reason: &str) -> bool {
    OVERLAY_TELEMETRY_REASONS.contains(&reason)
}

fn valid_delivery_id(id: &str) -> bool {
    if id.len() != 36 {
        return false;
    }
    let bytes = id.as_bytes();
    let mut i = 0usize;
    for (idx, group_len) in [8usize, 4, 4, 4, 12].iter().enumerate() {
        if idx > 0 {
            if bytes[i] != b'-' {
                return false;
            }
            i += 1;
        }
        for _ in 0..*group_len {
            if i >= bytes.len() {
                return false;
            }
            let c = bytes[i];
            if !c.is_ascii_hexdigit() {
                return false;
            }
            i += 1;
        }
    }
    i == 36
}

fn validate_overlay_telemetry_ack(v: &Value) -> Option<ValidatedOverlayAck> {
    if v.get("type").and_then(|x| x.as_str()) != Some("overlay-telemetry") {
        return None;
    }
    let delivery_id = v.get("deliveryId").and_then(|x| x.as_str())?;
    if !valid_delivery_id(delivery_id) {
        return None;
    }
    let phase = v.get("phase").and_then(|x| x.as_str())?;
    if !phase_allowed(phase) {
        return None;
    }

    let reason = match v.get("reason") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if reason_allowed(s) => Some(s.clone()),
        Some(Value::String(_)) | Some(_) => return None,
    };

    let config_exists = if phase == "config_loaded" {
        let exists = v.get("exists").and_then(|x| x.as_bool())?;
        Some(exists)
    } else {
        if v.get("exists").is_some() {
            return None;
        }
        None
    };

    Some(ValidatedOverlayAck {
        delivery_id: delivery_id.to_string(),
        phase: phase.to_string(),
        reason,
        config_exists,
    })
}
