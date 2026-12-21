//! Stream Sync overlay server — Rust port of `overlay-server/server.js`.
//!
//! Embed in a parent broadcasting app via [`OverlayServer`], or run standalone with
//! the `stream-sync-server` binary (default port **4040**).

#[cfg(all(feature = "lifecycle-test-support", not(debug_assertions)))]
compile_error!(
    "the `lifecycle-test-support` feature is only available in debug builds (not release/optimized)"
);

mod alert_delivery_telemetry;
mod app_state;
mod broadcast;
mod config_types;
mod control_plane;
mod delegated_lifecycle;
mod delegated_refresh_observability;
mod delegated_secrets;
mod diagnostics;
// Retain the hardened recording implementation for the future recording build,
// while the revenue candidate intentionally omits its routes and workers.
#[allow(dead_code)]
mod discord_voice;
mod discord_voice_v2;
mod dock_capability;
mod export;
#[allow(dead_code)]
mod in_sync;
#[allow(dead_code)]
mod in_sync_supervisor;
mod kick;
mod oauth_pending;
mod route_manifest;
mod routes;
mod secret_store;
mod storage;
mod store_lock;
mod streamelements;
mod syndicate_connection;
mod test_alert;
mod twitch;
pub mod voice_delivery;
mod windows_process;

pub use delegated_lifecycle::{
    redact_connection_key, AuthorityLeaseSnapshot, TeardownPhase, MAX_DELEGATED_REVOCATION_DELAY,
    SYNDICATE_HTTP_TIMEOUT, SYNDICATE_SSE_READ_TIMEOUT,
};
pub use delegated_secrets::{
    all_delegated_bundle_slot_keys, delegated_bundle_slot_key,
    delegated_secret_store_authority_remain, legacy_revision_bundle_key,
    read_bound_delegated_bundle, read_bound_delegated_bundle_with_provenance,
    validate_delegated_session_coherence, write_delegated_bundle_create, BoundBundleProvenance,
    DelegatedCommittedIdentity, DelegatedSecretBundle,
};
pub use syndicate_connection::connection_key_events_url;
pub use twitch::{disconnect_twitch, TwitchServices};

pub use streamelements::{
    clear_session as se_clear_session, load_session as se_load_session, map_overlay_to_profile,
    save_raw_overlay, save_session as se_save_session, SeClient, SeImportResult, SeOverlaySummary,
    SeSession,
};

pub use app_state::AppState;
pub use config_types::*;
pub use control_plane::{
    authorize_privileged, control_plane_middleware, cors_layer, load_or_create_control_token,
    route_inventory, route_policy, RoutePolicy, CONTROL_TOKEN_HEADER, MEDIA_UPLOAD_BODY_LIMIT,
    PRIVILEGED_JSON_BODY_LIMIT, WS_CONTROL_AUTH_TIMEOUT_MS,
};
pub use diagnostics::{
    init_tracing, log_file_name_for, prune_logs_older_than, purge_log_files, redact_secrets,
    PurgeLogsReport, LOG_RETENTION_DAYS,
};
pub use dock_capability::{DockCredential, DockCredentialStore};
pub use export::{build_backup_zip, restore_backup_zip, BackupManifest, RestoreReport};
pub use kick::sync_live_identity;
pub use oauth_pending::{OAuthProvider, PendingLoginStore, LOGIN_NONCE_HEADER};
pub use routes::{health_payload, BUILD_ROUTER_ROUTE_IDS};
pub use secret_store::{
    fs_secret_store, memory_secret_store, runtime_secret_store, FailClosedSecretStore,
    MemorySecretStore, SecretStore, FAIL_CLOSED_SECRET_STORE_MESSAGE, KICK_PERSONAL_ACCESS_KEY,
    KICK_PERSONAL_FEED_TICKET_KEY, KICK_PERSONAL_REFRESH_KEY, STREAMELEMENTS_JWT_KEY,
    TWITCH_DELEGATED_ACCESS_TOKEN_KEY, TWITCH_DELEGATED_CONNECTION_KEY,
    TWITCH_DELEGATED_KICK_ACCESS_TOKEN_KEY, TWITCH_DELEGATED_KICK_REFRESH_TOKEN_KEY,
    TWITCH_PERSONAL_ACCESS_KEY, TWITCH_PERSONAL_REFRESH_KEY,
};
pub use storage::{
    bootstrap_twitch_env_from_rust, get_paths, is_stream_sync_ui_bundle, is_stream_sync_workspace,
    legacy_electron_user_data, load_streamsync_dotenv, paths_for_root, resolve_repo_root,
    resolve_ui_assets_root, rust_dotenv_path, rust_workspace_root, write_secret_file, StoragePaths,
};
pub use storage::{
    committed_delegated_session_parse, delegated_committing_path, delegated_replace_pending_path,
    delegated_temp_and_quarantine_variants, inventory_delegated_startup_authority,
    read_delegated_revoke_marker_high_water, recover_delegated_replace_pending,
    remove_file_durable, write_authority_bearing_secret, write_delegated_revoke_marker_high_water,
    write_delegated_revoke_pending, write_delegated_revoked_tombstone,
    write_identity_rollback_pending, write_json, INJECT_COMMITTING_REMOVE_FAILURE,
};
pub use store_lock::{try_acquire_instance_lock, InstanceLockError};
pub use voice_delivery::local_finalization::{
    resolve_canonical_session_paths, validate_path_under_parent, PublishedSessionPaths,
};

/// Integration-test hooks for durable apply rollback (not a public API surface).
#[doc(hidden)]
pub mod test_support {
    pub use crate::delegated_secrets::authority_gates::{
        install as install_delegated_authority_gate, DelegatedAuthorityBoundary,
    };
    pub use crate::twitch::eventsub_notification_integration_hook as handle_eventsub_notification;
    pub use crate::twitch::identity_commit::{
        rollback_superseded_apply, DurableApplySnapshot, LiveApplySnapshot,
    };
    #[cfg(any(test, all(debug_assertions, feature = "lifecycle-test-support")))]
    pub use crate::voice_delivery::local_finalization::{
        install_post_publication_receipt_gate, install_storage_preflight_injection,
        PostPublicationReceiptBoundary, StoragePreflightFailure, StoragePreflightInjectGuard,
    };
    pub use crate::voice_delivery::local_finalization::{
        resolve_durable_publication_authority, DurablePublicationAuthority,
    };
}

/// Back-compat alias.
pub use storage::bootstrap_twitch_env_from_rust as bootstrap_twitch_env_from_repo;

use routes::{build_router, ServerContext};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::info;

/// Server startup options (mirrors Electron `STREAMSYNC_*` env vars).
#[derive(Clone)]
pub struct OverlayConfig {
    /// HTTP listen port (production and OBS use **4040**).
    pub port: u16,
    /// Repo root containing `overlay-server/` and static assets.
    pub repo_root: PathBuf,
    /// When true, refuse mutating writes (safe A/B against live userData).
    pub readonly: bool,
    /// Optional explicit userdata root (tests). When set, ignores `STREAMSYNC_USERDATA`.
    pub userdata_root: Option<PathBuf>,
    /// Optional secret-store override (tests can inject shared in-memory state).
    pub secret_store: Option<Arc<dyn SecretStore>>,
}

impl Default for OverlayConfig {
    fn default() -> Self {
        Self {
            port: std::env::var("OVERLAY_PORT")
                .ok()
                .and_then(|p| p.parse().ok())
                .unwrap_or(4040),
            repo_root: storage::resolve_repo_root(),
            readonly: std::env::var("STREAMSYNC_READONLY")
                .ok()
                .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                .unwrap_or(false),
            userdata_root: None,
            secret_store: None,
        }
    }
}

impl std::fmt::Debug for OverlayConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OverlayConfig")
            .field("port", &self.port)
            .field("repo_root", &self.repo_root)
            .field("readonly", &self.readonly)
            .field("userdata_root", &self.userdata_root)
            .field(
                "secret_store",
                &self
                    .secret_store
                    .as_ref()
                    .map(|_| "<redacted secret store override>"),
            )
            .finish()
    }
}

/// Running overlay HTTP + WebSocket server.
pub struct OverlayServer {
    config: OverlayConfig,
    instance_nonce: String,
}

impl OverlayServer {
    pub fn new(config: OverlayConfig) -> Self {
        Self {
            config,
            instance_nonce: format!("ssn_{}", uuid::Uuid::new_v4().simple()),
        }
    }

    pub fn instance_nonce(&self) -> &str {
        &self.instance_nonce
    }

    /// Build router + state without binding (useful for tests / parent app composition).
    pub async fn build_app(
        &self,
    ) -> anyhow::Result<(axum::Router, Arc<AppState>, Arc<twitch::TwitchServices>)> {
        let paths = if let Some(root) = &self.config.userdata_root {
            storage::paths_for_root(root, self.config.readonly)?
        } else if self.config.readonly {
            storage::get_paths_readonly()?
        } else {
            storage::get_paths()?
        };
        let secret_store = self.config.secret_store.clone().unwrap_or_else(|| {
            if let Some(root) = &self.config.userdata_root {
                secret_store::fs_secret_store(root)
            } else {
                secret_store::runtime_secret_store()
            }
        });
        let state = AppState::new(
            paths,
            self.config.repo_root.clone(),
            self.config.port,
            self.config.readonly,
            secret_store,
        )?;
        let twitch = Arc::new(twitch::TwitchServices::new());
        twitch.init_teardown_worker();
        twitch.init_durable_revoke_worker();
        state.bind_twitch_services(&twitch);
        let ctx = ServerContext {
            state: state.clone(),
            twitch: twitch.clone(),
            instance_nonce: self.instance_nonce.clone(),
        };
        let router = build_router(ctx);
        Ok((router, state, twitch))
    }

    /// Start listening until the process is interrupted.
    pub async fn run(self) -> anyhow::Result<()> {
        let port = self.config.port;
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        let listener = tokio::net::TcpListener::bind(addr).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::AddrInUse {
                anyhow::anyhow!(
                    "Port {port} is already in use (another Stream Sync / overlay server may be running).\n\
                     Stop the other process or set OVERLAY_PORT to a different port (e.g. 4042).\n\
                     Windows: netstat -ano | findstr :{port}  then  taskkill /PID <pid> /F"
                )
            } else {
                anyhow::Error::from(e)
            }
        })?;
        let (router, state, twitch) = self.build_app().await?;
        twitch::maybe_autostart(state.clone(), twitch.clone()).await;
        kick::maybe_autostart(state.clone()).await;
        let studio = state.overlay_server_dir.join("events-studio.html");
        info!(
            "stream-sync-core listening on http://localhost:{port} (readonly={}, twitch_redirect={}, repo_root={}, overlay_server={}, events_studio_exists={})",
            self.config.readonly,
            state.redirect_uri,
            self.config.repo_root.display(),
            state.overlay_server_dir.display(),
            studio.is_file(),
        );
        axum::serve(listener, router).await?;
        Ok(())
    }
}

/// Convenience: start with default [`OverlayConfig`].
pub async fn run_default() -> anyhow::Result<()> {
    OverlayServer::new(OverlayConfig::default()).run().await
}
