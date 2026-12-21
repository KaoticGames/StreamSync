"use strict";

(function (root) {
  const ALLOWED_PHASES = new Set([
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
  ]);

  const ALLOWED_REASONS = new Set([
    "no_config",
    "no_variations",
    "queue_full_drop_newest",
    "sound_play_failed",
    "font_load_timeout",
    "ws_parse_error",
    "missing_delivery_id",
  ]);

  function isUuid(id) {
    if (typeof id !== "string" || id.length !== 36) return false;
    return /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(
      id
    );
  }

  /**
   * @param {unknown} payload
   * @returns {{ ok: true, phase: string, deliveryId: string, reason: string | null, exists?: boolean } | null}
   */
  function validateAck(payload) {
    if (!payload || typeof payload !== "object") return null;
    const msg = /** @type {Record<string, unknown>} */ (payload);
    if (msg.type !== "overlay-telemetry") return null;
    const deliveryId = msg.deliveryId;
    if (!isUuid(deliveryId)) return null;
    const phase = msg.phase;
    if (typeof phase !== "string" || !ALLOWED_PHASES.has(phase)) return null;

    let reason = null;
    if (msg.reason != null) {
      if (typeof msg.reason !== "string" || !ALLOWED_REASONS.has(msg.reason)) {
        return null;
      }
      reason = msg.reason;
    }

    let exists;
    if (phase === "config_loaded") {
      if (typeof msg.exists !== "boolean") return null;
      exists = msg.exists;
    } else if (Object.prototype.hasOwnProperty.call(msg, "exists")) {
      return null;
    }

    const out = {
      ok: /** @type {const} */ (true),
      phase,
      deliveryId,
      reason,
    };
    if (phase === "config_loaded") {
      out.exists = exists;
    }
    return out;
  }

  /**
   * @param {{
   *   send: (json: object) => void,
   *   profileId?: string,
   *   dedupeMs?: number,
   *   maxPerMinute?: number,
   * }} options
   */
  function createReporter({ send, dedupeMs = 600_000, maxPerMinute = 120 }) {
    if (typeof send !== "function") {
      throw new TypeError("createReporter requires send(json)");
    }
    const dedupe = new Map();
    let windowStart = Date.now();
    let acceptsInWindow = 0;

    /**
     * @param {string} phase
     * @param {string} deliveryId
     * @param {string | null} reason
     * @param {{ exists?: boolean }} [extras]
     */
    return function report(phase, deliveryId, reason, extras) {
      const body = {
        type: "overlay-telemetry",
        deliveryId,
        phase,
        reason: reason ?? null,
      };
      if (phase === "config_loaded") {
        body.exists =
          extras && typeof extras.exists === "boolean" ? extras.exists : false;
      }
      const validated = validateAck(body);
      if (!validated) return;

      const now = Date.now();
      const key = `${deliveryId}\0${phase}`;
      const prev = dedupe.get(key);
      if (prev != null && now - prev < dedupeMs) return;

      if (now - windowStart >= 60_000) {
        windowStart = now;
        acceptsInWindow = 0;
      }
      if (acceptsInWindow >= maxPerMinute) return;

      dedupe.set(key, now);
      acceptsInWindow += 1;
      send(body);
    };
  }

  root.StreamSyncOverlayTelemetry = {
    validateAck,
    createReporter,
  };
})(typeof globalThis !== "undefined" ? globalThis : window);