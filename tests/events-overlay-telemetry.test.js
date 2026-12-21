"use strict";

const { describe, it } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

// Same repo-root path GREEN will serve to the overlay (see overlay-server/events-overlay.html).
const HELPER_PATH = path.join(__dirname, "..", "events-overlay-telemetry.js");
assert.ok(
  fs.existsSync(HELPER_PATH),
  `overlay telemetry helper must exist at ${HELPER_PATH}`
);
require(HELPER_PATH);

const telemetry = globalThis.StreamSyncOverlayTelemetry;
assert.ok(telemetry, "StreamSyncOverlayTelemetry must load onto globalThis");

const DELIVERY_ID = "aaaaaaaa-bbbb-4ccc-dddd-eeeeeeeeeeee";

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

function assertProducedTelemetry(sent, context) {
  assert.ok(sent.length >= 1, `${context}: expected at least one telemetry message`);
}

function wireReporter() {
  const sent = [];
  const report = telemetry.createReporter({
    send(json) {
      sent.push(json);
    },
    profileId: "H&H2",
    dedupeMs: 600_000,
    maxPerMinute: 120,
  });
  return { sent, report };
}

describe("StreamSyncOverlayTelemetry validateAck", () => {
  it("accepts allowlisted overlay-telemetry ws_received", () => {
    const parsed = telemetry.validateAck({
      type: "overlay-telemetry",
      deliveryId: DELIVERY_ID,
      phase: "ws_received",
      reason: null,
    });
    assert.ok(parsed?.ok);
    assert.equal(parsed.phase, "ws_received");
    assert.equal(parsed.deliveryId, DELIVERY_ID);
  });

  it("accepts config_loaded with exists boolean only", () => {
    const parsed = telemetry.validateAck({
      type: "overlay-telemetry",
      deliveryId: DELIVERY_ID,
      phase: "config_loaded",
      exists: true,
      reason: null,
    });
    assert.ok(parsed?.ok);
    assert.equal(parsed.phase, "config_loaded");
    assert.equal(parsed.exists, true);
  });

  it("rejects unknown phase", () => {
    assert.equal(
      telemetry.validateAck({
        type: "overlay-telemetry",
        deliveryId: DELIVERY_ID,
        phase: "debug_dump",
      }),
      null
    );
  });

  it("rejects unknown reason", () => {
    assert.equal(
      telemetry.validateAck({
        type: "overlay-telemetry",
        deliveryId: DELIVERY_ID,
        phase: "render_failed",
        reason: "leaked_variables",
      }),
      null
    );
  });
});

describe("StreamSyncOverlayTelemetry createReporter", () => {
  it("sends exact allowlisted JSON without variables", () => {
    const { sent, report } = wireReporter();
    report("ws_received", DELIVERY_ID, null);
    assert.equal(sent.length, 1);
    assert.deepEqual(sent[0], {
      type: "overlay-telemetry",
      deliveryId: DELIVERY_ID,
      phase: "ws_received",
      reason: null,
    });
    assertProducedTelemetry(sent, "ws_received send path");
    assert.equal(Object.keys(sent[0]).includes("variables"), false);
  });

  it("reports config_loaded with exists and no config payload", () => {
    const { sent, report } = wireReporter();
    report("config_loaded", DELIVERY_ID, null, { exists: false });
    assert.equal(sent.length, 1);
    assert.deepEqual(sent[0], {
      type: "overlay-telemetry",
      deliveryId: DELIVERY_ID,
      phase: "config_loaded",
      exists: false,
      reason: null,
    });
    assertProducedTelemetry(sent, "config_loaded send path");
    for (const key of Object.keys(sent[0])) {
      assert.notEqual(key, "config");
      assert.notEqual(key, "variables");
    }
  });

  it("dedupes duplicate deliveryId+phase per reporter", () => {
    const { sent, report } = wireReporter();
    report("enqueued", DELIVERY_ID, null);
    report("enqueued", DELIVERY_ID, null);
    assert.equal(sent.length, 1);
  });

  it("drops excess acks beyond per-minute cap", () => {
    const { sent, report } = wireReporter();
    for (let i = 0; i < 121; i++) {
      const id = `00000000-0000-4000-8000-${String(i).padStart(12, "0")}`;
      report("ws_received", id, null);
    }
    assert.equal(
      sent.length,
      120,
      `expected exactly 120 sends before cap, got ${sent.length}`
    );
  });

  it("only emits allowlisted phase names on send path", () => {
    const { sent, report } = wireReporter();
    for (const phase of ALLOWED_PHASES) {
      if (phase === "config_loaded") {
        report(phase, DELIVERY_ID, null, { exists: true });
      } else {
        report(phase, DELIVERY_ID, null);
      }
    }
    assert.equal(
      sent.length,
      ALLOWED_PHASES.size,
      "each allowlisted phase must produce one telemetry send"
    );
    assertProducedTelemetry(sent, "allowlisted phases send path");
    for (const msg of sent) {
      assert.equal(msg.type, "overlay-telemetry");
      assert.ok(ALLOWED_PHASES.has(msg.phase));
      assert.equal(Object.prototype.hasOwnProperty.call(msg, "variables"), false);
    }
  });
});