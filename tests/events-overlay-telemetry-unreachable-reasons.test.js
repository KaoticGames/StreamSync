"use strict";

const { describe, it } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const HELPER_PATH = path.join(__dirname, "..", "events-overlay-telemetry.js");
assert.ok(fs.existsSync(HELPER_PATH), `helper missing at ${HELPER_PATH}`);
require(HELPER_PATH);

const telemetry = globalThis.StreamSyncOverlayTelemetry;
assert.ok(telemetry, "StreamSyncOverlayTelemetry must load");

const DELIVERY_ID = "aaaaaaaa-bbbb-4ccc-dddd-eeeeeeeeeeee";

const UNREACHABLE_REASONS = [
  "missing_delivery_id",
  "ws_parse_error",
  "font_load_timeout",
];

function wireReporter() {
  const sent = [];
  const report = telemetry.createReporter({
    send(json) {
      sent.push(json);
    },
    dedupeMs: 600_000,
    maxPerMinute: 120,
  });
  return { sent, report };
}

describe("StreamSyncOverlayTelemetry unreachable reasons", () => {
  for (const reason of UNREACHABLE_REASONS) {
    it(`validateAck rejects reason ${reason}`, () => {
      const parsed = telemetry.validateAck({
        type: "overlay-telemetry",
        deliveryId: DELIVERY_ID,
        phase: "render_failed",
        reason,
      });
      assert.equal(parsed, null);
    });

    it(`createReporter drops ack with reason ${reason}`, () => {
      const { sent, report } = wireReporter();
      report("render_failed", DELIVERY_ID, reason);
      assert.equal(sent.length, 0);
    });
  }
});