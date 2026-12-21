"use strict";

// RED stub — GREEN pass replaces with real overlay telemetry helper.
globalThis.StreamSyncOverlayTelemetry = {
  validateAck() {
    return null;
  },
  createReporter() {
    return function _reportOverlayTelemetry() {};
  },
};