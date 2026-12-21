"use strict";

const { describe, it, afterEach } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const ROOT = path.join(__dirname, "..");
const OVERLAY_JS = path.join(ROOT, "events-overlay.js");
const PROFILE_ID = "H&H2";
const PROFILE_QUERY = `profile=${encodeURIComponent(PROFILE_ID)}`;

const SCRIPT_CHAIN = [
  "events-alert-delivery.js",
  "events-variation-picker.js",
  "events-overlay-telemetry.js",
  "events-overlay-fonts.js",
  "events-overlay.js",
];

const CONFIG_LOADED_ALLOWLIST = new Set([
  "type",
  "deliveryId",
  "phase",
  "exists",
  "reason",
]);

function minimalOverlayConfig() {
  return {
    stage: { w: 640, h: 360 },
    events: {
      follow: {
        variations: [
          {
            id: "base",
            name: "Base",
            isBase: true,
            trigger: { mode: "none" },
            message: "Hi [name]",
            durationSec: 0.8,
            animation: { in: "none", out: "none", animSpeed: 100 },
            text: {
              fontSize: 20,
              fontFamily: "system-ui",
              color: "#fff",
            },
            placement: {
              text: { x: 10, y: 10, w: 200, h: 60 },
            },
          },
        ],
      },
    },
  };
}

function overlayFetchBody(exists) {
  return {
    exists: Boolean(exists),
    config: minimalOverlayConfig(),
  };
}

function assertExactConfigLoadedAck(msg, deliveryId, exists, context) {
  assert.equal(msg.type, "overlay-telemetry", context);
  assert.equal(msg.deliveryId, deliveryId, context);
  assert.equal(msg.phase, "config_loaded", context);
  assert.equal(msg.exists, exists, context);
  assert.equal(msg.reason, null, context);
  assert.deepEqual(new Set(Object.keys(msg)), CONFIG_LOADED_ALLOWLIST, context);
  for (const forbidden of [
    "config",
    "variables",
    "mediaUrl",
    "profile",
    "body",
    "url",
  ]) {
    assert.equal(
      Object.prototype.hasOwnProperty.call(msg, forbidden),
      false,
      `${context}: must not leak ${forbidden}`
    );
  }
}

function findPhase(sent, deliveryId, phase) {
  return sent.filter(
    (m) => m && m.deliveryId === deliveryId && m.phase === phase
  );
}

async function flushAsync(work = 8) {
  for (let i = 0; i < work; i++) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

function createClassList() {
  const values = new Set();
  return {
    add(name) {
      values.add(name);
    },
    remove(name) {
      values.delete(name);
    },
    contains(name) {
      return values.has(name);
    },
    [Symbol.iterator]() {
      return values[Symbol.iterator]();
    },
  };
}

function createStyleBag() {
  const bag = {};
  bag.setProperty = (name, value) => {
    bag[name] = value;
  };
  bag.removeProperty = (name) => {
    delete bag[name];
  };
  return bag;
}

function createDomElement(tag, { id } = {}) {
  const listeners = new Map();
  const el = {
    tagName: String(tag || "div").toUpperCase(),
    id: id || "",
    style: createStyleBag(),
    classList: createClassList(),
    textContent: "",
    children: [],
    offsetWidth: 200,
    offsetHeight: 60,
    clientWidth: 200,
    clientHeight: 60,
    setAttribute() {},
    removeAttribute() {},
    addEventListener(type, handler) {
      if (!listeners.has(type)) listeners.set(type, []);
      listeners.get(type).push(handler);
    },
    appendChild(child) {
      el.children.push(child);
      if (child.id && el._registry) el._registry.set(child.id, child);
      return child;
    },
    remove() {},
    play() {
      return Promise.resolve();
    },
    pause() {},
    load() {},
  };
  return el;
}

/**
 * Load production overlay scripts in order inside a browser-like VM context.
 * @param {{ fetchBodies: unknown[], profileQuery?: string }} options
 */
function bootProductionOverlayHarness({ fetchBodies, profileQuery = PROFILE_QUERY }) {
  assert.ok(fs.existsSync(OVERLAY_JS), "production events-overlay.js must exist");
  for (const rel of SCRIPT_CHAIN) {
    assert.ok(fs.existsSync(path.join(ROOT, rel)), `${rel} must exist for harness`);
  }

  const telemetrySent = [];
  const timeoutIds = new Set();
  const fetchQueue = fetchBodies.map((body) => {
    if (body instanceof Error) return body;
    if (typeof body === "boolean") return overlayFetchBody(body);
    if (body && typeof body === "object" && !body.events && !body.stage) {
      return body;
    }
    return overlayFetchBody(Boolean(body && body.exists));
  });

  let latestWs = null;

  const scheduledSetTimeout = global.setTimeout;
  const scheduledClearTimeout = global.clearTimeout;

  function trackTimeout(fn, ms, ...rest) {
    const id = scheduledSetTimeout(() => {
      timeoutIds.delete(id);
      fn();
    }, ms, ...rest);
    timeoutIds.add(id);
    return id;
  }

  const byId = new Map();
  const body = createDomElement("body");
  body._registry = byId;
  const head = createDomElement("head");
  body.appendChild(head);

  for (const id of ["stage", "imgEl", "textEl", "imgTag", "vidTag"]) {
    const el = createDomElement(id === "imgTag" ? "img" : id === "vidTag" ? "video" : "div", {
      id,
    });
    byId.set(id, el);
    if (id === "imgTag" || id === "vidTag") {
      byId.get("imgEl").appendChild(el);
    } else if (id === "imgEl" || id === "textEl") {
      byId.get("stage").appendChild(el);
    }
  }
  body.appendChild(byId.get("stage"));

  const document = {
    body,
    head,
    getElementById(id) {
      return byId.get(id) || null;
    },
    createElement(tag) {
      const el = createDomElement(tag);
      el._registry = byId;
      return el;
    },
    fonts: {
      load() {
        return Promise.resolve([]);
      },
      ready: Promise.resolve(),
    },
  };

  const location = {
    protocol: "http:",
    host: "127.0.0.1:4040",
    origin: "http://127.0.0.1:4040",
    search: `?${profileQuery}`,
  };

  class MockWebSocket {
    static OPEN = 1;
    static CONNECTING = 0;
    static CLOSED = 3;

    constructor(url) {
      this.url = url;
      this.readyState = MockWebSocket.CONNECTING;
      this._listeners = new Map();
      latestWs = this;
      queueMicrotask(() => {
        this.readyState = MockWebSocket.OPEN;
        this._emit("open", {});
      });
    }

    addEventListener(type, handler) {
      if (!this._listeners.has(type)) this._listeners.set(type, []);
      this._listeners.get(type).push(handler);
    }

    send(raw) {
      let parsed;
      try {
        parsed = JSON.parse(raw);
      } catch {
        parsed = { parseError: true, raw };
      }
      telemetrySent.push(parsed);
    }

    _emit(type, event) {
      const list = this._listeners.get(type) || [];
      for (const handler of list) {
        try {
          handler(event);
        } catch (err) {
          throw err;
        }
      }
    }

    deliverMessage(obj) {
      this._emit("message", { data: JSON.stringify(obj) });
    }

    close() {
      this.readyState = MockWebSocket.CLOSED;
      this._listeners.clear();
    }
  }

  const windowListeners = new Map();
  function addWindowListener(type, handler) {
    if (!windowListeners.has(type)) windowListeners.set(type, []);
    windowListeners.get(type).push(handler);
  }

  const host = {
    console,
    setTimeout: trackTimeout,
    clearTimeout: scheduledClearTimeout,
    addEventListener: addWindowListener,
    URLSearchParams,
    Date,
    JSON,
    Math,
    Number,
    String,
    Boolean,
    Array,
    Object,
    Promise,
    Error,
    parseInt,
    parseFloat,
    isFinite: Number.isFinite,
    queueMicrotask,
    location,
    document,
    WebSocket: MockWebSocket,
    Audio: class MockAudio {
      play() {
        return Promise.resolve();
      }
      pause() {}
    },
    requestAnimationFrame(cb) {
      cb(0);
    },
    window: null,
    globalThis: null,
    fetch: async (url) => {
      const next = fetchQueue.shift();
      if (!next) {
        throw new Error(`unexpected fetch after queue exhausted: ${url}`);
      }
      if (next instanceof Error) throw next;
      return {
        ok: true,
        async json() {
          return next;
        },
      };
    },
    getComputedStyle() {
      return {
        paddingTop: "0px",
        paddingRight: "0px",
        paddingBottom: "0px",
        paddingLeft: "0px",
        fontFamily: "system-ui",
        fontWeight: "400",
        fontStyle: "normal",
        letterSpacing: "normal",
        lineHeight: "normal",
        whiteSpace: "pre-wrap",
        textAlign: "center",
        wordBreak: "normal",
        overflowWrap: "normal",
        webkitTextStroke: "0",
      };
    },
    innerWidth: 640,
    innerHeight: 360,
  };
  host.window = host;
  host.globalThis = host;

  const context = vm.createContext(host);
  for (const rel of SCRIPT_CHAIN) {
    const absolute = path.join(ROOT, rel);
    const source = fs.readFileSync(absolute, "utf8");
    vm.runInContext(source, context, { filename: absolute });
  }

  return {
    telemetrySent,
    feedWs: () => latestWs,
    loadedScripts: SCRIPT_CHAIN.map((rel) => path.join(ROOT, rel)),
    async waitForStartup() {
      await flushAsync(12);
    },
    async deliverAlert(deliveryId, extra = {}) {
      const ws = latestWs;
      assert.ok(ws, "feed WebSocket must exist after startup");
      ws.deliverMessage({
        type: "event-alert",
        deliveryId,
        eventType: "follow",
        platform: "twitch",
        data: { variables: { name: "StreamerFan" } },
        ...extra,
      });
      await flushAsync(16);
    },
    async deliverConfigUpdated() {
      const ws = latestWs;
      assert.ok(ws, "feed WebSocket must exist");
      ws.deliverMessage({ type: "events-overlay-config-updated" });
      await flushAsync(12);
    },
    dispose() {
      if (latestWs) latestWs.close();
      for (const id of timeoutIds) scheduledClearTimeout(id);
      timeoutIds.clear();
    },
  };
}

describe("events-overlay.js preloaded config telemetry (RED-10A integration)", () => {
  /** @type {ReturnType<typeof bootProductionOverlayHarness> | null} */
  let harness = null;

  afterEach(() => {
    if (harness) harness.dispose();
    harness = null;
  });

  it("startup exists:false then stamped alert acknowledges config_loaded exists:false per delivery", async () => {
    const deliveryId = "11111111-1111-4111-8111-111111111111";
    harness = bootProductionOverlayHarness({ fetchBodies: [false] });
    await harness.waitForStartup();

    const ws = harness.feedWs();
    assert.match(ws.url, /profile=/, "production connect() must open /ws/feed with profile");
    assert.match(ws.url, /H/, "profile H&H2 must flow into WebSocket URL");

    await harness.deliverAlert(deliveryId);

    const sent = harness.telemetrySent;
    assert.equal(findPhase(sent, deliveryId, "ws_received").length, 1);
    assert.equal(findPhase(sent, deliveryId, "enqueued").length, 1);

    const loaded = findPhase(sent, deliveryId, "config_loaded");
    assert.equal(
      loaded.length,
      1,
      `RED-10A: preloaded cfg must emit exactly one config_loaded for ${deliveryId}; ` +
        `got phases ${sent
          .filter((m) => m.deliveryId === deliveryId)
          .map((m) => m.phase)
          .join(", ")}`
    );
    assertExactConfigLoadedAck(loaded[0], deliveryId, false, "exists:false startup");
  });

  it("startup exists:true then stamped alert acknowledges config_loaded exists:true", async () => {
    const deliveryId = "22222222-2222-4222-8222-222222222222";
    harness = bootProductionOverlayHarness({ fetchBodies: [true] });
    await harness.waitForStartup();
    await harness.deliverAlert(deliveryId);

    const sent = harness.telemetrySent;
    assert.equal(findPhase(sent, deliveryId, "ws_received").length, 1);
    assert.equal(findPhase(sent, deliveryId, "enqueued").length, 1);

    const loaded = findPhase(sent, deliveryId, "config_loaded");
    assert.equal(
      loaded.length,
      1,
      `RED-10A: preloaded exists:true must emit config_loaded for ${deliveryId}`
    );
    assertExactConfigLoadedAck(loaded[0], deliveryId, true, "exists:true startup");
  });

  it("after config-updated reload, new alert reports latest exists not stale startup value", async () => {
    const firstId = "33333333-3333-4333-8333-333333333333";
    const secondId = "44444444-4444-4444-8444-444444444444";
    harness = bootProductionOverlayHarness({ fetchBodies: [false, true] });
    await harness.waitForStartup();
    await harness.deliverAlert(firstId);

    const afterFirst = harness.telemetrySent;
    const firstLoaded = findPhase(afterFirst, firstId, "config_loaded");
    assert.equal(firstLoaded.length, 1, "first alert must config_loaded exists:false");
    assertExactConfigLoadedAck(firstLoaded[0], firstId, false, "before config-updated");

    await harness.deliverConfigUpdated();
    await harness.deliverAlert(secondId);

    const sent = harness.telemetrySent;
    assert.equal(findPhase(sent, secondId, "ws_received").length, 1);
    assert.equal(findPhase(sent, secondId, "enqueued").length, 1);

    const secondLoaded = findPhase(sent, secondId, "config_loaded");
    assert.equal(
      secondLoaded.length,
      1,
      `RED-10A: post-reload alert must config_loaded with fresh exists:true for ${secondId}`
    );
    assertExactConfigLoadedAck(secondLoaded[0], secondId, true, "after config-updated");
  });

  it("when startup leaves cfg empty, alert-driven load still emits config_loaded (existing path)", async () => {
    const deliveryId = "55555555-5555-4555-8555-555555555555";
    harness = bootProductionOverlayHarness({
      fetchBodies: [
        { exists: false, config: null },
        false,
      ],
    });
    await harness.waitForStartup();
    await harness.deliverAlert(deliveryId);

    const sent = harness.telemetrySent;
    assert.equal(findPhase(sent, deliveryId, "ws_received").length, 1);
    const loaded = findPhase(sent, deliveryId, "config_loaded");
    assert.equal(
      loaded.length,
      1,
      "cfg-null path should already emit config_loaded on alert retry"
    );
    assertExactConfigLoadedAck(loaded[0], deliveryId, false, "cfg absent retry");
    assert.equal(findPhase(sent, deliveryId, "enqueued").length, 1);
  });
});

describe("events-overlay harness loads production bundle scripts", () => {
  it("executes on-disk events-overlay.js (not a trimmed copy)", () => {
    const harness = bootProductionOverlayHarness({ fetchBodies: [false] });
    assert.deepEqual(
      harness.loadedScripts.map((p) => path.basename(p)),
      SCRIPT_CHAIN.map((p) => p)
    );
    assert.ok(
      fs.statSync(OVERLAY_JS).size > 10_000,
      "events-overlay.js must be full production module"
    );
    harness.dispose();
  });
});