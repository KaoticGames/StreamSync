"use strict";

// Regression: the OBS events overlay must load Google fonts through the
// same-origin /google-fonts.css proxy. The overlay CSP only allows
// style-src/font-src 'self', so a direct fonts.googleapis.com link is blocked
// and alerts silently render in the browser's default serif.

const { describe, it } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const ROOT = path.join(__dirname, "..");
require(path.join(ROOT, "events-overlay-fonts.js"));
const fonts = globalThis.StreamSyncOverlayFonts;

describe("events overlay Google font loading", () => {
  it("exports the font helpers onto globalThis", () => {
    assert.ok(fonts, "StreamSyncOverlayFonts must load onto globalThis");
    assert.equal(typeof fonts.googleFontCssHref, "function");
    assert.equal(typeof fonts.fontFamilyStack, "function");
  });

  it("builds a same-origin proxy href, never a third-party origin", () => {
    assert.equal(fonts.googleFontCssHref("Bangers"), "/google-fonts.css?family=Bangers");
    assert.equal(
      fonts.googleFontCssHref("  Press Start 2P "),
      "/google-fonts.css?family=Press%20Start%202P"
    );
    const href = fonts.googleFontCssHref("Montserrat");
    assert.ok(href.startsWith("/"), "href must be same-origin relative");
    assert.ok(!/googleapis|gstatic|^https?:/i.test(href), `unexpected origin in ${href}`);
  });

  it("returns empty href for an empty family", () => {
    assert.equal(fonts.googleFontCssHref(""), "");
    assert.equal(fonts.googleFontCssHref("   "), "");
    assert.equal(fonts.googleFontCssHref(null), "");
  });

  it("always ends the family stack with a sans-serif fallback, never default serif", () => {
    assert.equal(
      fonts.fontFamilyStack("Bangers"),
      '"Bangers", system-ui, -apple-system, "Segoe UI", sans-serif'
    );
    assert.equal(
      fonts.fontFamilyStack(""),
      'system-ui, -apple-system, "Segoe UI", sans-serif'
    );
    assert.match(fonts.fontFamilyStack('Evil"Font'), /^"Evil\\"Font", /);
  });

  it("passes an existing CSS stack through instead of quoting it as one name", () => {
    assert.equal(
      fonts.fontFamilyStack("Montserrat, system-ui, sans-serif"),
      'Montserrat, system-ui, sans-serif, system-ui, -apple-system, "Segoe UI", sans-serif'
    );
  });

  it("events-overlay.js loads fonts only through the helper, with no direct Google link", () => {
    const src = fs.readFileSync(path.join(ROOT, "events-overlay.js"), "utf8");
    assert.ok(!/fonts\.googleapis\.com|fonts\.gstatic\.com/.test(src),
      "events-overlay.js must not reference Google font origins directly");
    assert.match(src, /StreamSyncOverlayFonts/, "overlay must use the shared font helpers");
  });

  it("the overlay page and desktop bundle ship the font helper", () => {
    const html = fs.readFileSync(path.join(ROOT, "overlay-server", "events-overlay.html"), "utf8");
    const helperIdx = html.indexOf('src="/events-overlay-fonts.js');
    const overlayIdx = html.indexOf('src="/events-overlay.js');
    assert.ok(helperIdx >= 0, "events-overlay.html must load /events-overlay-fonts.js");
    assert.ok(helperIdx < overlayIdx, "font helper must load before events-overlay.js");

    const conf = JSON.parse(fs.readFileSync(
      path.join(ROOT, "crates", "stream-sync-desktop", "tauri.conf.json"), "utf8"));
    const resources = conf.bundle && conf.bundle.resources;
    assert.equal(resources["../../events-overlay-fonts.js"], "events-overlay-fonts.js",
      "tauri bundle must package events-overlay-fonts.js");
  });

  it("no page served under the overlay CSP links Google font origins directly", () => {
    const dir = path.join(ROOT, "overlay-server");
    for (const f of fs.readdirSync(dir).filter((n) => /\.(html|js)$/.test(n))) {
      const src = fs.readFileSync(path.join(dir, f), "utf8");
      assert.ok(!/fonts\.googleapis\.com|fonts\.gstatic\.com/.test(src),
        `overlay-server/${f} must load Google fonts via /google-fonts.css, not directly`);
    }
  });

  it("chat overlay (OBS and preview) and Events Studio load fonts through the proxy", () => {
    for (const f of ["chat-overlay.html", "events-studio.html"]) {
      const src = fs.readFileSync(path.join(ROOT, "overlay-server", f), "utf8");
      assert.match(src, /"\/google-fonts\.css\?family=" \+ encodeURIComponent\(fam\)/,
        `${f} must build the same-origin proxy href`);
    }
  });
});
