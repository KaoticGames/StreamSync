"use strict";

const { describe, it } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const bundledEnvPath = path.join(__dirname, "..", "config", "bundled.env");
const bundledEnv = fs.readFileSync(bundledEnvPath, "utf8");

function valueFor(key) {
  const line = bundledEnv
    .split(/\r?\n/)
    .find((candidate) => candidate.trimStart().startsWith(`${key}=`));
  assert.ok(line, `${key} must be present in config/bundled.env`);
  return line.slice(line.indexOf("=") + 1).trim();
}

describe("bundled runtime configuration", () => {
  it("ships the public Twitch client ID required by fresh installs", () => {
    assert.notEqual(
      valueFor("TWITCH_CLIENT_ID"),
      "",
      "TWITCH_CLIENT_ID is a public application identifier and must not be stripped from release builds"
    );
  });

  it("keeps the public desktop OAuth callback fixed to the registered loopback URL", () => {
    assert.equal(
      valueFor("TWITCH_REDIRECT_URI"),
      "http://localhost:4040/auth/twitch/callback"
    );
  });
});
