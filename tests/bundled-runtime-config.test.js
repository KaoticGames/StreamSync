"use strict";

const { describe, it } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { spawnSync } = require("node:child_process");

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
  it("ships the registered public Twitch client ID required by fresh installs", () => {
    assert.equal(
      valueFor("TWITCH_CLIENT_ID"),
      "9jzc2yv06x2jkd53asbsqf3ju6rk3k",
      "the bundled ID must remain the registered public Stream Sync OAuth client"
    );
  });

  it("keeps the public desktop OAuth callback fixed to the registered loopback URL", () => {
    assert.equal(
      valueFor("TWITCH_REDIRECT_URI"),
      "http://localhost:4040/auth/twitch/callback"
    );
  });

  it("release preparation never replaces public config with local dotenv contents", () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "streamsync-public-config-"));
    try {
      fs.mkdirSync(path.join(root, "scripts"), { recursive: true });
      fs.mkdirSync(path.join(root, "config"), { recursive: true });
      fs.copyFileSync(
        path.join(__dirname, "..", "scripts", "prepare-release.js"),
        path.join(root, "scripts", "prepare-release.js")
      );
      const expected = fs.readFileSync(bundledEnvPath, "utf8");
      fs.writeFileSync(path.join(root, "config", "bundled.env"), expected);
      fs.writeFileSync(
        path.join(root, ".env"),
        "TWITCH_CLIENT_ID=wrong-local-id\nTWITCH_CLIENT_SECRET=must-not-be-bundled\n"
      );

      const result = spawnSync(process.execPath, [path.join(root, "scripts", "prepare-release.js")], {
        cwd: root,
        encoding: "utf8",
      });

      assert.equal(result.status, 0, result.stderr || result.stdout);
      assert.equal(fs.readFileSync(path.join(root, "config", "bundled.env"), "utf8"), expected);
      assert.doesNotMatch(
        fs.readFileSync(path.join(root, "config", "bundled.env"), "utf8"),
        /TWITCH_CLIENT_SECRET/
      );
    } finally {
      fs.rmSync(root, { recursive: true, force: true });
    }
  });
});
