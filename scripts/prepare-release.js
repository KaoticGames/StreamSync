#!/usr/bin/env node
/**
 * Validates the tracked public runtime config used by installer builds.
 * Local dotenv files may contain developer-only values and must never be copied
 * into the packaged resource.
 */
const fs = require("fs");
const path = require("path");

const rustRoot = path.resolve(__dirname, "..");
const bundledEnvPath = path.join(rustRoot, "config", "bundled.env");

if (!fs.existsSync(bundledEnvPath)) {
  console.error("[prepare-release] Missing tracked config/bundled.env");
  process.exit(1);
}

const bundledEnv = fs.readFileSync(bundledEnvPath, "utf8");
const values = new Map();
for (const rawLine of bundledEnv.split(/\r?\n/)) {
  const line = rawLine.trim();
  if (!line || line.startsWith("#")) continue;
  const separator = line.indexOf("=");
  if (separator < 1) continue;
  values.set(line.slice(0, separator).trim(), line.slice(separator + 1).trim());
}

if (!values.get("TWITCH_CLIENT_ID")) {
  console.error("[prepare-release] TWITCH_CLIENT_ID is missing from config/bundled.env");
  process.exit(1);
}

if (values.has("TWITCH_CLIENT_SECRET")) {
  console.error("[prepare-release] TWITCH_CLIENT_SECRET must never be bundled");
  process.exit(1);
}

console.log("[prepare-release] Validated tracked public config/bundled.env");
