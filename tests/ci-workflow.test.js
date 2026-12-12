"use strict";

const { describe, it } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

const repoRoot = path.join(__dirname, "..");
const ciWorkflow = fs.readFileSync(
  path.join(repoRoot, ".github", "workflows", "ci.yml"),
  "utf8"
);
const releaseWorkflow = fs.readFileSync(
  path.join(repoRoot, ".github", "workflows", "release.yml"),
  "utf8"
);
const qualityWorkflow = fs.readFileSync(
  path.join(repoRoot, ".github", "workflows", "quality.yml"),
  "utf8"
);
const ciTauriConfig = JSON.parse(
  fs.readFileSync(
    path.join(repoRoot, "crates", "stream-sync-desktop", "tauri.ci.conf.json"),
    "utf8"
  )
);
const prodTauriConfig = JSON.parse(
  fs.readFileSync(
    path.join(repoRoot, "crates", "stream-sync-desktop", "tauri.conf.json"),
    "utf8"
  )
);

function workflowStep(workflow, name) {
  const match = workflow.match(
    new RegExp(
      `^\\s{6}- name: ${name}\\n([\\s\\S]*?)(?=^\\s{6}- (?:name|uses):|^\\s{2}[a-zA-Z0-9_-]+:|(?![\\s\\S]))`,
      "m"
    )
  );
  assert.ok(match, `${name} step exists`);
  return match[0];
}

describe("CI workflow", () => {
  it("pins vendored Opus compatibility for every Linux Rust quality build", () => {
    assert.match(
      qualityWorkflow,
      /^env:\n  CMAKE_POLICY_VERSION_MINIMUM:\s*"3\.5"$/m,
      "quality jobs must set the CMake policy floor before Clippy or tests compile audiopus_sys"
    );
  });

  it("runs retained In-Sync receipt targets with vendored Opus compatibility", () => {
    const jobStart = ciWorkflow.indexOf("  phase0c-linux-receipt-durability:");
    assert.ok(jobStart >= 0, "Linux receipt durability job exists");
    const nextJob = ciWorkflow.indexOf("\n  windows-installer:", jobStart);
    const job = ciWorkflow.slice(jobStart, nextJob);
    assert.match(job, /CMAKE_POLICY_VERSION_MINIMUM:\s*"3\.5"/);
    assert.match(job, /run_suite 'journal_session_bootstrap_security'/);
    assert.match(job, /run_suite 'collision_requires_dir_sync_before_ok'/);
    assert.match(
      job,
      /TARGET=in_sync_lifecycle_receipt_after_publication_checkpoint[\s\S]*?test "\$n" -eq 9[\s\S]*?cargo test -p stream-sync-core --test "\$TARGET"/
    );
    assert.match(
      job,
      /TARGET=in_sync_lifecycle_cancel_checkpoint[\s\S]*?test "\$n" -eq 5[\s\S]*?cargo test -p stream-sync-core --test "\$TARGET"/
    );
    assert.doesNotMatch(job, /2>\/dev\/null/, "compile errors must remain visible");
  });

  it("pins vendored Opus compatibility for CI and release installer builds", () => {
    for (const [pathName, step] of [
      ["CI", workflowStep(ciWorkflow, "NSIS installer")],
      [
        "release",
        workflowStep(releaseWorkflow, "NSIS installer with updater artifacts"),
      ],
    ]) {
      assert.match(
        step,
        /CMAKE_POLICY_VERSION_MINIMUM:\s*"3\.5"/,
        `${pathName} installer pins the third-party Opus CMake policy floor`
      );
      assert.match(
        step,
        /npx tauri build --features windows-vendored-opus --bundles nsis --ci/,
        `${pathName} installer explicitly enables vendored Opus`
      );
    }
  });

  it("windows-installer smoke uses checked-in CI Tauri config override", () => {
    const jobStart = ciWorkflow.indexOf("  windows-installer:");
    assert.ok(jobStart >= 0, "windows-installer job exists");
    const nextJob = ciWorkflow.indexOf("\n  signed-release:", jobStart);
    const job = ciWorkflow.slice(jobStart, nextJob);
    assert.match(
      job,
      /npx tauri build --features windows-vendored-opus --bundles nsis --ci --no-sign --config tauri\.ci\.conf\.json/
    );
    assert.doesNotMatch(
      job,
      /--config '\{\\"bundle\\"/,
      "inline JSON --config is stripped by PowerShell and must not be used"
    );
    assert.equal(ciTauriConfig.bundle.createUpdaterArtifacts, false);
  });

  it("phase0c Windows voice_delivery filters use nonzero : test line counts", () => {
    const jobStart = ciWorkflow.indexOf("  phase0c-windows:");
    assert.ok(jobStart >= 0, "phase0c-windows job exists");
    const nextJob = ciWorkflow.indexOf("\n  windows-installer:", jobStart);
    const job = ciWorkflow.slice(jobStart, nextJob);
    assert.doesNotMatch(job, /\brg\b/, "Windows Git Bash has no ripgrep; count via grep");
    assert.match(job, /grep -cE ": test\\r\?\$"/);
    assert.match(job, /test "\$n" -gt 0/);
    assert.doesNotMatch(job, /partial_sparse_hole/);
    const filters = [
      "voice_delivery::ingest::",
      "checkpoint_adversarial",
      "session_constructor_substitution",
      "generation_domain_bounds",
    ];
    for (const f of filters) {
      assert.match(job, new RegExp(`run_suite '${f.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}'`));
    }
  });

  it("production tauri.conf.json still enables signed updater artifacts for release", () => {
    assert.equal(prodTauriConfig.bundle.createUpdaterArtifacts, true);
    assert.match(
      releaseWorkflow,
      /npx tauri build --features windows-vendored-opus --bundles nsis --ci\s*\n\s+working-directory: crates\/stream-sync-desktop/
    );
    assert.doesNotMatch(
      releaseWorkflow,
      /tauri\.ci\.conf\.json/,
      "release must not use CI-only updater override"
    );
    assert.match(releaseWorkflow, /if \(-not \$sig\)[\s\S]*?throw/);
  });
});
