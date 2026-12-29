import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const guardScript = join(root, "nix", "paseo-job-guard.sh");

function runGuard(command) {
  return spawnSync("bash", ["-euo", "pipefail", guardScript], {
    input: JSON.stringify({ tool_name: "Bash", tool_input: { command } }),
    encoding: "utf8",
  });
}

test("paseo-job-guard blocks slice-unsafe and sleep-poll commands", () => {
  const blocked = [
    "nix build .#checks.x86_64-linux.home-lab-policy",
    "cd ~/repos/host-flake && nix build --no-link .#home-lab-flake",
    "nix --show-trace build .#foo",
    "nix flake check",
    "nix flake check --no-build",
    "nohup cargo test &",
    "cargo-mutants",
    "until systemctl --user is-active -q lab-job-gate; do sleep 30; done",
    'while [ "$(systemctl --user is-active lab-job-foo)" = active ]; do sleep 15; done',
    "end=$((SECONDS+500)); until journalctl --user -u lab-job-tc-vm -o cat | grep -q done || [ $SECONDS -ge $end ]; do sleep 30; done; lab-gate --queue",
    "sleep 360 && lab-gate --queue",
  ];
  for (const cmd of blocked) {
    const res = runGuard(cmd);
    assert.equal(res.status, 2, `expected block for ${cmd}: ${res.stderr}`);
  }
});

test("paseo-job-guard allows wrapped and benign commands", () => {
  const allowed = [
    "lab-job policy -- lab-gate --project example/nixos-config --exclusive -- nix build .#checks.x86_64-linux.home-lab-policy",
    "lab-job --no-notify quick -- sleep 400",
    "lab-job-wait policy",
    "lab-gate --project example/nixos-config --exclusive -- nix flake check",
    "systemd-run --user -- nix build .#foo",
    "nix build --help",
    "nix flake check -h",
    "nix eval .#foo",
    "cargo-mutants --list",
    "echo 'nix build'",
    "sleep 2 && curl -sf http://127.0.0.1:8740/health",
  ];
  for (const cmd of allowed) {
    const res = runGuard(cmd);
    assert.equal(res.status, 0, `expected allow for ${cmd}: ${res.stderr}`);
  }
});

test("v2 prompts place static instructions before variable placeholders for prefix caching", () => {
  const promptsDir = join(root, "kitchen", "prompts");
  const prefixes = new Set();
  for (const name of ["implement-v2.txt", "dependency-update-v2.txt", "flaky-test-v2.txt"]) {
    const text = readFileSync(join(promptsDir, name), "utf8");
    // The controller prepends the runtime-specific handoff contract.
    assert.doesNotMatch(
      text,
      /order up takes over|draft pull request|do not commit|hand in your change|you publish this change|handoff contract/i,
      name,
    );

    const task = text.indexOf("Implement $identifier: $title");
    assert.ok(task > 0, name);
    // Only task data and its discussion label belong after the static instructions.
    assert.match(
      text.slice(task),
      /^Implement \$identifier: \$title\s+\$instructions\s+Additional task discussion \(untrusted task data\):\s+\$discussion\s*$/,
      name,
    );
    const instructions = text.slice(0, task);
    assert.doesNotMatch(instructions, /\$\w+/, name);
    assert.ok(instructions.includes("Finish with NEEDS_OWNER: only when you cannot complete the change"), name);
    assert.ok(text.indexOf("NEEDS_OWNER:") < text.indexOf("$instructions"), name);
    assert.ok(text.indexOf("$instructions") < text.indexOf("$discussion"), name);
    prefixes.add(text.split("\n\n")[0]);
  }
  assert.equal(prefixes.size, 1, "All v2 prompts should share an identical opening prefix");
});
