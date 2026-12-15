#!/usr/bin/env node
// Check and verify order up Paseo plugin compatibility against newer @getpaseo/plugin
// releases while preserving backward compatibility with the pinned floor SDK (0.17.3).
//
// Usage:
//   node plugin/scripts/check-paseo-compat.mjs --check-only [--json]
//   node plugin/scripts/check-paseo-compat.mjs [--version 0.21.1] [--bump] [--json]

import { execFileSync } from "node:child_process";
import {
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const NPM_PACKAGE_URL = "https://registry.npmjs.org/@getpaseo/plugin";

export function parseSemver(raw) {
  const match = /^(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$/.exec(
    String(raw ?? "").trim(),
  );
  if (!match) return null;
  return {
    major: Number(match[1]),
    minor: Number(match[2]),
    patch: Number(match[3]),
    prerelease: match[4] ?? null,
    raw: String(raw).trim(),
  };
}

export function compareCore(a, b) {
  return a.major - b.major || a.minor - b.minor || a.patch - b.patch;
}

export function parseRange(range) {
  const match = /^>=(\d+\.\d+\.\d+)\s+<(\d+\.\d+\.\d+)$/.exec(String(range ?? "").trim());
  if (!match) {
    throw new Error(`Expected ">=lower <upper" range, got ${JSON.stringify(range)}`);
  }
  const lower = parseSemver(match[1]);
  const upper = parseSemver(match[2]);
  if (!lower || !upper) {
    throw new Error(`Invalid semver bounds in range ${JSON.stringify(range)}`);
  }
  return { lower, upper };
}

/**
 * Compute the next minor-line ceiling for a version (e.g. 0.21.1 or 0.22.0-beta.1 -> 0.22.0 / 0.23.0).
 */
export function nextMinorCeiling(version) {
  const parsed = typeof version === "string" ? parseSemver(version) : version;
  if (!parsed) throw new Error(`Invalid semver: ${JSON.stringify(version)}`);
  return `${parsed.major}.${parsed.minor + 1}.0`;
}

/**
 * Returns true if the version's (major, minor) line is at or above the range's exclusive upper bound.
 * Prereleases like 0.22.0-beta.1 count for the 0.22 line so we admit it before stable ships.
 */
export function needsRangeBump(range, candidateVersion) {
  const { upper } = parseRange(range);
  const candidate =
    typeof candidateVersion === "string" ? parseSemver(candidateVersion) : candidateVersion;
  if (!candidate) return false;
  if (candidate.major !== upper.major) return candidate.major > upper.major;
  return candidate.minor >= upper.minor;
}

/**
 * Choose the highest-line candidate from npm dist-tags (checking both `latest` and `beta`).
 * Ignores `canary` tags to avoid chasing transient CI snapshots.
 */
export function selectTargetVersion(distTags) {
  const candidates = [];
  for (const tag of ["latest", "beta"]) {
    const raw = distTags?.[tag];
    const parsed = parseSemver(raw);
    if (parsed) candidates.push({ tag, parsed });
  }
  if (candidates.length === 0) return null;
  candidates.sort((a, b) => {
    const coreDiff = compareCore(b.parsed, a.parsed);
    if (coreDiff !== 0) return coreDiff;
    // Prefer stable over prerelease for the same core version.
    if (!a.parsed.prerelease && b.parsed.prerelease) return -1;
    if (a.parsed.prerelease && !b.parsed.prerelease) return 1;
    return 0;
  });
  return {
    tag: candidates[0].tag,
    version: candidates[0].parsed.raw,
    parsed: candidates[0].parsed,
  };
}

/**
 * Pure text transform for bumping the Paseo upper bound across manifest, tests, and docs
 * while strictly preserving the existing lower bound (>=0.17.3).
 */
export function applyBumpToTexts({
  manifestText,
  requirementsTestText,
  overviewText,
  orderUpDocText,
  targetVersion,
}) {
  const manifest = JSON.parse(manifestText);
  const currentRange = manifest?.requirements?.paseo;
  const { lower } = parseRange(currentRange);
  const target = parseSemver(targetVersion);
  if (!target) throw new Error(`Invalid targetVersion: ${targetVersion}`);
  if (!needsRangeBump(currentRange, target)) {
    return {
      changed: false,
      previousRange: currentRange,
      nextRange: currentRange,
      manifestText,
      requirementsTestText,
      overviewText,
      orderUpDocText,
    };
  }

  const nextUpper = nextMinorCeiling(target);
  const nextRange = `>=${lower.major}.${lower.minor}.${lower.patch} <${nextUpper}`;
  manifest.requirements.paseo = nextRange;
  const updatedManifestText = `${JSON.stringify(manifest, null, 2)}\n`;

  const stableBase = `${target.major}.${target.minor}.0`;
  const exactTarget = `${target.major}.${target.minor}.${target.patch}`;
  const versionsToAdd =
    exactTarget === stableBase ? [stableBase] : [stableBase, exactTarget];

  let updatedReqTest = requirementsTestText;
  const admittedRe = /(for\s*\(\s*const\s+version\s+of\s*\[)([^\]]+)(\]\s*\))/;
  const admittedMatch = admittedRe.exec(updatedReqTest);
  if (!admittedMatch) {
    throw new Error("Could not locate admitted versions list in requirements.test.mjs");
  }
  const existingAdmitted = [...admittedMatch[2].matchAll(/"([^"]+)"/g)].map((m) => m[1]);
  for (const v of versionsToAdd) {
    if (!existingAdmitted.includes(v)) existingAdmitted.push(v);
  }
  updatedReqTest = updatedReqTest.replace(
    admittedRe,
    `$1${existingAdmitted.map((v) => `"${v}"`).join(", ")}$3`,
  );

  const excludedRe =
    /(test\("the range still excludes lines nobody has tried"[\s\S]*?for\s*\(\s*const\s+version\s+of\s*\[)([^\]]+)(\]\s*\))/;
  const excludedMatch = excludedRe.exec(updatedReqTest);
  if (!excludedMatch) {
    throw new Error("Could not locate excluded versions list in requirements.test.mjs");
  }
  const nextExcluded = [
    `${lower.major}.${lower.minor}.${Math.max(0, lower.patch - 1)}`,
    nextUpper,
    "1.0.0",
  ];
  updatedReqTest = updatedReqTest.replace(
    excludedRe,
    `$1${nextExcluded.map((v) => `"${v}"`).join(", ")}$3`,
  );

  const escapeRe = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const rangeRe = new RegExp(escapeRe(currentRange), "g");
  const updatedOverview = overviewText.replace(rangeRe, nextRange);
  const updatedOrderUpDoc = orderUpDocText.replace(rangeRe, nextRange);

  return {
    changed: true,
    previousRange: currentRange,
    nextRange,
    manifestText: updatedManifestText,
    requirementsTestText: updatedReqTest,
    overviewText: updatedOverview,
    orderUpDocText: updatedOrderUpDoc,
  };
}

async function fetchJson(url) {
  const res = await fetch(url, {
    headers: { Accept: "application/json" },
    signal: AbortSignal.timeout(15000),
  });
  if (!res.ok) {
    throw new Error(`HTTP ${res.status} fetching ${url}`);
  }
  return res.json();
}

function resolveNodeModules(pluginDir, explicitPath) {
  const candidates = [
    explicitPath,
    join(pluginDir, "node_modules"),
    join(process.env.HOME ?? "", "repos", "paseo-lific-kitchen", "node_modules"),
  ].filter(Boolean);
  for (const dir of candidates) {
    if (existsSync(join(dir, ".bin", "tsc")) && existsSync(join(dir, "@getpaseo", "plugin"))) {
      return dir;
    }
  }
  return null;
}

function runSuite(workRepoDir, pluginSubdir, label) {
  const pluginPath = join(workRepoDir, pluginSubdir);
  const tscBin = join(pluginPath, "node_modules", ".bin", "tsc");
  execFileSync(tscBin, ["-p", join(pluginPath, "tsconfig.json"), "--noEmit"], {
    cwd: workRepoDir,
    stdio: "pipe",
  });
  const testFiles = execFileSync("sh", ["-c", `ls "${pluginPath}"/tests/*.test.mjs`], {
    encoding: "utf8",
  })
    .trim()
    .split("\n")
    .filter(Boolean);
  execFileSync(process.execPath, ["--experimental-strip-types", "--test", ...testFiles], {
    cwd: workRepoDir,
    stdio: "pipe",
  });
  return { label, passed: true };
}

async function verifyAgainstTargetSdk({ repoRoot, pluginDir, nodeModulesDir, targetVersion }) {
  const pkgMeta = await fetchJson(`${NPM_PACKAGE_URL}/${encodeURIComponent(targetVersion)}`);
  const tarballUrl = pkgMeta?.dist?.tarball;
  if (
    typeof tarballUrl !== "string" ||
    !tarballUrl.startsWith("https://registry.npmjs.org/@getpaseo/plugin/")
  ) {
    throw new Error(`Refusing unexpected tarball URL: ${String(tarballUrl)}`);
  }

  const scratch = mkdtempSync(join(tmpdir(), "order-up-paseo-compat-"));
  try {
    const tgzPath = join(scratch, "sdk.tgz");
    const sdkExtract = join(scratch, "sdk");
    const workRepo = join(scratch, "repo");
    const workPlugin = join(workRepo, "plugin");
    mkdirSync(sdkExtract, { recursive: true });
    mkdirSync(workRepo, { recursive: true });

    const res = await fetch(tarballUrl, { signal: AbortSignal.timeout(30000) });
    if (!res.ok) throw new Error(`HTTP ${res.status} downloading ${tarballUrl}`);
    writeFileSync(tgzPath, Buffer.from(await res.arrayBuffer()));
    execFileSync("tar", ["-xzf", tgzPath, "-C", sdkExtract], { stdio: "pipe" });

    // Symlink sibling repo directories needed by agent-tools.test.mjs.
    for (const sibling of ["kitchen", "nix", "docs"]) {
      const src = join(repoRoot, sibling);
      if (existsSync(src)) symlinkSync(src, join(workRepo, sibling));
    }

    cpSync(pluginDir, workPlugin, {
      recursive: true,
      filter: (src) => !src.endsWith("/node_modules") && !src.includes("/node_modules/"),
    });
    cpSync(nodeModulesDir, join(workPlugin, "node_modules"), { recursive: true });

    const floorResult = runSuite(workRepo, "plugin", "floor-sdk");

    const targetSdkDest = join(workPlugin, "node_modules", "@getpaseo", "plugin");
    rmSync(targetSdkDest, { recursive: true, force: true });
    cpSync(join(sdkExtract, "package"), targetSdkDest, { recursive: true });

    const targetResult = runSuite(workRepo, "plugin", `target-${targetVersion}`);
    return { floorResult, targetResult };
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
}

async function main() {
  const args = process.argv.slice(2);
  let checkOnly = false;
  let doBump = false;
  let asJson = false;
  let explicitVersion = null;
  let explicitNodeModules = null;

  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    if (arg === "--check-only") checkOnly = true;
    else if (arg === "--bump") doBump = true;
    else if (arg === "--json") asJson = true;
    else if (arg === "--version") explicitVersion = args[++i] ?? null;
    else if (arg === "--node-modules") explicitNodeModules = args[++i] ?? null;
    else if (arg === "--help" || arg === "-h") {
      console.log(
        "Usage: node plugin/scripts/check-paseo-compat.mjs [--check-only] [--version X.Y.Z] [--bump] [--node-modules DIR] [--json]",
      );
      process.exit(0);
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }

  const scriptDir = dirname(fileURLToPath(import.meta.url));
  const pluginDir = resolve(scriptDir, "..");
  const repoRoot = resolve(pluginDir, "..");
  const manifestPath = join(pluginDir, "paseo-plugin.json");
  const manifestText = readFileSync(manifestPath, "utf8");
  const manifest = JSON.parse(manifestText);
  const currentRange = manifest?.requirements?.paseo;
  parseRange(currentRange);

  let latestTag = null;
  let betaTag = null;
  let targetVersion = explicitVersion;
  let selectedTag = explicitVersion ? "explicit" : null;

  if (!targetVersion) {
    const metadata = await fetchJson(NPM_PACKAGE_URL);
    const distTags = metadata?.["dist-tags"] ?? {};
    latestTag = distTags.latest ?? null;
    betaTag = distTags.beta ?? null;
    const selected = selectTargetVersion(distTags);
    if (!selected) {
      throw new Error("Could not determine latest or beta @getpaseo/plugin version from npm");
    }
    targetVersion = selected.version;
    selectedTag = selected.tag;
  }

  const needsBump = needsRangeBump(currentRange, targetVersion);
  const suggestedRange = needsBump
    ? `>=${parseRange(currentRange).lower.raw} <${nextMinorCeiling(targetVersion)}`
    : currentRange;

  const summary = {
    currentRange,
    latestTag,
    betaTag,
    targetVersion,
    selectedTag,
    needsBump,
    suggestedRange,
    verified: false,
    bumped: false,
  };

  if (checkOnly) {
    if (asJson) console.log(JSON.stringify(summary, null, 2));
    else {
      console.log(
        needsBump
          ? `OUTDATED: manifest ${currentRange} does not admit @getpaseo/plugin ${targetVersion} (${selectedTag}); suggested ${suggestedRange}`
          : `OK: manifest ${currentRange} admits @getpaseo/plugin ${targetVersion} (${selectedTag})`,
      );
    }
    process.exit(needsBump ? 2 : 0);
  }

  const nodeModulesDir = resolveNodeModules(pluginDir, explicitNodeModules);
  if (!nodeModulesDir) {
    throw new Error(
      "Could not find node_modules with tsc and @getpaseo/plugin; pass --node-modules DIR or run npm ci in plugin/",
    );
  }

  const verification = await verifyAgainstTargetSdk({
    repoRoot,
    pluginDir,
    nodeModulesDir,
    targetVersion,
  });
  summary.verified = verification.floorResult.passed && verification.targetResult.passed;

  if (doBump && needsBump && summary.verified) {
    const reqTestPath = join(pluginDir, "tests", "requirements.test.mjs");
    const overviewPath = join(pluginDir, "OVERVIEW.md");
    const orderUpDocPath = join(repoRoot, "docs", "operations.md");

    const updated = applyBumpToTexts({
      manifestText,
      requirementsTestText: readFileSync(reqTestPath, "utf8"),
      overviewText: readFileSync(overviewPath, "utf8"),
      orderUpDocText: readFileSync(orderUpDocPath, "utf8"),
      targetVersion,
    });
    if (updated.changed) {
      writeFileSync(manifestPath, updated.manifestText, "utf8");
      writeFileSync(reqTestPath, updated.requirementsTestText, "utf8");
      writeFileSync(overviewPath, updated.overviewText, "utf8");
      writeFileSync(orderUpDocPath, updated.orderUpDocText, "utf8");
      summary.bumped = true;
      summary.currentRange = updated.nextRange;
    }
  }

  if (asJson) {
    console.log(JSON.stringify(summary, null, 2));
  } else {
    console.log(
      `Verified floor SDK + @getpaseo/plugin@${targetVersion}: OK` +
        (summary.bumped ? ` (bumped range to ${summary.currentRange})` : ` (range ${summary.currentRange})`),
    );
  }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main().catch((err) => {
    console.error(err instanceof Error ? err.message : String(err));
    process.exit(1);
  });
}
