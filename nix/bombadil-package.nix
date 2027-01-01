{ lib, fetchFromGitHub, rustPlatform, writeText }:

# Antithesis Bombadil (browser CDP mode) for sandboxed autonomous UI fuzzing.
# Built from upstream source with `--no-default-features` (no terminal/ghostty/zig
# or external RPC drivers) and a deterministic `BOMBADIL_SEED` / `BOMBADIL_MAX_STEPS`
# patch for reproducible verification receipts.
let
  version = "0.9.0";
  src = fetchFromGitHub {
    owner = "antithesishq";
    repo = "bombadil";
    rev = "9332fc4fdf07f5ad93e98d9ba52f81a9f0227b9a";
    hash = "sha256-m2aHNl5ozB6fChEQRVUIDXxSohMq3zHM0wAP+hLj75s=";
  };
  deterministicSeedPatch = writeText "bombadil-deterministic-seed.patch" ''
diff -ruN a/lib/bombadil-browser/src/strategy.rs b/lib/bombadil-browser/src/strategy.rs
--- a/lib/bombadil-browser/src/strategy.rs	1969-12-31 19:00:01.000000000 -0500
+++ b/lib/bombadil-browser/src/strategy.rs	2027-01-01 13:06:19.979354875 -0500
@@ -38,6 +38,8 @@
     pub allow_urls: Vec<MatchPattern>,
     pub violations_count: u64,
     pub quiet: bool,
+    pub max_steps: Option<u64>,
+    pub steps_executed: u64,
 }
 
 #[derive(Clone, Copy, Debug)]
@@ -196,6 +198,17 @@
             }));
         }
 
+        if let Some(max_steps) = self.max_steps
+            && self.steps_executed >= max_steps
+        {
+            log::info!("step limit ({max_steps}) reached, stopping");
+            return Ok(ControlFlow::Stop(TestResult {
+                exit_reason: ExitReason::TimeLimit,
+                violations_count: self.violations_count,
+            }));
+        }
+        self.steps_executed = self.steps_executed.saturating_add(1);
+
         Ok(ControlFlow::Continue(()))
     }
 
@@ -304,6 +317,8 @@
             allow_urls: vec![],
             violations_count: 0,
             quiet: true,
+            max_steps: None,
+            steps_executed: 0,
         };
         assert_eq!(
             strategy
diff -ruN a/lib/bombadil-cli/src/browser.rs b/lib/bombadil-cli/src/browser.rs
--- a/lib/bombadil-cli/src/browser.rs	1969-12-31 19:00:01.000000000 -0500
+++ b/lib/bombadil-cli/src/browser.rs	2027-01-01 13:06:19.979922630 -0500
@@ -13,6 +13,7 @@
     trace::writer::{FileOutputWriter, FileTraceWriter},
 };
 use clap::Args;
+use rand::{SeedableRng, TryRng, rngs::StdRng};
 use std::{
     fs::File,
     io,
@@ -53,6 +54,58 @@
     browser_trace, duration, fuzz_report, inspect_server, output_path,
 };
 
+/// Deterministic `StdRng` when `BOMBADIL_SEED` is configured, falling back to
+/// `AntithesisRng` otherwise.
+pub(crate) enum SeededOrAntithesisRng {
+    Seeded(StdRng),
+    Antithesis(AntithesisRng),
+}
+
+impl TryRng for SeededOrAntithesisRng {
+    type Error = core::convert::Infallible;
+
+    fn try_next_u32(&mut self) -> std::result::Result<u32, Self::Error> {
+        match self {
+            Self::Seeded(rng) => rng.try_next_u32(),
+            Self::Antithesis(rng) => rng.try_next_u32(),
+        }
+    }
+
+    fn try_next_u64(&mut self) -> std::result::Result<u64, Self::Error> {
+        match self {
+            Self::Seeded(rng) => rng.try_next_u64(),
+            Self::Antithesis(rng) => rng.try_next_u64(),
+        }
+    }
+
+    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> std::result::Result<(), Self::Error> {
+        match self {
+            Self::Seeded(rng) => rng.try_fill_bytes(dest),
+            Self::Antithesis(rng) => rng.try_fill_bytes(dest),
+        }
+    }
+}
+
+fn parse_seed_from_env() -> Result<Option<u64>> {
+    match std::env::var("BOMBADIL_SEED") {
+        Ok(raw) if !raw.trim().is_empty() => {
+            let seed: u64 = raw
+                .trim()
+                .parse()
+                .with_context(|| format!("invalid BOMBADIL_SEED `{raw}`; expected u64"))?;
+            Ok(Some(seed))
+        }
+        _ => Ok(None),
+    }
+}
+
+fn seed_or_antithesis_rng(seed: Option<u64>) -> SeededOrAntithesisRng {
+    match seed {
+        Some(seed) => SeededOrAntithesisRng::Seeded(StdRng::seed_from_u64(seed)),
+        None => SeededOrAntithesisRng::Antithesis(AntithesisRng),
+    }
+}
+
 const DEFAULT_WIDTH: u16 = 1024;
 const DEFAULT_HEIGHT: u16 = 768;
 const DEFAULT_DEVICE_SCALE_FACTOR: f64 = 1.0;
@@ -1123,12 +1176,13 @@
         blocks: blocks.clone(),
     });
 
+    let seed = parse_seed_from_env()?;
     let result = fuzzer::fuzz(fuzzer::FuzzOptions {
-        rng: AntithesisRng,
+        rng: seed_or_antithesis_rng(seed),
         driver,
         specification_bundle,
         strategy: move || TestStrategy {
-            rng: AntithesisRng,
+            rng: seed_or_antithesis_rng(seed),
             mode: TestMode::RandomWalk,
             exit_on_violation: false,
             test_start: None,
@@ -1136,6 +1190,8 @@
             violations_count: 0,
             allow_urls: allow_urls.clone(),
             quiet: true,
+            max_steps: None,
+            steps_executed: 0,
         },
         weights,
         interrupted: interrupt.flag(),
@@ -1178,7 +1234,7 @@
     test_options: &TestOptions,
     allow_urls: Vec<MatchPattern>,
     exit_on_violation: bool,
-) -> Result<TestStrategy<AntithesisRng>> {
+) -> Result<TestStrategy<SeededOrAntithesisRng>> {
     let mode = resolve_test_mode(test_options)?;
     if let Some(duration) = test_options.time_limit {
         log::info!(
@@ -1186,8 +1242,21 @@
             duration::format_duration(duration)
         );
     }
+    let seed = parse_seed_from_env()?;
+    if let Some(seed) = seed {
+        log::info!("deterministic seed set to {seed}");
+    }
+    let rng = seed_or_antithesis_rng(seed);
+    let max_steps = match std::env::var("BOMBADIL_MAX_STEPS") {
+        Ok(raw) if !raw.trim().is_empty() => Some(
+            raw.trim()
+                .parse::<u64>()
+                .with_context(|| format!("invalid BOMBADIL_MAX_STEPS `{raw}`; expected u64"))?,
+        ),
+        _ => None,
+    };
     Ok(TestStrategy {
-        rng: AntithesisRng,
+        rng,
         mode,
         exit_on_violation,
         test_start: None,
@@ -1195,6 +1264,8 @@
         violations_count: 0,
         allow_urls,
         quiet: false,
+        max_steps,
+        steps_executed: 0,
     })
 }
 
@@ -1222,11 +1293,12 @@
         blocks: blocks.clone(),
     });
 
+    let seed = parse_seed_from_env()?;
     let result = bombadil::shrink::shrink(bombadil::shrink::ShrinkOptions {
         driver,
         specification_bundle,
         strategy: move || TestStrategy {
-            rng: AntithesisRng,
+            rng: seed_or_antithesis_rng(seed),
             mode: TestMode::RandomWalk,
             exit_on_violation: false,
             test_start: None,
@@ -1234,6 +1306,8 @@
             violations_count: 0,
             allow_urls: allow_urls.clone(),
             quiet: true,
+            max_steps: None,
+            steps_executed: 0,
         },
         trace_writer: |path| FileTraceWriter::initialize(path, false),
         trace: options.trace.map_actions(|action| action.to_internal()),
  '';
in
rustPlatform.buildRustPackage {
  pname = "bombadil";
  inherit version src;

  patches = [
    deterministicSeedPatch
  ];

  # Skip building the optional WASM inspect UI (`trunk`) so `bombadil-cli/build.rs`
  # emits its built-in placeholder without requiring wasm32/trunk in the closure.
  postPatch = ''
    substituteInPlace lib/bombadil-cli/build.rs \
      --replace-fail 'if !inspect_directory.join("Cargo.toml").exists() {' 'if true {'
  '';

  cargoLock = {
    lockFile = "${src}/Cargo.lock";
    outputHashes = {
      "libghostty-vt-0.2.1" = "sha256-PZNK4Os+jCOCAum8W07n1/VaDxxcAqYCGktEWcoc16M=";
    };
  };

  cargoBuildFlags = [
    "-p"
    "bombadil-cli"
    "--no-default-features"
  ];

  # Upstream integration tests require headed browsers and libhegel_c.
  doCheck = false;

  meta = {
    description = "Property-based autonomous UI fuzzer over direct Chrome DevTools Protocol";
    homepage = "https://github.com/antithesishq/bombadil";
    license = lib.licenses.mit;
    mainProgram = "bombadil";
  };
}
