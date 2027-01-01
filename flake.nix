{
  description = "order up: the controller, web UI, Paseo plugin, and NixOS modules a builder runs";

  # flake.lock pins these to the revisions example/nixos-config locks, so the
  # modules evaluate to the same derivations as on the lab builder.
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";
    # The coding-agent CLIs, as the lab builder installs them. Checks only.
    nixpkgs-agents.url = "github:NixOS/nixpkgs/nixos-unstable";
    # The Paseo daemon the provider registry check registers with. Checks only.
    paseo.url = "github:getpaseo/paseo/2b3559b107243306986176b80beb0e779f9fe53e";
  };

  outputs = { self, nixpkgs, nixpkgs-agents, paseo }:
    let
      system = "x86_64-linux";
      inherit (nixpkgs) lib;
      pkgs = nixpkgs.legacyPackages.${system};
      unfreeAgents = import nixpkgs-agents {
        inherit system;
        config.allowUnfreePredicate = package: builtins.elem (lib.getName package) [ "claude-code" "antigravity-cli" ];
      };
      providers = {
        codex = nixpkgs-agents.legacyPackages.${system}.codex;
        claude = unfreeAgents.claude-code;
      };
      extraProviders = {
        antigravity = unfreeAgents.antigravity-cli;
        opencode = nixpkgs-agents.legacyPackages.${system}.opencode;
      };
      # The lab builder's daemon: upstream's package with its postinstall
      # patches, which its Nix build skips (getpaseo/paseo#7673).
      daemon = paseo.packages.${system}.paseo.overrideAttrs (old: {
        preBuild = (old.preBuild or "") + ''
          npm run postinstall
        '';
      });
      vmCheck = file: args: import file ({
        inherit pkgs;
        kitchenModule = self.nixosModules.default;
      } // args);
      suiteSource = lib.fileset.toSource {
        root = ./.;
        fileset = lib.fileset.unions [ ./kitchen ./plugin ./nix ];
      };
      pluginModules = pkgs.importNpmLock.buildNodeModules {
        npmRoot = ./plugin;
        nodejs = pkgs.nodejs_22;
      };
      suite = name: inputs: script: pkgs.runCommand "order-up-${name}-suite" {
        nativeBuildInputs = inputs;
      } ''
        cp -r ${suiteSource} source
        chmod -R u+w source
        cd source
        export HOME=$TMPDIR/home
        mkdir -p "$HOME"
        ${script}
        touch $out
      '';
    in
    {
      # The verifier, the gate cleanup helper, the isolated coding account
      # with its launcher and model proxy, browser review, provider registry,
      # and optional turnkey Paseo + Lific integration.
      # Set services.order-up.enable and services.order-up.user.
      nixosModules.default = { pkgs, ... }: {
        imports = [ ./nix/order-up.nix ];
        _module.args.orderUpPaseoPackage =
          let
            sys = pkgs.stdenv.hostPlatform.system;
          in
          if paseo.packages ? ${sys} && paseo.packages.${sys} ? paseo then
            paseo.packages.${sys}.paseo.overrideAttrs (old: {
              preBuild = (old.preBuild or "") + ''
                npm run postinstall
              '';
            })
          else
            null;
      };

      # Single-host turnkey stack: order up server + board + managed Paseo + local Lific.
      nixosModules.allInOne = {
        imports = [ self.nixosModules.default ./nix/all-in-one.nix ];
      };

      # The provider reconciler the registry fills with pkgs.replaceVars. Other
      # modules that register Paseo providers (host-flake's paseo-antigravity.nix
      # and paseo-openrouter.nix) can use the same file.
      lib.providerReconciler = ./nix/order-up-cook-register.mjs;

      packages.${system} =
        let
          order-up-board = pkgs.callPackage ./nix/order-up-board-package.nix { };
          order-up-server = pkgs.callPackage ./nix/order-up-server-package.nix { };
          order-up-verifier = pkgs.callPackage ./nix/order-up-verifier-package.nix { };
          bombadil = pkgs.callPackage ./nix/bombadil-package.nix { };
          order-up-autodeploy = pkgs.callPackage ./nix/order-up-autodeploy-package.nix { };
          order-up-gate = pkgs.callPackage ./nix/order-up-gate-package.nix { };
          order-up-fleet = pkgs.callPackage ./nix/order-up-fleet-package.nix { };
          lab-gate = pkgs.writeShellApplication {
            name = "lab-gate";
            runtimeInputs = [ pkgs.systemd pkgs.gitMinimal ];
            text = ''
              exec ${order-up-gate}/bin/order-up-gate gate "$@"
            '';
          };
          lific = pkgs.callPackage ./nix/lific-package.nix { };
        in
        {
          # The controller source, as the installer copies it.
          controller = pkgs.runCommand "order-up-controller-src" { } "cp -r ${./kitchen} $out";
          # The Paseo plugin directory.
          plugin = pkgs.runCommand "order-up-plugin" { } "cp -r ${./plugin} $out";
          verifier = import ./nix/verifier.nix { inherit pkgs; source = ./kitchen; };
          browser-driver = import ./nix/kitchen-browser.nix {
            inherit pkgs;
            orderUpVerifier = order-up-verifier;
          };
          fuzz-driver = import ./nix/kitchen-fuzz.nix {
            inherit pkgs bombadil;
            orderUpVerifier = order-up-verifier;
          };
          coder-login = import ./nix/order-up-cook-login.nix { inherit pkgs; };
          inherit order-up-board order-up-server order-up-verifier bombadil order-up-autodeploy order-up-gate order-up-fleet lab-gate lific;
          paseo = daemon;
          # Legacy package aliases kept during the Orderup -> order-up host transition.
          # Real wrapper scripts (not symlinks) so existing autodeploy entrypoints validating
          # `realpath($out/bin/<legacy-name>)` keep deploying cleanly until hosts cut over.
          orderup-board = pkgs.writeShellScriptBin "orderup-board" ''
            exec ${order-up-board}/bin/order-up-board "$@"
          '';
          orderup-server = pkgs.writeShellScriptBin "orderup-server" ''
            exec ${order-up-server}/bin/order-up-server "$@"
          '';
          orderup-verifier = pkgs.writeShellScriptBin "orderup-verifier" ''
            exec ${order-up-verifier}/bin/order-up-verifier "$@"
          '';
          orderup-autodeploy = pkgs.writeShellScriptBin "orderup-autodeploy" ''
            exec ${order-up-autodeploy}/bin/order-up-autodeploy "$@"
          '';
          orderup-gate = pkgs.writeShellScriptBin "orderup-gate" ''
            exec ${order-up-gate}/bin/order-up-gate "$@"
          '';
          builder-board = pkgs.writeShellScriptBin "builder-board" ''
            exec ${order-up-board}/bin/order-up-board "$@"
          '';
        };

      # Lightweight development shell used by `.order-up.toml` stages (`fmt`,
      # `clippy`, `test`) and local iteration. Contains no workspace packages so
      # editing source files never invalidates or rebuilds the shell.
      devShells.${system}.default = pkgs.mkShell {
        packages = with pkgs; [
          rustc
          cargo
          clippy
          rustfmt
          git
          gitleaks
          cargo-audit
          cargo-deny
          cargo-machete
          gawk
          ripgrep
          just
          jq
          nodejs_22
          duckdb
        ];
        DUCKDB_LIB_DIR = "${pkgs.duckdb.lib}/lib";
        DUCKDB_INCLUDE_DIR = "${pkgs.duckdb.dev}/include";
        shellHook = ''
          # sccache rejects CARGO_INCREMENTAL=1; disable incremental builds when
          # a rustc wrapper is active so sccache can cache compilations.
          if [ -n "''${RUSTC_WRAPPER:-}" ]; then
            export CARGO_INCREMENTAL=0
          fi
        '';
      };

      checks.${system} = {
        order-up-autodeploy = vmCheck ./tests/order-up-autodeploy-vm.nix { };
        order-up-board = vmCheck ./tests/order-up-board-vm.nix { };
        order-up-server = vmCheck ./tests/order-up-server-vm.nix { };
        order-up-parts = vmCheck ./tests/order-up-parts-vm.nix { };
        order-up-browser = vmCheck ./tests/order-up-browser-vm.nix { };
        order-up-fuzz = vmCheck ./tests/order-up-fuzz-vm.nix { };
        order-up-coder = vmCheck ./tests/order-up-coder-vm.nix { };
        order-up-coder-adapters = vmCheck ./tests/order-up-coder-adapters-vm.nix (extraProviders // { inherit daemon; });
        order-up-coder-providers = vmCheck ./tests/order-up-coder-providers-vm.nix providers;
        order-up-provider-registry = vmCheck ./tests/order-up-provider-registry-vm.nix (providers // { inherit daemon; });
        order-up-all-in-one = import ./tests/order-up-all-in-one-vm.nix {
          inherit pkgs;
          allInOneModule = self.nixosModules.allInOne;
        };
        order-up-stack-modes =
          let
            evalStack = modules: lib.nixosSystem {
              inherit system;
              modules = [
                {
                  fileSystems."/".device = "nodev";
                  fileSystems."/".fsType = "ext4";
                  boot.loader.grub.enable = false;
                  system.stateVersion = "26.05";
                  users.users.operator = { isNormalUser = true; group = "users"; };
                  services.order-up-cook.codex = pkgs.writeShellScriptBin "codex" "exit 1";
                  services.order-up-cook.claude = pkgs.writeShellScriptBin "claude" "exit 1";
                }
              ] ++ modules;
            };
            disabledSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                };
              }
            ];
            remoteSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  hostAlias = "work";
                  publicUrl = "https://order-up.work.example";
                  server.enable = true;
                  paseo.manage = true;
                  lific = {
                    mode = "remote";
                    url = "https://lific.example.test";
                  };
                };
              }
            ];
            badRemoteSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  lific.mode = "remote";
                };
              }
            ];
            allInOneSys = evalStack [
              self.nixosModules.allInOne
              {
                services.order-up.user = "operator";
                services.order-up.server.controller = true;
                services.order-up.server.configFile = "/home/operator/.config/order-up/config.json";
                services.order-up.autodeploy.enable = true;
              }
            ];
            defaultPolicySys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                };
              }
            ];
            tieredPolicySys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  defaults.coder = [ "codex" "claude" "openrouter" "maple" ];
                  reconOrder = [ "openrouter" "claude" ];
                  advisorOrder = [ "claude" "codex" ];
                  reconPolicy = {
                    enabled = true;
                    targets = [ "order-up" ];
                    kinds = [ "bug" "feature" ];
                  };
                  advisorPolicy = {
                    enabled = true;
                    maxCalls = 2;
                    checkpoints = [ "plan_lock" "repeated_error" ];
                    targets = [ "order-up" ];
                    kinds = [ "feature" ];
                  };
                  providers = {
                    codex = {
                      adapter = "codex";
                      package = pkgs.writeShellScriptBin "codex" "exit 1";
                      models = [ "gpt-6.2-sol" "gpt-6.2-astra" ];
                      reviewModel = "gpt-6.2-astra";
                      advisorModel = "gpt-6.2-astra";
                      recon = false;
                      review = true;
                      advisor = true;
                    };
                    claude = {
                      adapter = "claude";
                      package = pkgs.writeShellScriptBin "claude" "exit 1";
                      models = [ "claude-opus-5" "claude-sonnet-5" "claude-haiku-5" ];
                      reviewModel = "claude-opus-5";
                      reconModel = "claude-haiku-5";
                      advisorModel = "claude-opus-5";
                      recon = true;
                      review = true;
                      advisor = true;
                    };
                    openrouter = {
                      adapter = "opencode";
                      package = pkgs.writeShellScriptBin "opencode" "exit 1";
                      family = "google";
                      catalog = true;
                      models = [ "openrouter/google/gemini-2.5-pro" ];
                      reviewModel = "openrouter/google/gemini-2.5-pro";
                      reconModel = "openrouter/google/gemini-2.5-flash";
                      review = false;
                      recon = true;
                      advisor = false;
                    };
                    maple = {
                      adapter = "opencode";
                      package = pkgs.writeShellScriptBin "opencode" "exit 1";
                      enable = false;
                      label = "order up Maple";
                      family = "moonshotai";
                      models = [ "maple/kimi-k3-1-pro" "maple/glm-5-3" ];
                      reviewModel = "maple/kimi-k3-1-pro";
                      modelFamilies."maple/glm-5-3" = "zai";
                      localProxyPort = 842;
                      opencodeProvider = "maple";
                      opencodeProviderName = "Maple";
                      opencodePackage = "@opencode/ai/providers/openai-compatible";
                      opencodeBaseUrl = "http://127.0.0.1:842/v1";
                      opencodeModels = {
                        "kimi-k3-1-pro" = { name = "Kimi K3.1 Pro"; };
                        "glm-5-3" = { name = "GLM 5.3"; };
                      };
                    };
                  };
                  floors = [
                    {
                      targets = [ "keymeld" "coordinator" ];
                      second_opinion = true;
                      below_other_provider = "two-fresh-reviews";
                      preferredReviewers = [ "maple" ];
                    }
                  ];
                  reviewFanout = {
                    enabled = true;
                    minChangedFiles = 1;
                    lenses = [ "security" ];
                    lensProviders.security = [ "maple" ];
                  };
                };
              }
            ];
            badLoopbackPortSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.maple = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "maple/kimi-k3-1-pro" ];
                    reviewModel = "maple/kimi-k3-1-pro";
                    localProxyPort = 842;
                    opencodeBaseUrl = "http://127.0.0.1:9999/v1";
                  };
                };
              }
            ];
            badLoopbackMissingUrlSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.maple = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "maple/kimi-k3-1-pro" ];
                    reviewModel = "maple/kimi-k3-1-pro";
                    localProxyPort = 842;
                  };
                };
              }
            ];
            badLoopbackRemoteUrlSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.maple = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "maple/kimi-k3-1-pro" ];
                    reviewModel = "maple/kimi-k3-1-pro";
                    localProxyPort = 842;
                    opencodeBaseUrl = "https://example.com/v1";
                  };
                };
              }
            ];
            badLoopbackHttpsUrlSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.maple = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "maple/kimi-k3-1-pro" ];
                    reviewModel = "maple/kimi-k3-1-pro";
                    localProxyPort = 842;
                    opencodeBaseUrl = "https://127.0.0.1:842/v1";
                  };
                };
              }
            ];
            badLoopbackLocalhostUrlSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.maple = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "maple/kimi-k3-1-pro" ];
                    reviewModel = "maple/kimi-k3-1-pro";
                    localProxyPort = 842;
                    opencodeBaseUrl = "http://localhost:842/v1";
                  };
                };
              }
            ];
            badLoopbackNoPortSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.maple = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "maple/kimi-k3-1-pro" ];
                    reviewModel = "maple/kimi-k3-1-pro";
                    opencodeBaseUrl = "http://localhost:842/v1";
                  };
                };
              }
            ];
            badLoopbackShortIpSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.maple = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "maple/kimi-k3-1-pro" ];
                    reviewModel = "maple/kimi-k3-1-pro";
                    opencodeBaseUrl = "http://127.1:842/v1";
                  };
                };
              }
            ];
            badLoopbackDecIpSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.maple = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "maple/kimi-k3-1-pro" ];
                    reviewModel = "maple/kimi-k3-1-pro";
                    opencodeBaseUrl = "http://2130706433:842/v1";
                  };
                };
              }
            ];
            badLoopbackHexIpSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.maple = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "maple/kimi-k3-1-pro" ];
                    reviewModel = "maple/kimi-k3-1-pro";
                    opencodeBaseUrl = "http://0x7f000001:842/v1";
                  };
                };
              }
            ];
            badLoopbackIpv6Sys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.maple = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "maple/kimi-k3-1-pro" ];
                    reviewModel = "maple/kimi-k3-1-pro";
                    opencodeBaseUrl = "http://[::1]:842/v1";
                  };
                };
              }
            ];
            badLoopbackSubLocalhostSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.maple = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "maple/kimi-k3-1-pro" ];
                    reviewModel = "maple/kimi-k3-1-pro";
                    opencodeBaseUrl = "http://sub.localhost:842/v1";
                  };
                };
              }
            ];
            badRemoteHttpUrlSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.custom = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "custom/kimi-k3-1-pro" ];
                    reviewModel = "custom/kimi-k3-1-pro";
                    proxyHosts = [ "api.example.com" ];
                    opencodeBaseUrl = "http://api.example.com/v1";
                  };
                };
              }
            ];
            badRemotePortUrlSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.custom = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "custom/kimi-k3-1-pro" ];
                    reviewModel = "custom/kimi-k3-1-pro";
                    proxyHosts = [ "api.example.com" ];
                    opencodeBaseUrl = "https://api.example.com:8443/v1";
                  };
                };
              }
            ];
            goodRemoteBaseUrlSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.custom = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "custom/kimi-k3-1-pro" ];
                    reviewModel = "custom/kimi-k3-1-pro";
                    proxyHosts = [ "api.example.com" ];
                    opencodeBaseUrl = "https://api.example.com/v1";
                  };
                };
              }
            ];
            badLoopbackUnprivPortSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.maple = {
                    adapter = "opencode";
                    package = pkgs.writeShellScriptBin "opencode" "exit 1";
                    family = "moonshotai";
                    models = [ "maple/kimi-k3-1-pro" ];
                    reviewModel = "maple/kimi-k3-1-pro";
                    localProxyPort = 8420;
                    opencodeBaseUrl = "http://127.0.0.1:8420/v1";
                  };
                };
              }
            ];
            badLensProviderSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  reviewFanout = {
                    enabled = true;
                    lensProviders.security = [ "nonexistent" ];
                  };
                };
              }
            ];
            badReconModelSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  providers.claude = {
                    adapter = "claude";
                    package = pkgs.writeShellScriptBin "claude" "exit 1";
                    models = [ "claude-opus-5" ];
                    reviewModel = "claude-opus-5";
                    reconModel = "claude-haiku-5";
                  };
                };
              }
            ];
            badReconOrderSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  reconOrder = [ "nonexistent" ];
                };
              }
            ];
            badAdvisorCheckpointsSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  paseo.package = daemon;
                  advisorPolicy = {
                    enabled = true;
                    checkpoints = [ ];
                  };
                };
              }
            ];
            sampleManifestsDir = pkgs.writeTextDir "demo.toml" ''
              version = 2
              type = "custom"
            '';
            manifestsDirSys = evalStack [
              self.nixosModules.default
              {
                services.order-up = {
                  enable = true;
                  user = "operator";
                  verifier.manifestsDir = sampleManifestsDir;
                };
              }
            ];
            defaultVerifierPkg = lib.findFirst (p: (p.name or "") == "paseo-kitchen-verifier") null disabledSys.config.environment.systemPackages;
            manifestsVerifierPkg = lib.findFirst (p: (p.name or "") == "paseo-kitchen-verifier") null manifestsDirSys.config.environment.systemPackages;
            mcpPkg = lib.findFirst (p: (p.name or "") == "order-up-lific-mcp") null remoteSys.config.environment.systemPackages;
            failedAssertions = builtins.filter (a: !a.assertion) badRemoteSys.config.assertions;
            failedTieredAssertions = builtins.filter (a: !a.assertion) tieredPolicySys.config.assertions;
            failedBadReconModel = builtins.filter (a: !a.assertion) badReconModelSys.config.assertions;
            failedBadReconOrder = builtins.filter (a: !a.assertion) badReconOrderSys.config.assertions;
            failedBadAdvisorCheckpoints = builtins.filter (a: !a.assertion) badAdvisorCheckpointsSys.config.assertions;
            failedBadLoopbackPort = builtins.filter (a: !a.assertion) badLoopbackPortSys.config.assertions;
            failedBadLoopbackMissingUrl = builtins.filter (a: !a.assertion) badLoopbackMissingUrlSys.config.assertions;
            failedBadLoopbackRemoteUrl = builtins.filter (a: !a.assertion) badLoopbackRemoteUrlSys.config.assertions;
            failedBadLoopbackHttpsUrl = builtins.filter (a: !a.assertion) badLoopbackHttpsUrlSys.config.assertions;
            failedBadLoopbackLocalhostUrl = builtins.filter (a: !a.assertion) badLoopbackLocalhostUrlSys.config.assertions;
            failedBadLoopbackNoPort = builtins.filter (a: !a.assertion) badLoopbackNoPortSys.config.assertions;
            failedBadLoopbackShortIp = builtins.filter (a: !a.assertion) badLoopbackShortIpSys.config.assertions;
            failedBadLoopbackDecIp = builtins.filter (a: !a.assertion) badLoopbackDecIpSys.config.assertions;
            failedBadLoopbackHexIp = builtins.filter (a: !a.assertion) badLoopbackHexIpSys.config.assertions;
            failedBadLoopbackIpv6 = builtins.filter (a: !a.assertion) badLoopbackIpv6Sys.config.assertions;
            failedBadLoopbackSubLocalhost = builtins.filter (a: !a.assertion) badLoopbackSubLocalhostSys.config.assertions;
            failedBadRemoteHttpUrl = builtins.filter (a: !a.assertion) badRemoteHttpUrlSys.config.assertions;
            failedBadRemotePortUrl = builtins.filter (a: !a.assertion) badRemotePortUrlSys.config.assertions;
            failedGoodRemoteBaseUrl = builtins.filter (a: !a.assertion) goodRemoteBaseUrlSys.config.assertions;
            failedBadLensProvider = builtins.filter (a: !a.assertion) badLensProviderSys.config.assertions;
          in
          assert !(disabledSys.config.systemd.services ? lific);
          assert !(disabledSys.config.systemd.services ? paseo);
          assert !(remoteSys.config.systemd.services ? lific);
          assert remoteSys.config.systemd.services ? paseo;
          assert remoteSys.config.systemd.services.paseo.environment.ORDER_UP_LIFIC_URL == "https://lific.example.test";
          assert remoteSys.config.systemd.services.paseo.environment.ORDER_UP_HOST_ALIAS == "work";
          assert remoteSys.config.systemd.services.paseo.environment.ORDER_UP_URL == "https://order-up.work.example/";
          assert remoteSys.config.systemd.services.paseo.environment.ORDER_UP_BOARD_URL == "https://order-up.work.example/builder/";
          assert lib.hasInfix "--host-alias" remoteSys.config.systemd.user.services.order-up-server.serviceConfig.ExecStart;
          assert lib.hasInfix "--public-url" remoteSys.config.systemd.user.services.order-up-server.serviceConfig.ExecStart;
          assert mcpPkg != null;
          assert defaultVerifierPkg != null;
          assert manifestsVerifierPkg != null;
          assert disabledSys.config.services.order-up.verifier.manifestsDir == null;
          assert manifestsDirSys.config.services.order-up.verifier.manifestsDir == sampleManifestsDir;
          assert manifestsVerifierPkg.drvPath != defaultVerifierPkg.drvPath;
          assert lib.hasInfix
            (builtins.unsafeDiscardStringContext "${sampleManifestsDir}")
            (builtins.unsafeDiscardStringContext manifestsVerifierPkg.drvAttrs.buildCommand);
          assert !(lib.hasInfix
            (builtins.unsafeDiscardStringContext "${sampleManifestsDir}")
            (builtins.unsafeDiscardStringContext defaultVerifierPkg.drvAttrs.buildCommand));
          assert builtins.length failedAssertions >= 1;
          assert builtins.length failedTieredAssertions == 0;
          assert builtins.length failedBadReconModel >= 1;
          assert builtins.length failedBadReconOrder >= 1;
          assert builtins.length failedBadAdvisorCheckpoints >= 1;
          assert builtins.length failedBadLoopbackPort >= 1;
          assert builtins.length failedBadLoopbackMissingUrl >= 1;
          assert builtins.length failedBadLoopbackRemoteUrl >= 1;
          assert builtins.length failedBadLoopbackHttpsUrl >= 1;
          assert builtins.length failedBadLoopbackLocalhostUrl >= 1;
          assert builtins.length failedBadLoopbackNoPort >= 1;
          assert builtins.length failedBadLoopbackShortIp >= 1;
          assert builtins.length failedBadLoopbackDecIp >= 1;
          assert builtins.length failedBadLoopbackHexIp >= 1;
          assert builtins.length failedBadLoopbackIpv6 >= 1;
          assert builtins.length failedBadLoopbackSubLocalhost >= 1;
          assert builtins.length failedBadRemoteHttpUrl >= 1;
          assert builtins.length failedBadRemotePortUrl >= 1;
          assert builtins.length failedGoodRemoteBaseUrl == 0;
          assert !(builtins.tryEval badLoopbackUnprivPortSys.config.services.order-up.providers.maple.localProxyPort).success;
          assert builtins.length failedBadLensProvider >= 1;
          assert lib.hasInfix "tcp dport 842 meta skuid \"order-up-cook\" accept" tieredPolicySys.config.networking.nftables.tables.order-up-cook.content;
          assert lib.hasInfix "tcp dport 842 reject" tieredPolicySys.config.networking.nftables.tables.order-up-cook.content;
          assert lib.all (arg: lib.hasInfix arg allInOneSys.config.systemd.user.services.order-up-server.serviceConfig.ExecStart)
            [ "--read-write" "--controller" "--config" "/home/operator/.config/order-up/config.json" ];
          assert allInOneSys.config.systemd.services ? lific;
          assert allInOneSys.config.systemd.services ? paseo;
          assert allInOneSys.config.systemd.user.services ? order-up-server;
          assert allInOneSys.config.systemd.user.services ? order-up-board;
          assert allInOneSys.config.systemd.user.services ? order-up-autodeploy;
          assert allInOneSys.config.systemd.user.services.order-up-autodeploy.restartIfChanged == false;
          assert allInOneSys.config.systemd.user.services.order-up-autodeploy.stopIfChanged == false;
          pkgs.runCommand "order-up-stack-modes-check" {
            nativeBuildInputs = [ pkgs.python3 ];
            defaultAgentsToml = defaultPolicySys.config.environment.etc."paseo-kitchen/agents.toml".source;
            tieredAgentsToml = tieredPolicySys.config.environment.etc."paseo-kitchen/agents.toml".source;
          } ''
            grep -q 'https://lific.example.test' ${mcpPkg}/bin/order-up-lific-mcp
            python3 - <<'PY'
            import os
            import tomllib

            with open(os.environ["defaultAgentsToml"], "rb") as fh:
                default_cfg = tomllib.load(fh)
            assert default_cfg["version"] == 1, default_cfg
            assert "recon_policy" not in default_cfg, default_cfg
            assert "advisor_policy" not in default_cfg, default_cfg
            assert "recon" not in default_cfg["defaults"], default_cfg["defaults"]
            assert "advisor" not in default_cfg["defaults"], default_cfg["defaults"]
            for p in default_cfg["providers"].values():
                for key in ("recon_model", "advisor_model", "review", "recon", "advisor"):
                    assert key not in p, (key, p)

            with open(os.environ["tieredAgentsToml"], "rb") as fh:
                tiered = tomllib.load(fh)
            assert tiered["version"] == 2, tiered
            assert tiered["defaults"]["recon"] == ["kitchen-openrouter", "kitchen-claude"], tiered["defaults"]
            assert tiered["defaults"]["advisor"] == ["kitchen-claude", "kitchen-codex"], tiered["defaults"]
            assert tiered["recon_policy"] == {
                "enabled": True,
                "targets": ["order-up"],
                "kinds": ["bug", "feature"],
            }, tiered["recon_policy"]
            assert tiered["advisor_policy"] == {
                "enabled": True,
                "max_calls": 2,
                "checkpoints": ["plan_lock", "repeated_error"],
                "targets": ["order-up"],
                "kinds": ["feature"],
            }, tiered["advisor_policy"]
            assert tiered["providers"]["kitchen-claude"]["recon_model"] == "claude-haiku-5"
            assert tiered["providers"]["kitchen-claude"]["advisor_model"] == "claude-opus-5"
            assert tiered["providers"]["kitchen-claude"]["recon"] is True
            assert tiered["providers"]["kitchen-codex"]["recon"] is False
            assert "recon_model" not in tiered["providers"]["kitchen-codex"]
            assert tiered["providers"]["kitchen-openrouter"]["recon_model"] == "openrouter/google/gemini-2.5-flash"
            assert tiered["providers"]["kitchen-openrouter"]["review"] is False
            assert tiered["providers"]["kitchen-openrouter"]["advisor"] is False
            assert tiered["providers"]["kitchen-maple"]["adapter"] == "opencode"
            assert tiered["providers"]["kitchen-maple"]["model_families"]["maple/glm-5-3"] == "zai"
            assert "kitchen-maple" not in tiered["enrolled"]
            assert tiered["floors"] == [{
                "targets": ["keymeld", "coordinator"],
                "second_opinion": True,
                "below_other_provider": "two-fresh-reviews",
                "preferred_reviewers": ["kitchen-maple"],
            }], tiered["floors"]
            assert tiered["review_fanout"] == {
                "enabled": True,
                "min_changed_files": 1,
                "max_specialists": 3,
                "lenses": ["security"],
                "targets": [],
                "wait_timeout": "8m",
                "lens_providers": {"security": ["kitchen-maple"]},
            }, tiered["review_fanout"]
            PY
            touch $out
          '';
        plugin = suite "plugin" [ pkgs.nodejs_22 pkgs.gitMinimal pkgs.jq pkgs.gnugrep ] ''
          ln -s ${pluginModules}/node_modules plugin/node_modules
          plugin/node_modules/.bin/tsc -p plugin/tsconfig.json --noEmit
          node --experimental-strip-types --test plugin/tests/*.test.mjs
        '';
        agent-tools =
          let
            evalWith = cfg: lib.nixosSystem {
              inherit system;
              modules = [
                self.nixosModules.default
                {
                  fileSystems."/".device = "nodev";
                  fileSystems."/".fsType = "ext4";
                  boot.loader.grub.enable = false;
                  system.stateVersion = "26.05";
                }
                cfg
              ];
            };
            sys = evalWith {
              services.order-up = {
                enable = true;
                user = "operator";
                paseo.package = daemon;
              };
            };
            legacyOrderupSys = evalWith {
              services.orderup = {
                enable = true;
                user = "operator";
                paseo.package = daemon;
              };
            };
            toolNames = [ "lab-job" "lab-job-wait" "paseo-handoff" "paseo-job-guard" "order-up-git" "order-up-pr" "order-up-tests" "order-up-doc-check" "order-up-audit-scan" "order-up-worktree" ];
            installed = builtins.filter (p: builtins.elem (p.name or "") toolNames) sys.config.environment.systemPackages;
            guardBin = "${sys.config.services.order-up.agentTools.jobGuardPackage}/bin/paseo-job-guard";
            gitHooksDir = "${sys.config.services.order-up.agentTools.gitHooks.package}";
            orderUpGitBin = "${builtins.head (builtins.filter (p: (p.name or "") == "order-up-git") installed)}/bin/order-up-git";
            orderUpPrBin = "${builtins.head (builtins.filter (p: (p.name or "") == "order-up-pr") installed)}/bin/order-up-pr";
            orderUpTestsBin = "${builtins.head (builtins.filter (p: (p.name or "") == "order-up-tests") installed)}/bin/order-up-tests";
            orderUpDocCheckBin = "${builtins.head (builtins.filter (p: (p.name or "") == "order-up-doc-check") installed)}/bin/order-up-doc-check";
            orderUpAuditScanBin = "${builtins.head (builtins.filter (p: (p.name or "") == "order-up-audit-scan") installed)}/bin/order-up-audit-scan";
            orderUpWorktreeBin = "${builtins.head (builtins.filter (p: (p.name or "") == "order-up-worktree") installed)}/bin/order-up-worktree";
          in
          assert builtins.length installed == builtins.length toolNames;
          assert sys.config.systemd.services ? order-up-paseo-prompt;
          assert legacyOrderupSys.config.services.order-up.enable;
          assert legacyOrderupSys.config.services.order-up.user == "operator";
          assert legacyOrderupSys.config.systemd.services ? order-up-paseo-prompt;
          assert sys.config.environment.sessionVariables.CLAUDE_CODE_AUTO_COMPACT_WINDOW == "200000";
          assert sys.config.environment.sessionVariables.ENABLE_TOOL_SEARCH == "true";
          assert sys.config.environment.sessionVariables.ENABLE_PROMPT_CACHING_1H == "1";
          assert sys.config.environment.sessionVariables.CLAUDE_CODE_SUBAGENT_PROMPT_CACHE_TTL == "5m";
          assert sys.config.environment.sessionVariables.CLAUDE_CODE_SUBAGENT_MODEL == "sonnet";
          assert sys.config.environment.sessionVariables.CLAUDE_CODE_SUBAGENT_EFFORT == "medium";
          assert sys.config.environment.sessionVariables.MAX_MCP_OUTPUT_TOKENS == "8000";
          assert sys.config.environment.sessionVariables.CLAUDE_CODE_FILE_READ_MAX_OUTPUT_TOKENS == "16000";
          assert lib.hasInfix "tool_output_token_limit = 6000" sys.config.environment.etc."codex/config.toml".text;
          assert lib.hasInfix "model_auto_compact_token_limit = 200000" sys.config.environment.etc."codex/config.toml".text;
          assert lib.hasInfix "sleep_tool = false" sys.config.environment.etc."codex/config.toml".text;
          assert lib.hasInfix "[[hooks.PreToolUse]]" sys.config.environment.etc."codex/config.toml".text;
          assert sys.config.systemd.services ? order-up-antigravity-hooks;
          assert sys.config.environment.etc ? "gitconfig";
          pkgs.runCommand "order-up-agent-tools-check" {
            nativeBuildInputs = [ pkgs.python3 pkgs.gitMinimal ];
            inherit guardBin gitHooksDir orderUpGitBin orderUpPrBin orderUpTestsBin orderUpDocCheckBin orderUpAuditScanBin orderUpWorktreeBin;
            gitConfig = sys.config.environment.etc."gitconfig".source;
            claudeSettings = sys.config.environment.etc."claude-code/managed-settings.json".source;
            agHooks = sys.config.environment.etc."lab-agents/antigravity-hooks.json".source;
            codexConfig = sys.config.environment.etc."codex/config.toml".source;
          } ''
            python3 - <<'PY'
            import json
            import os
            import subprocess
            import tomllib
            from pathlib import Path

            guard = os.environ["guardBin"]
            claude_cfg = json.loads(Path(os.environ["claudeSettings"]).read_text())
            assert claude_cfg["autoCompactWindow"] == 200000
            assert claude_cfg["bashOutputMaxChars"] == 12000
            assert claude_cfg["promptCacheTtl"] == "1h"
            assert claude_cfg["subagentPromptCacheTtl"] == "5m"
            assert claude_cfg["disableClaudeAiConnectors"] is True
            assert claude_cfg["env"]["ENABLE_TOOL_SEARCH"] == "true"
            assert claude_cfg["env"]["ENABLE_PROMPT_CACHING_1H"] == "1"
            assert claude_cfg["env"]["CLAUDE_CODE_SUBAGENT_PROMPT_CACHE_TTL"] == "5m"
            assert claude_cfg["env"]["CLAUDE_CODE_SUBAGENT_MODEL"] == "sonnet"
            assert claude_cfg["env"]["CLAUDE_CODE_SUBAGENT_EFFORT"] == "medium"
            assert claude_cfg["env"]["MAX_MCP_OUTPUT_TOKENS"] == "8000"
            assert claude_cfg["env"]["CLAUDE_CODE_FILE_READ_MAX_OUTPUT_TOKENS"] == "16000"
            assert claude_cfg["hooks"]["PreToolUse"][0]["matcher"] == "Bash|Monitor|Read"
            ag_cfg = json.loads(Path(os.environ["agHooks"]).read_text())
            assert ag_cfg["paseo-job-guard"]["PreToolUse"][0]["matcher"] == "run_command|schedule"
            with open(os.environ["codexConfig"], "rb") as fh:
                codex_cfg = tomllib.load(fh)
            assert codex_cfg["tool_output_token_limit"] == 6000
            assert codex_cfg["model_auto_compact_token_limit"] == 200000
            assert codex_cfg["features"]["sleep_tool"] is False
            assert codex_cfg["hooks"]["PreToolUse"][0]["matcher"] == "Bash"
            assert codex_cfg["hooks"]["PreToolUse"][0]["hooks"][0]["command"] == guard

            def run(payload):
                return subprocess.run([guard], input=json.dumps(payload), text=True, capture_output=True)

            # Claude/Codex shell payloads (Bash, exec_command, shell)
            for tool, key in [("Bash", "command"), ("exec_command", "cmd"), ("shell", "command")]:
                for blocked_cmd in [
                    "sleep 60 && systemctl --user status lab-job-gate",
                    "sleep 60s && lab-gate --queue",
                    "sleep 5m && lab-gate --queue",
                ]:
                    res = run({"tool_name": tool, "tool_input": {key: blocked_cmd}})
                    assert res.returncode == 2, (tool, blocked_cmd, res.returncode, res.stderr)
                res = run({"tool_name": tool, "tool_input": {key: "lab-job gate -- nix build .#foo"}})
                assert res.returncode == 0, (tool, res.returncode, res.stderr)

            # Claude Monitor watching lab-job/lab-gate/user systemd units is blocked; unrelated Monitor commands are allowed.
            for mon_blocked in [
                "journalctl --user -f -n 0 -u lab-job-gate",
                "while :; do systemctl --user is-active order-up-full.service; sleep 10; done",
                "lab-gate --queue",
            ]:
                res = run({"tool_name": "Monitor", "tool_input": {"command": mon_blocked}})
                assert res.returncode == 2, (mon_blocked, res.returncode, res.stderr)
            res = run({"tool_name": "Monitor", "tool_input": {"command": "tail -f /tmp/app.log"}})
            assert res.returncode == 0, (res.returncode, res.stderr)

            # Claude main-thread image Read is blocked; subagent (agent_id set) and non-image Read are allowed.
            for img in ["/tmp/shot.png", "/tmp/HERO.JPG", "/tmp/frame.webp"]:
                res = run({"tool_name": "Read", "tool_input": {"file_path": img}})
                assert res.returncode == 2, (img, res.returncode, res.stderr)
            res = run({"tool_name": "Read", "agent_id": "", "tool_input": {"file_path": "/tmp/shot.png"}})
            assert res.returncode == 2, (res.returncode, res.stderr)
            res = run({"tool_name": "Read", "agent_id": "sub-123", "tool_input": {"file_path": "/tmp/shot.png"}})
            assert res.returncode == 0, (res.returncode, res.stderr)
            res = run({"tool_name": "Read", "tool_input": {"file_path": "/tmp/notes.md"}})
            assert res.returncode == 0, (res.returncode, res.stderr)

            # Antigravity run_command & schedule polling (one-shot DurationSeconds blocked; recurring CronExpression allowed)
            res = run({"toolCall": {"name": "schedule", "args": {"DurationSeconds": 480, "Prompt": "Check lab-job-gate status"}}})
            assert res.returncode == 0 and json.loads(res.stdout)["decision"] == "deny", (res.returncode, res.stdout)
            res = run({"toolCall": {"name": "schedule", "args": {"CronExpression": "0 * * * *", "Prompt": "Check lab-gate health"}}})
            assert res.returncode == 0 and json.loads(res.stdout) == {"decision": "allow"}, (res.returncode, res.stdout)
            res = run({"toolCall": {"name": "schedule", "args": {"DurationSeconds": 480, "Prompt": "Daily summary reminder"}}})
            assert res.returncode == 0 and json.loads(res.stdout) == {"decision": "allow"}, (res.returncode, res.stdout)
            for ag_blocked in ["nix build .#foo", "sleep 60 && systemctl --user status lab-job-gate", "sleep 5m && lab-gate --queue"]:
                res = run({"toolCall": {"name": "run_command", "args": {"CommandLine": ag_blocked}}})
                assert res.returncode == 0 and json.loads(res.stdout)["decision"] == "deny", (ag_blocked, res.returncode, res.stdout)
            res = run({"toolCall": {"name": "run_command", "args": {"CommandLine": "lab-job-wait gate"}}})
            assert res.returncode == 0 and json.loads(res.stdout) == {"decision": "allow"}, (res.returncode, res.stdout)
            res = run({"toolCall": {"name": "read_file", "args": {"Path": "/tmp/shot.png"}}})
            assert res.returncode == 0 and json.loads(res.stdout) == {"decision": "allow"}, (res.returncode, res.stdout)

            # Git commit-msg & pre-push hooks
            import tempfile
            hooks = Path(os.environ["gitHooksDir"])
            git_cfg_text = Path(os.environ["gitConfig"]).read_text()
            assert f'hooksPath = "{hooks}"' in git_cfg_text, git_cfg_text
            commit_msg_hook = str(hooks / "commit-msg")
            pre_push_hook = str(hooks / "pre-push")
            force_env = {**os.environ, "ORDER_UP_FORCE_GIT_HOOKS": "1"}
            with tempfile.TemporaryDirectory() as td:
                def run_msg(msg, env=force_env):
                    mf = Path(td) / "COMMIT_EDITMSG"
                    mf.write_text(msg)
                    return subprocess.run([commit_msg_hook, str(mf)], env=env, text=True, capture_output=True)

                for ok_msg in [
                    "feat(api): add compact status endpoint\n",
                    "builder: tune defaults\n",
                    "Merge tag 'v1.2.3' into main\n",
                    "fixup! feat(api): add compact status endpoint\n",
                    "# comment\nfix: handle empty input\n",
                ]:
                    r = run_msg(ok_msg)
                    assert r.returncode == 0, (ok_msg, r.returncode, r.stderr)

                for bad_msg in [
                    "Update stuff\n",
                    "feat: ok subject\n\nCo-Authored-By: Claude <noreply@anthropic.com>\n",
                    "fix: ok subject\n\nGenerated with Claude Code\n",
                ]:
                    r = run_msg(bad_msg)
                    assert r.returncode == 1, (bad_msg, r.returncode, r.stderr)

                # Scratch repo without origin remote skips enforcement by default
                r = subprocess.run([commit_msg_hook, str(Path(td) / "COMMIT_EDITMSG")], cwd=td, text=True, capture_output=True)
                assert r.returncode == 0, (r.returncode, r.stderr)

                # pre-push blocks main/master and allows feature branches
                for ref in ["refs/heads/main", "refs/heads/master"]:
                    r = subprocess.run([pre_push_hook, "origin", "url"], input=f"refs/heads/x 1111 {ref} 2222\n", env=force_env, text=True, capture_output=True)
                    assert r.returncode == 1, (ref, r.returncode, r.stderr)
                r = subprocess.run([pre_push_hook, "origin", "url"], input="refs/heads/feat/x 1111 refs/heads/feat/x 0000\n", env=force_env, text=True, capture_output=True)
                assert r.returncode == 0, (r.returncode, r.stderr)

                # pre-push land-queue guard + order-up-pr queue CLI against a mock loopback server
                import threading
                from http.server import BaseHTTPRequestHandler, HTTPServer
                from urllib.parse import parse_qs, urlparse

                queue_state = []
                rpc_calls = []
                class MockLandHandler(BaseHTTPRequestHandler):
                    def log_message(self, format, *args):
                        pass
                    def do_GET(self):
                        u = urlparse(self.path)
                        qs = parse_qs(u.query)
                        if u.path == "/api/v1/land-queue":
                            repo_f = (qs.get("repo") or [None])[0]
                            branch_f = (qs.get("branch") or [None])[0]
                            pr_f = (qs.get("pr") or [None])[0]
                            active_only = (qs.get("active_only") or ["false"])[0] == "true"
                            out = []
                            for e in queue_state:
                                if repo_f and e["repository"].lower() != repo_f.lower():
                                    continue
                                if branch_f and e["branch"] != branch_f:
                                    continue
                                if pr_f and str(e["pr_number"]) != pr_f:
                                    continue
                                if active_only and e["state"] not in ("queued", "rebasing", "verifying", "waiting_checks", "merging", "blocked"):
                                    continue
                                out.append(e)
                            body = json.dumps({
                                "active_count": len(out),
                                "entries": out,
                                "speculative_lanes": [
                                    {
                                        "lane_index": 0,
                                        "state": "verifying",
                                        "repository": e["repository"],
                                        "pr_number": e["pr_number"],
                                        "speculative_tree": "abcdef1234567890abcdef1234567890abcdef12",
                                    }
                                    for e in out if e["state"] != "blocked"
                                ],
                            }).encode()
                            self.send_response(200)
                            self.send_header("content-type", "application/json")
                            self.end_headers()
                            self.wfile.write(body)
                            return
                        if u.path == "/api/v1/verification-receipts":
                            body = json.dumps({
                                "count": 1,
                                "receipts": [
                                    {
                                        "id": 9,
                                        "target_id": "order-up",
                                        "repository": "example/order-up",
                                        "pr_number": 77,
                                        "base_sha": "1111111111111111111111111111111111111111",
                                        "commit_sha": "deadbeef1234567890abcdef1234567890abcdef",
                                        "tree_sha": "abcdef1234567890abcdef1234567890abcdef12",
                                        "tier": "pr",
                                        "source": "pr_verify",
                                        "passed_stages": ["fmt", "test"],
                                        "verified_at": "2026-12-14T04:00:00Z",
                                    }
                                ],
                                "in_flight": [],
                            }).encode()
                            self.send_response(200)
                            self.send_header("content-type", "application/json")
                            self.end_headers()
                            self.wfile.write(body)
                            return
                        self.send_response(404)
                        self.end_headers()
                    def do_POST(self):
                        ln = int(self.headers.get("content-length", "0"))
                        data = json.loads(self.rfile.read(ln).decode())
                        if self.path == "/api/v1/rpc" and self.headers.get("x-order-up-local") == "1":
                            rpc_calls.append(data)
                            act = data.get("action")
                            if act == "land_queue_add":
                                after_pr = data.get("after_pr")
                                entry = {
                                    "id": len(queue_state) + 1,
                                    "repository": data["repository"],
                                    "pr_number": data["pr_number"],
                                    "branch": "feat/child-branch" if after_pr is not None else "feat/queued-branch",
                                    "base_branch": "feat/queued-branch" if after_pr is not None else "main",
                                    "queued_head": "deadbeef12345678",
                                    "rebased_head": None,
                                    "state": "blocked" if after_pr is not None else "queued",
                                    "reason": f"waiting on parent PR #{after_pr}" if after_pr is not None else "",
                                    "failing_checks": [],
                                    "depends_on_pr": after_pr,
                                    "stack_base": "0123456789abcdef" if after_pr is not None else None,
                                }
                                queue_state.append(entry)
                                resp = {"status": "queued", "entry": entry, "message": f"Queued PR #{entry['pr_number']}"}
                            elif act == "land_queue_remove":
                                removed = None
                                for e in queue_state:
                                    if e["repository"] == data["repository"] and e["pr_number"] == data["pr_number"]:
                                        e["state"] = "cancelled"
                                        removed = e
                                resp = {"cancelled": removed is not None, "entry": removed, "message": "Removed"}
                            elif act == "pr_verify":
                                resp = {
                                    "status": "started",
                                    "job_id": "job-77",
                                    "repository": data["repository"],
                                    "pr_number": data["pr_number"],
                                    "head": "deadbeef12345678",
                                    "message": f"Verification started for {data['repository']}#{data['pr_number']} (deadbeef)",
                                }
                            else:
                                self.send_response(400)
                                self.end_headers()
                                return
                            body = json.dumps(resp).encode()
                            self.send_response(200)
                            self.send_header("content-type", "application/json")
                            self.end_headers()
                            self.wfile.write(body)
                            return
                        self.send_response(403)
                        self.end_headers()

                srv = HTTPServer(("127.0.0.1", 0), MockLandHandler)
                port = srv.server_address[1]
                th = threading.Thread(target=srv.serve_forever, daemon=True)
                th.start()
                try:
                    mock_env = {**force_env, "ORDER_UP_SERVER_API": f"http://127.0.0.1:{port}"}
                    # Help mentions --after
                    r_help = subprocess.run([os.environ["orderUpPrBin"], "--help"], env=mock_env, text=True, capture_output=True)
                    assert r_help.returncode == 2 and "--after" in r_help.stderr, (r_help.returncode, r_help.stderr)

                    # Queue PR #77 via order-up-pr queue add
                    r_add = subprocess.run([os.environ["orderUpPrBin"], "queue", "add", "77", "--repo", "example/order-up", "--json"], env=mock_env, text=True, capture_output=True, check=True)
                    assert json.loads(r_add.stdout)["status"] == "queued", r_add.stdout
                    assert "after_pr" not in rpc_calls[-1], rpc_calls[-1]
                    r_show = subprocess.run([os.environ["orderUpPrBin"], "queue", "show", "77", "--repo", "example/order-up"], env=mock_env, text=True, capture_output=True, check=True)
                    assert "[queued] example/order-up#77" in r_show.stdout and "failure card:" not in r_show.stdout, r_show.stdout
                    r_list = subprocess.run([os.environ["orderUpPrBin"], "queue", "list", "--repo", "example/order-up", "--json"], env=mock_env, text=True, capture_output=True, check=True)
                    assert len(json.loads(r_list.stdout)["entries"]) == 1, r_list.stdout
                    r_list_txt = subprocess.run([os.environ["orderUpPrBin"], "queue", "list", "--repo", "example/order-up"], env=mock_env, text=True, capture_output=True, check=True)
                    assert "speculative lanes:" in r_list_txt.stdout and "lane #0 [verifying] example/order-up#77 tree=abcdef12" in r_list_txt.stdout, r_list_txt.stdout

                    # Queue stacked child PR #78 with --after 77 and verify RPC payload + blocked rendering
                    r_add_child = subprocess.run([os.environ["orderUpPrBin"], "queue", "add", "78", "--repo", "example/order-up", "--after", "77", "--json"], env=mock_env, text=True, capture_output=True, check=True)
                    assert json.loads(r_add_child.stdout)["entry"]["depends_on_pr"] == 77, r_add_child.stdout
                    assert rpc_calls[-1] == {"action": "land_queue_add", "repository": "example/order-up", "pr_number": 78, "after_pr": 77} and type(rpc_calls[-1]["after_pr"]) is int, rpc_calls[-1]
                    r_show_child = subprocess.run([os.environ["orderUpPrBin"], "queue", "show", "78", "--repo", "example/order-up"], env=mock_env, text=True, capture_output=True, check=True)
                    for expected in [
                        "[blocked] example/order-up#78 feat/child-branch -> feat/queued-branch (after #77)",
                        "head: queued=deadbeef stack_base=01234567",
                        "blocked on: PR #77",
                        "reason: waiting on parent PR #77",
                    ]:
                        assert expected in r_show_child.stdout, (expected, r_show_child.stdout)
                    r_list_stack = subprocess.run([os.environ["orderUpPrBin"], "queue", "list", "--repo", "example/order-up"], env=mock_env, text=True, capture_output=True, check=True)
                    assert "[blocked] example/order-up#78 feat/child-branch -> feat/queued-branch (after #77)" in r_list_stack.stdout, r_list_stack.stdout

                    # Invalid --after values and --after on non-add ops fail fast without calling RPC
                    rpc_count_before = len(rpc_calls)
                    for bad_after in ["0", "-5", "abc", "", "07"]:
                        r_bad = subprocess.run([os.environ["orderUpPrBin"], "queue", "add", "79", "--repo", "example/order-up", "--after", bad_after], env=mock_env, text=True, capture_output=True)
                        assert r_bad.returncode == 2 and "--after" in r_bad.stderr, (bad_after, r_bad.returncode, r_bad.stderr)
                    r_bad_eq = subprocess.run([os.environ["orderUpPrBin"], "queue", "add", "79", "--repo", "example/order-up", "--after=nope"], env=mock_env, text=True, capture_output=True)
                    assert r_bad_eq.returncode == 2 and "--after" in r_bad_eq.stderr, (r_bad_eq.returncode, r_bad_eq.stderr)
                    r_bad_op = subprocess.run([os.environ["orderUpPrBin"], "queue", "show", "77", "--repo", "example/order-up", "--after", "76"], env=mock_env, text=True, capture_output=True)
                    assert r_bad_op.returncode == 2, (r_bad_op.returncode, r_bad_op.stderr)
                    assert len(rpc_calls) == rpc_count_before, "invalid --after must not call RPC"

                    # Dequeued entry with failure_card renders full failure card in queue show
                    queue_state.append({
                        "id": 99,
                        "repository": "example/order-up",
                        "pr_number": 88,
                        "branch": "feat/broken",
                        "base_branch": "main",
                        "queued_head": "1111222233334444",
                        "rebased_head": "5555666677778888",
                        "state": "dequeued",
                        "reason": "verification failed in stage 'test'",
                        "failing_checks": ["ci/test"],
                        "depends_on_pr": None,
                        "failure_card": {
                            "kind": "verification_failed",
                            "stage": "test",
                            "summary": "stage 'test' failed (exit 1)",
                            "failed_tests": ["api::test_health", "db::test_pool"],
                            "tail": "test api::test_health ... FAILED\nassertion failed\n",
                            "base": "aaaa1111",
                            "head": "55556666",
                            "log_path": "/var/lib/order-up/logs/test.log",
                            "retry_command": "lab-gate --project example/order-up --isolated -- cargo test",
                            "requeue_command": "order-up-pr queue add 88 --repo example/order-up",
                            "notes": "retried 1 known-flaky failure before dequeuing",
                            "retries": 1,
                        },
                    })
                    r_show_card = subprocess.run([os.environ["orderUpPrBin"], "queue", "show", "88", "--repo", "example/order-up"], env=mock_env, text=True, capture_output=True, check=True)
                    for expected in [
                        "[dequeued] example/order-up#88 feat/broken -> main",
                        "head: queued=11112222 rebased=55556666",
                        "reason: verification failed in stage 'test'",
                        "failing checks: ci/test",
                        "failure card:",
                        "  kind: verification_failed",
                        "  stage: test",
                        "  summary: stage 'test' failed (exit 1)",
                        "  failed tests: api::test_health, db::test_pool",
                        "  retries: 1",
                        "  base: aaaa1111 head: 55556666",
                        "  log: /var/lib/order-up/logs/test.log",
                        "  retry: lab-gate --project example/order-up --isolated -- cargo test",
                        "  requeue: order-up-pr queue add 88 --repo example/order-up",
                        "  notes: retried 1 known-flaky failure before dequeuing",
                        "  tail:",
                        "    test api::test_health ... FAILED",
                        "    assertion failed",
                    ]:
                        assert expected in r_show_card.stdout, (expected, r_show_card.stdout)

                    # pre-push refuses pushes to the actively queued branch (HTTPS and SSH URLs)
                    for remote_url in ["https://github.com/example/order-up.git", "git@github.com:example/order-up.git"]:
                        r_blk = subprocess.run([pre_push_hook, "origin", remote_url], input="refs/heads/feat/queued-branch 1111 refs/heads/feat/queued-branch 2222\n", env=mock_env, text=True, capture_output=True)
                        assert r_blk.returncode == 1 and "actively queued for landing" in r_blk.stderr, (remote_url, r_blk.returncode, r_blk.stderr)
                    # Override allows push
                    r_ovr = subprocess.run([pre_push_hook, "origin", "https://github.com/example/order-up.git"], input="refs/heads/feat/queued-branch 1111 refs/heads/feat/queued-branch 2222\n", env={**mock_env, "ORDER_UP_FORCE_PUSH_QUEUED": "1"}, text=True, capture_output=True)
                    assert r_ovr.returncode == 0, (r_ovr.returncode, r_ovr.stderr)
                    # Unqueued branch is allowed
                    r_ok = subprocess.run([pre_push_hook, "origin", "https://github.com/example/order-up.git"], input="refs/heads/feat/other 1111 refs/heads/feat/other 2222\n", env=mock_env, text=True, capture_output=True)
                    assert r_ok.returncode == 0, (r_ok.returncode, r_ok.stderr)

                    # Cancel removes PR #77 so pre-push allows the branch again
                    r_can = subprocess.run([os.environ["orderUpPrBin"], "queue", "cancel", "77", "--repo", "example/order-up", "--json"], env=mock_env, text=True, capture_output=True, check=True)
                    assert json.loads(r_can.stdout)["cancelled"] is True, r_can.stdout
                    r_after = subprocess.run([pre_push_hook, "origin", "https://github.com/example/order-up.git"], input="refs/heads/feat/queued-branch 1111 refs/heads/feat/queued-branch 2222\n", env=mock_env, text=True, capture_output=True)
                    assert r_after.returncode == 0, (r_after.returncode, r_after.stderr)

                    # order-up-pr verify & receipts
                    r_ver = subprocess.run([os.environ["orderUpPrBin"], "verify", "77", "--repo", "example/order-up", "--json"], env=mock_env, text=True, capture_output=True, check=True)
                    assert json.loads(r_ver.stdout)["status"] == "started", r_ver.stdout
                    r_rec_json = subprocess.run([os.environ["orderUpPrBin"], "receipts", "77", "--repo", "example/order-up", "--json"], env=mock_env, text=True, capture_output=True, check=True)
                    assert json.loads(r_rec_json.stdout)["count"] == 1, r_rec_json.stdout
                    r_rec_txt = subprocess.run([os.environ["orderUpPrBin"], "receipts", "77", "--repo", "example/order-up"], env=mock_env, text=True, capture_output=True, check=True)
                    assert "#9 [pr/pr_verify] example/order-up#77" in r_rec_txt.stdout and "tree=abcdef12" in r_rec_txt.stdout, r_rec_txt.stdout
                finally:
                    srv.shutdown()
                    srv.server_close()

                # Fail open when order-up-server is unreachable
                r_down = subprocess.run([pre_push_hook, "origin", "https://github.com/example/order-up.git"], input="refs/heads/feat/queued-branch 1111 refs/heads/feat/queued-branch 2222\n", env={**force_env, "ORDER_UP_SERVER_API": "http://127.0.0.1:1"}, text=True, capture_output=True)
                assert r_down.returncode == 0, (r_down.returncode, r_down.stderr)

                # order-up-git check fails on unsigned commit and reports clear message
                repo = Path(td) / "repo"
                repo.mkdir()
                subprocess.run(["git", "init", "-q", "-b", "main"], cwd=repo, check=True)
                subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True)
                subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=repo, check=True)
                (repo / "a").write_text("1\n")
                subprocess.run(["git", "add", "a"], cwd=repo, check=True)
                subprocess.run(["git", "commit", "-q", "--no-gpg-sign", "-m", "chore: init"], cwd=repo, check=True)
                subprocess.run(["git", "checkout", "-q", "-b", "feat/x"], cwd=repo, check=True)
                (repo / "b").write_text("2\n")
                subprocess.run(["git", "add", "b"], cwd=repo, check=True)
                subprocess.run(["git", "commit", "-q", "--no-gpg-sign", "-m", "feat: add b"], cwd=repo, check=True)
                r = subprocess.run([os.environ["orderUpGitBin"], "check", "--base", "main"], cwd=repo, text=True, capture_output=True)
                assert r.returncode == 1 and "unsigned" in r.stderr, (r.returncode, r.stdout, r.stderr)

            # order-up-pr _format offline GraphQL formatting check
            sample_gql = {
                "data": {"repository": {"pullRequest": {
                    "number": 42, "title": "feat: compact pr tool", "url": "https://example/42",
                    "state": "OPEN", "isDraft": False, "mergeable": "MERGEABLE",
                    "mergeStateStatus": "BLOCKED", "reviewDecision": "CHANGES_REQUESTED",
                    "headRefName": "feat/pr", "baseRefName": "main", "headRefOid": "abcdef1234567890",
                    "changedFiles": 3, "additions": 40, "deletions": 10,
                    "commits": {"nodes": [{"commit": {
                        "signature": {"isValid": True},
                        "statusCheckRollup": {"contexts": {"nodes": [
                            {"__typename": "CheckRun", "name": "fmt", "status": "COMPLETED", "conclusion": "SUCCESS", "detailsUrl": ""},
                            {"__typename": "CheckRun", "name": "clippy", "status": "COMPLETED", "conclusion": "FAILURE", "detailsUrl": "https://ci/1"},
                            {"__typename": "CheckRun", "name": "vm", "status": "IN_PROGRESS", "conclusion": None, "detailsUrl": ""},
                        ]}}
                    }}]},
                    "reviewThreads": {"nodes": [
                        {"id": "PRRT_1", "isResolved": False, "isOutdated": False, "path": "src/lib.rs", "line": 12, "originalLine": 12, "comments": {"nodes": [{"author": {"login": "reviewer"}, "body": "Fix edge case\non line 12"}]}},
                        {"id": "PRRT_2", "isResolved": True, "isOutdated": False, "path": "src/a.rs", "line": 1, "originalLine": 1, "comments": {"nodes": [{"author": {"login": "reviewer"}, "body": "done"}]}},
                    ]}
                }}}
            }
            pr_bin = os.environ["orderUpPrBin"]
            r = subprocess.run([pr_bin, "_format", "status"], input=json.dumps(sample_gql), text=True, capture_output=True, check=True)
            assert "PR #42 [OPEN" in r.stdout and "1 pass, 1 fail, 1 pending" in r.stdout and "FAIL: clippy" in r.stdout and "[PRRT_1] src/lib.rs:12 (@reviewer): Fix edge case on line 12" in r.stdout and "PRRT_2" not in r.stdout, r.stdout
            rj = subprocess.run([pr_bin, "_format", "json"], input=json.dumps(sample_gql), text=True, capture_output=True, check=True)
            parsed = json.loads(rj.stdout)
            assert parsed["signedCommits"] == 1 and parsed["checks"]["fail"] == 1 and len(parsed["unresolvedThreads"]) == 1, parsed

            # order-up-pr plan native workspace blast-radius planner smoke check
            with tempfile.TemporaryDirectory() as td:
                srepo = Path(td) / "scope-repo"
                (srepo / "crates" / "a" / "src" / "billing").mkdir(parents=True)
                (srepo / "crates" / "b" / "src").mkdir(parents=True)
                (srepo / "crates" / "c" / "src").mkdir(parents=True)
                (srepo / "docs").mkdir(parents=True)
                (srepo / "Cargo.toml").write_text('[workspace]\nmembers = ["crates/*"]\nresolver = "2"\n')
                (srepo / "crates" / "a" / "Cargo.toml").write_text('[package]\nname = "pkg-a"\nversion = "0.1.0"\nedition = "2021"\n')
                (srepo / "crates" / "a" / "src" / "lib.rs").write_text("pub mod billing;\n")
                (srepo / "crates" / "a" / "src" / "billing" / "mod.rs").write_text("pub fn bill() {}\n")
                (srepo / "crates" / "b" / "Cargo.toml").write_text('[package]\nname = "pkg-b"\nversion = "0.1.0"\nedition = "2021"\n\n[dependencies]\npkg-a = { path = "../a" }\n')
                (srepo / "crates" / "b" / "src" / "lib.rs").write_text("pub fn b() {}\n")
                (srepo / "crates" / "c" / "Cargo.toml").write_text('[package]\nname = "pkg-c"\nversion = "0.1.0"\nedition = "2021"\n\n[dependencies]\npkg-b = { path = "../b" }\n')
                (srepo / "crates" / "c" / "src" / "lib.rs").write_text("pub fn c() {}\n")
                (srepo / "docs" / "guide.md").write_text("# guide\n")
                (srepo / ".order-up.toml").write_text(
                    'version = 2\n\n'
                    '[scope]\n'
                    'cargo_workspace = true\n'
                    'ignore = ["docs/**", "**/*.md"]\n'
                    'escalate_all = ["Cargo.toml", "Cargo.lock"]\n\n'
                    '[scope.virtual.billing]\n'
                    'crate = "pkg-a"\n'
                    'paths = ["crates/a/src/billing/**"]\n'
                    'nextest_filter = "test(billing::)"\n'
                    'crap_scope = "changed-files"\n\n'
                    '[stages.gate]\n'
                    'name = "Gate"\n'
                    'trigger = ["verification"]\n'
                    'argv = ["true"]\n\n'
                    '[stages.gate.phases.rust]\n'
                    'name = "Rust"\n'
                    'argv = ["true"]\n'
                    'paths = ["crates/**"]\n\n'
                    '[stages.gate.phases.nightly]\n'
                    'name = "Nightly"\n'
                    'argv = ["true"]\n'
                    'only_tiers = ["scheduled"]\n'
                )
                subprocess.run(["git", "init", "-q", "-b", "main"], cwd=srepo, check=True)
                subprocess.run(["git", "config", "user.name", "Test"], cwd=srepo, check=True)
                subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=srepo, check=True)
                subprocess.run(["git", "add", "-A"], cwd=srepo, check=True)
                subprocess.run(["git", "commit", "-q", "--no-gpg-sign", "-m", "chore: base"], cwd=srepo, check=True)
                subprocess.run(["git", "checkout", "-q", "-b", "feat/scope"], cwd=srepo, check=True)

                # 1. Virtual scope hit narrows to pkg-a without rdeps blowup
                (srepo / "crates" / "a" / "src" / "billing" / "mod.rs").write_text("pub fn bill() -> i32 { 1 }\n")
                rp_virt = subprocess.run([pr_bin, "plan", "--base", "main", "--json"], cwd=srepo, text=True, capture_output=True, check=True)
                pv = json.loads(rp_virt.stdout)
                assert pv["tier"] == "scoped" and pv["escalated"] is False, pv
                assert pv["direct_packages"] == ["pkg-a"] and pv["affected_packages"] == ["pkg-a"], pv
                assert pv["virtual_scopes"] == ["billing"] and pv["nextest_filter"] == "test(billing::)", pv
                assert pv["selected_phases"] == ["gate/rust"] and pv["skipped_phases"] == ["gate/nightly"], pv

                # 2. Non-virtual file in pkg-a fails closed to pkg-a + transitive rdeps (pkg-b, pkg-c)
                (srepo / "crates" / "a" / "src" / "lib.rs").write_text("pub mod billing;\npub fn x() {}\n")
                rp_rdeps = subprocess.run([pr_bin, "plan", "--base", "main", "--json"], cwd=srepo, text=True, capture_output=True, check=True)
                pr = json.loads(rp_rdeps.stdout)
                assert pr["direct_packages"] == ["pkg-a"] and pr["rdep_packages"] == ["pkg-b", "pkg-c"], pr
                assert pr["affected_packages"] == ["pkg-a", "pkg-b", "pkg-c"] and pr["virtual_scopes"] == [], pr
                assert pr["nextest_filter"] is None and pr["crap_scope"] == "full", pr

                # 3. Human output & --tier scheduled & invalid --tier
                rp_txt = subprocess.run([pr_bin, "plan", "--base", "main"], cwd=srepo, text=True, capture_output=True, check=True)
                assert "tier=scoped" in rp_txt.stdout and "affected packages: pkg-a, pkg-b, pkg-c" in rp_txt.stdout, rp_txt.stdout
                rp_sched = subprocess.run([pr_bin, "plan", "--base", "main", "--tier", "scheduled", "--json"], cwd=srepo, text=True, capture_output=True, check=True)
                ps = json.loads(rp_sched.stdout)
                assert ps["tier"] == "scheduled" and ps["selected_phases"] == ["gate/rust", "gate/nightly"], ps
                rp_bad = subprocess.run([pr_bin, "plan", "--base", "main", "--tier", "bogus"], cwd=srepo, text=True, capture_output=True)
                assert rp_bad.returncode == 2, (rp_bad.returncode, rp_bad.stderr)
                for bad_argv in (
                    [pr_bin, "plan", "--base", "--independent"],
                    [pr_bin, "plan", "--base", ""],
                    [pr_bin, "plan", "--base", "main", "--rev", "-x"],
                    [pr_bin, "plan", "--base=main", "--rev="],
                ):
                    r_inv = subprocess.run(bad_argv, cwd=srepo, text=True, capture_output=True)
                    assert r_inv.returncode == 2, (bad_argv, r_inv.returncode, r_inv.stderr)

                # 4. order-up-pr dead-deps smoke check (diff-scoped fail/warn + full-sweep + arg validation)
                (srepo / "crates" / "a" / "src" / "lib.rs").write_text("pub mod billing;\npub fn dead_helper() -> i32 { 7 }\n")
                (srepo / "crates" / "b" / "src" / "lib.rs").write_text("pub fn b() -> i32 { pkg_a::dead_helper() }\n")
                subprocess.run(["git", "add", "-A"], cwd=srepo, check=True)
                subprocess.run(["git", "commit", "-q", "--no-gpg-sign", "-m", "feat: add dead_helper call"], cwd=srepo, check=True)
                subprocess.run(["git", "branch", "-f", "dead-base", "HEAD"], cwd=srepo, check=True)
                (srepo / "crates" / "b" / "src" / "lib.rs").write_text("pub fn b() -> i32 { 0 }\n")
                rd_fail = subprocess.run([pr_bin, "dead-deps", "--base", "dead-base", "--mode", "fail", "--json"], cwd=srepo, text=True, capture_output=True)
                assert rd_fail.returncode == 1, (rd_fail.returncode, rd_fail.stdout, rd_fail.stderr)
                df = json.loads(rd_fail.stdout)
                assert df["passed"] is False and any(f["name"] == "dead_helper" for f in df["findings"]), df
                rd_warn = subprocess.run([pr_bin, "dead-deps", "--base", "dead-base", "--mode", "warn", "--json"], cwd=srepo, text=True, capture_output=True, check=True)
                dw = json.loads(rd_warn.stdout)
                assert dw["passed"] is True and any(f["name"] == "dead_helper" for f in dw["findings"]), dw
                rd_sweep = subprocess.run([pr_bin, "dead-deps", "--full-sweep", "--mode", "warn", "--json"], cwd=srepo, text=True, capture_output=True, check=True)
                ds = json.loads(rd_sweep.stdout)
                assert ds["full_sweep"] is True and any(f["name"] == "dead_helper" for f in ds["findings"]), ds
                rd_bad = subprocess.run([pr_bin, "dead-deps", "--mode", "invalid"], cwd=srepo, text=True, capture_output=True)
                assert rd_bad.returncode == 2, (rd_bad.returncode, rd_bad.stderr)

            # order-up-tests offline history fallback & wildcard matching check
            import time as _time
            tests_bin = os.environ["orderUpTestsBin"]
            now_s = int(_time.time())
            with tempfile.TemporaryDirectory() as td:
                hist_dir = Path(td) / ".local" / "state" / "lab-build" / "history"
                hist_dir.mkdir(parents=True)
                (hist_dir / "2026-12-11.jsonl").write_text(
                    "{damaged-json-line\n"
                    + json.dumps({"event": "admitted", "at": now_s - 300, "owner": "u0", "project": "example/demo", "branch": "feat/pass"}) + "\n"
                    + json.dumps({"event": "finished", "at": now_s - 250, "owner": "u0", "exit": 0, "failed_tests": ["fixture::should_ignore"]}) + "\n"
                    + json.dumps({"event": "admitted", "at": now_s - 200, "owner": "u1", "project": "example/demo", "branch": "feat/a"}) + "\n"
                    + json.dumps({"event": "finished", "at": now_s - 140, "owner": "u1", "exit": 101, "failed_tests": ["billing::test_round"]}) + "\n"
                    + json.dumps({"event": "admitted", "at": now_s - 100, "owner": "u2", "project": "example/demo", "branch": "feat/b"}) + "\n"
                    + json.dumps({"event": "finished", "at": now_s - 40, "owner": "u2", "exit": 101, "failed_tests": ["billing::test_round"]}) + "\n"
                )
                env_tests = dict(os.environ, HOME=td, ORDER_UP_SERVER_API="http://127.0.0.1:1")
                rt = subprocess.run([tests_bin, "show", "billing::test_round", "--repo", "example/demo", "--json"], env=env_tests, text=True, capture_output=True, check=True)
                pt = json.loads(rt.stdout)
                assert pt["match"]["health_status"] == "broken" and pt["match"]["fail_count"] == 2 and pt["match"]["distinct_heads_failed"] == 2, pt
                # Passing run failed_tests fixture noise must be ignored
                ri = subprocess.run([tests_bin, "show", "fixture::should_ignore", "--repo", "example/demo", "--json"], env=env_tests, text=True, capture_output=True, check=True)
                assert json.loads(ri.stdout)["match"]["health_status"] == "unknown", ri.stdout
                rg = subprocess.run([tests_bin, "show", "*test_round*", "--repo", "example/demo", "--json"], env=env_tests, text=True, capture_output=True, check=True)
                pg = json.loads(rg.stdout)
                assert len(pg["tests"]) == 1 and pg["tests"][0]["test_name"] == "billing::test_round", pg
                ru = subprocess.run([tests_bin, "show", "nonexistent::test", "--repo", "example/demo", "--json"], env=env_tests, text=True, capture_output=True, check=True)
                pu = json.loads(ru.stdout)
                assert pu["match"]["health_status"] == "unknown", pu
                # Reject leading-zero --days and invalid --status
                assert subprocess.run([tests_bin, "list", "--days", "07"], env=env_tests, capture_output=True).returncode == 2
                assert subprocess.run([tests_bin, "list", "--status", "bogus"], env=env_tests, capture_output=True).returncode == 2

            # order-up-doc-check & order-up-audit-scan tests
            doc_bin = os.environ["orderUpDocCheckBin"]
            audit_bin = os.environ["orderUpAuditScanBin"]
            with tempfile.TemporaryDirectory() as td:
                good_md = Path(td) / "good.md"
                ref_md = Path(td) / "ref.md"
                ref_md.write_text("# Ref\n")
                good_md.write_text("# Doc\n\nSee [ref](ref.md).\n\n```mermaid\nflowchart LR\n  A --> B\n```\n")
                r = subprocess.run([doc_bin, str(good_md)], text=True, capture_output=True)
                assert r.returncode == 0 and "OK: 1 markdown" in r.stdout, (r.returncode, r.stdout, r.stderr)

                bad_md = Path(td) / "bad.md"
                bad_md.write_text("# Bad\n\nSee [missing](nope.md).\n\n```\nunlabeled\n```\n")
                r = subprocess.run([doc_bin, str(bad_md)], text=True, capture_output=True)
                assert r.returncode == 1 and "unlabeled code fence" in r.stdout and "broken relative link" in r.stdout, (r.returncode, r.stdout, r.stderr)

                # audit-scan detects unsafe + axum guide suggestion
                src = Path(td) / "src"
                src.mkdir()
                (Path(td) / "Cargo.toml").write_text('[package]\nname="x"\nversion="0.1.0"\n')
                (src / "lib.rs").write_text("use axum::Router;\npub fn f() { unsafe { } }\n")
                r = subprocess.run([audit_bin, td], text=True, capture_output=True)
                assert r.returncode == 0 and "unsafe_hits=1" in r.stdout and "WEB-PROTOCOL-AND-AUTH.md" in r.stdout and "MEMORY-SAFETY-AND-BINARY.md" in r.stdout, (r.returncode, r.stdout, r.stderr)

                # audit-scan omnibus crate concentration check: balanced workspace is ok;
                # workspace with >40% LOC or >50% #[test] emits non-blocking advisory warning.
                balanced = Path(td) / "ws-balanced"
                balanced.mkdir()
                (balanced / "Cargo.toml").write_text('[workspace]\nmembers = ["crates/*"]\n')
                for cname in ("a", "b", "c"):
                    csrc = balanced / "crates" / cname / "src"
                    csrc.mkdir(parents=True)
                    (balanced / "crates" / cname / "Cargo.toml").write_text(f'[package]\nname="{cname}"\nversion="0.1.0"\n')
                    (csrc / "lib.rs").write_text("pub fn x() {}\n#[test]\nfn t1() {}\n#[test]\nfn t2() {}\n")
                rb = subprocess.run([audit_bin, str(balanced)], text=True, capture_output=True)
                assert rb.returncode == 0 and "omnibus-crates: ok" in rb.stdout, (rb.returncode, rb.stdout, rb.stderr)

                omnibus = Path(td) / "ws-omnibus"
                omnibus.mkdir()
                (omnibus / "Cargo.toml").write_text('[workspace]\nmembers = ["crates/*"]\n')
                for cname, lines, tests in (("core", 60, 6), ("leaf1", 10, 1), ("leaf2", 10, 1)):
                    csrc = omnibus / "crates" / cname / "src"
                    csrc.mkdir(parents=True)
                    (omnibus / "crates" / cname / "Cargo.toml").write_text(f'[package]\nname="{cname}"\nversion="0.1.0"\n')
                    body = "".join(f"pub fn f{i}() {{}}\n" for i in range(lines))
                    body += "".join(f"#[test]\nfn t{i}() {{}}\n" for i in range(tests))
                    (csrc / "lib.rs").write_text(body)
                ro = subprocess.run([audit_bin, str(omnibus)], text=True, capture_output=True)
                assert ro.returncode == 0 and "omnibus-crates: ADVISORY" in ro.stdout and "WARNING: core" in ro.stdout and ">40% LOC" in ro.stdout and ">50% #[test]" in ro.stdout and "HINT:" in ro.stdout, (ro.returncode, ro.stdout, ro.stderr)

            # order-up-worktree end-to-end smoke check (ls, env, prune, trash, restore, gc)
            wt_bin = os.environ["orderUpWorktreeBin"]
            with tempfile.TemporaryDirectory() as td:
                repo = Path(td) / "main"
                repo.mkdir()
                subprocess.run(["git", "init", "-q", "-b", "main"], cwd=repo, check=True)
                subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True)
                subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=repo, check=True)
                (repo / ".gitignore").write_text("target/\n")
                (repo / "README.md").write_text("hi\n")
                subprocess.run(["git", "add", "."], cwd=repo, check=True)
                subprocess.run(["git", "commit", "-q", "--no-gpg-sign", "-m", "chore: init"], cwd=repo, check=True)
                wt = Path(td) / "wt-done"
                subprocess.run(["git", "worktree", "add", "-q", "-b", "feat/done", str(wt), "main"], cwd=repo, check=True)
                (wt / "target").mkdir()
                (wt / "target" / "kept.bin").write_text("cached")
                r_ls = subprocess.run([wt_bin, "ls", "--repo", str(repo), "--no-gh", "--json"], text=True, capture_output=True, check=True)
                ls_data = json.loads(r_ls.stdout)
                assert len(ls_data["worktrees"]) == 2, ls_data
                r_env = subprocess.run([wt_bin, "env", "wt-done", "--repo", str(repo), "--format", "json"], text=True, capture_output=True, check=True)
                env_data = json.loads(r_env.stdout)
                assert env_data["port_offset"] > 0 and env_data["worktree_name"] == "wt-done", env_data
                r_prune = subprocess.run([wt_bin, "prune", "--repo", str(repo), "--no-gh", "--apply", "--json"], text=True, capture_output=True, check=True)
                prune_data = json.loads(r_prune.stdout)
                assert prune_data["pruned_count"] == 1 and not wt.exists(), prune_data
                trash_id = [i["trash_id"] for i in prune_data["items"] if i["action"] == "pruned"][0]
                r_rest = subprocess.run([wt_bin, "restore", trash_id, "--repo", str(repo), "--json"], text=True, capture_output=True, check=True)
                assert (wt / "target" / "kept.bin").read_text() == "cached", r_rest.stdout
                # Prune again and purge via gc --all --apply
                subprocess.run([wt_bin, "prune", "--repo", str(repo), "--no-gh", "--apply", "--json"], text=True, capture_output=True, check=True)
                r_gc = subprocess.run([wt_bin, "gc", "--repo", str(repo), "--all", "--apply", "--json"], text=True, capture_output=True, check=True)
                assert json.loads(r_gc.stdout)["removed_count"] == 1, r_gc.stdout
            PY
            mkdir -p "$out/bin"
            for pkg in ${lib.concatMapStringsSep " " (p: lib.escapeShellArg "${p}") installed}; do
              for f in "$pkg"/bin/*; do
                [ -e "$f" ] || continue
                ln -sfn "$f" "$out/bin/$(basename "$f")"
              done
            done
          '';
        rust = pkgs.callPackage ./nix/rust-check.nix { };
      };
    };
}
