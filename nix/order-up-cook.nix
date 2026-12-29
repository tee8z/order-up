{ lib, pkgs, config, ... }:
let
  orderUp = config.services.order-up;
  providersLib = import ./providers-lib.nix { inherit lib; };
  providers = providersLib.effectiveProviders config;
  providerNames = builtins.attrNames providers;
  order = providersLib.effectiveOrder config;
  proxyPort = "841";
  launcher = import ./order-up-cook-launcher.nix {
    inherit pkgs proxyPort providers;
    operator = orderUp.user;
  };
  modelHosts = providersLib.allProxyHosts providers;
  localProxyPorts = providersLib.allLocalProxyPorts providers;
  hasOpencode = providersLib.hasAdapter "opencode" providers;
  login = import ./order-up-cook-login.nix { inherit pkgs providers; };
  validFanoutLenses = [ "security" "migrations" "concurrency" "test_integrity" ];
  floors = providersLib.effectiveFloors config;
  # Retain the original CONNECT authority before Squid parses the TLS hello.
  # Indexed ACL names are injective for every valid DNS hostname.
  hostRules = lib.concatStringsSep "\n" (lib.imap0 (idx: host:
    let id = toString idx;
    in ''
      acl outer_${id} dstdomain -n ${host}
      acl remember_${id} annotate_client order_up_authority=${host}
      ssl_bump peek first_step outer_${id} remember_${id}
    '') modelHosts);
  modelHostAcl =
    if modelHosts != [ ] then lib.concatStringsSep " " modelHosts
    else ".invalid";
  localProxyNftRules = lib.concatMapStringsSep "\n" (port: ''
    oifname "lo" ip daddr 127.0.0.1 tcp dport ${toString port} meta skuid "order-up-cook" accept
    oifname "lo" ip daddr 127.0.0.1 tcp dport ${toString port} reject
  '') localProxyPorts;
  matchSni = pkgs.writeText "order-up-match-sni.awk" ''
    { print (NF == 3 && $3 == "compare" && $1 != "-" && $1 == tolower($2) ? "OK" : "ERR"); fflush() }
  '';
  makeContext = directory: ''
    ${pkgs.openssl}/bin/openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
      -noenc -days 30 -subj /CN=order-up-proxy.invalid -addext basicConstraints=critical,CA:FALSE \
      -keyout "${directory}/peek.key" -out "${directory}/peek.crt"
  '';
  proxyConfig = pkgs.writeTextFile {
    name = "order-up-model-proxy.conf";
    text = ''
      visible_hostname order-up-model-proxy
      http_port 127.0.0.1:${proxyPort} ssl-bump generate-host-certificates=off tls-cert=/run/order-up-model-proxy/peek.crt tls-key=/run/order-up-model-proxy/peek.key
      pid_filename /run/squid.pid
      cache_effective_user squid
      access_log none
      cache_log /var/log/squid/cache.log
      cache_store_log none
      cache deny all

      acl tunnel method CONNECT
      acl tls_port port 443
      acl model_host dstdomain -n ${modelHostAcl}
      acl private_dst dst 0.0.0.0/8 10.0.0.0/8 100.64.0.0/10 127.0.0.0/8 169.254.0.0/16 172.16.0.0/12 192.168.0.0/16 224.0.0.0/4 240.0.0.0/4
      acl private_dst dst ::/128 ::1/128 fc00::/7 fe80::/10 ff00::/8
      http_access deny !localhost
      http_access deny !tunnel
      http_access deny !tls_port
      http_access deny !model_host
      http_access deny private_dst
      http_access allow all

      acl first_step at_step SslBump1
      acl client_hello at_step SslBump2
      external_acl_type check_sni children-max=2 %{order_up_authority}note %ssl::>sni %DATA ${pkgs.gawk}/bin/awk -f ${matchSni}
      acl sni_matches external check_sni compare
      acl record_verified annotate_client order_up_verified=yes
      acl verified note order_up_verified yes
      ${hostRules}
      ssl_bump splice client_hello sni_matches record_verified
      ssl_bump terminate all
      on_unsupported_protocol respond all

      # Squid can disable peeking if its TLS context fails. Even then a
      # connection without the verified handshake may never reach the origin.
      never_direct deny verified
      never_direct allow all
    '';
    checkPhase = ''
      ${makeContext "$TMPDIR"}
      sed "s|/run/order-up-model-proxy/peek\\.|$TMPDIR/peek.|g" "$out" > check.conf
      ${pkgs.squid}/bin/squid -k parse -f "$PWD/check.conf"
    '';
  };

  providerAssertions = lib.concatLists (lib.mapAttrsToList (name: p:
    let
      threePartModels = builtins.filter (m: builtins.length (lib.splitString "/" m) == 3) p.models;
    in [
      {
        assertion = builtins.match providersLib.providerNameRegex name != null && name != "patch";
        message = "services.order-up.providers.${name}: name must match ${providersLib.providerNameRegex} and must not be 'patch'.";
      }
      {
        assertion = p.models != [ ] && builtins.length (lib.unique p.models) == builtins.length p.models;
        message = "services.order-up.providers.${name}: models must be non-empty and unique.";
      }
      {
        assertion = lib.all (m: builtins.match providersLib.modelRegex m != null) p.models;
        message = "services.order-up.providers.${name}: every model ID must match ${providersLib.modelRegex}.";
      }
      {
        assertion = builtins.elem p.reviewModel p.models;
        message = "services.order-up.providers.${name}: reviewModel '${p.reviewModel}' must appear in models.";
      }
      {
        assertion = p.reconModel == null || builtins.match providersLib.modelRegex p.reconModel != null;
        message = "services.order-up.providers.${name}: reconModel '${toString p.reconModel}' must match ${providersLib.modelRegex}.";
      }
      {
        assertion = p.reconModel == null || p.catalog || builtins.elem p.reconModel p.models;
        message = "services.order-up.providers.${name}: reconModel '${toString p.reconModel}' must appear in models unless catalog = true.";
      }
      {
        assertion = p.advisorModel == null || builtins.match providersLib.modelRegex p.advisorModel != null;
        message = "services.order-up.providers.${name}: advisorModel '${toString p.advisorModel}' must match ${providersLib.modelRegex}.";
      }
      {
        assertion = p.advisorModel == null || p.catalog || builtins.elem p.advisorModel p.models;
        message = "services.order-up.providers.${name}: advisorModel '${toString p.advisorModel}' must appear in models unless catalog = true.";
      }
      {
        assertion = builtins.match providersLib.familyRegex p.family != null;
        message = "services.order-up.providers.${name}: family '${p.family}' must match ${providersLib.familyRegex}.";
      }
      {
        assertion = lib.all (m: builtins.elem m p.models) (builtins.attrNames p.modelFamilies);
        message = "services.order-up.providers.${name}: every key in modelFamilies must appear in models.";
      }
      {
        assertion = lib.all (f: builtins.match providersLib.familyRegex f != null) (builtins.attrValues p.modelFamilies);
        message = "services.order-up.providers.${name}: every value in modelFamilies must match ${providersLib.familyRegex}.";
      }
      {
        assertion = !(providersLib.cliFamily ? ${p.adapter}) || (
          p.family == providersLib.cliFamily.${p.adapter}
          && lib.all (f: f == providersLib.cliFamily.${p.adapter}) (builtins.attrValues p.modelFamilies)
        );
        message = "services.order-up.providers.${name}: adapter '${p.adapter}' serves only the '${providersLib.cliFamily.${p.adapter} or ""}' family.";
      }
      {
        assertion = !(builtins.elem name [ "codex" "claude" ]) || p.adapter == name;
        message = "services.order-up.providers.${name}: provider named '${name}' must use the '${name}' adapter.";
      }
      {
        assertion = lib.all (m: (p.modelFamilies.${m} or p.family) == builtins.elemAt (lib.splitString "/" m) 1) threePartModels;
        message = "services.order-up.providers.${name}: every <route>/<vendor>/<model> ID must match its declared family.";
      }
      {
        assertion = (p.proxyHosts != [ ] || (p.localProxyPort or null) != null)
          && lib.all (h: builtins.match providersLib.hostRegex h != null) p.proxyHosts;
        message = "services.order-up.providers.${name}: proxyHosts must contain valid DNS hostnames and be non-empty unless localProxyPort is set.";
      }
      {
        assertion = (p.localProxyPort or null) == null || p.adapter == "opencode";
        message = "services.order-up.providers.${name}: localProxyPort is supported only when adapter = \"opencode\".";
      }
      {
        assertion = (p.localProxyPort or null) == null
          || (p.localProxyPort >= 1 && p.localProxyPort < 1024 && toString p.localProxyPort != proxyPort);
        message = "services.order-up.providers.${name}: localProxyPort must be a privileged port (1..1023) distinct from Squid's proxy port ${proxyPort}.";
      }
      {
        assertion = (p.opencodePackage or null) == null || p.adapter == "opencode";
        message = "services.order-up.providers.${name}: opencodePackage is supported only when adapter = \"opencode\".";
      }
      {
        assertion = (p.opencodeProviderName or null) == null || p.adapter == "opencode";
        message = "services.order-up.providers.${name}: opencodeProviderName is supported only when adapter = \"opencode\".";
      }
      {
        assertion = (p.opencodeBaseUrl or null) == null || p.adapter == "opencode";
        message = "services.order-up.providers.${name}: opencodeBaseUrl is supported only when adapter = \"opencode\".";
      }
      {
        assertion =
          let
            url = p.opencodeBaseUrl or null;
            port = p.localProxyPort or null;
            canonicalLoopback =
              if url == null then null
              else builtins.match "^http://127\\.0\\.0\\.1:([0-9]+)(/.*)?$" url;
          in
          port == null
          || (canonicalLoopback != null && toString port == builtins.elemAt canonicalLoopback 0);
        message = "services.order-up.providers.${name}: localProxyPort requires opencodeBaseUrl to be canonical http://127.0.0.1:<localProxyPort>(/...).";
      }
      {
        assertion =
          let
            url = p.opencodeBaseUrl or null;
            port = p.localProxyPort or null;
            httpsMatch =
              if url == null then null
              else builtins.match "^https://(\\[[^]]+]|[^/:]+)(:443)?(/.*)?$" (lib.toLower url);
            host = if httpsMatch == null then "" else builtins.elemAt httpsMatch 0;
            isReachableRemoteHttpsHost =
              httpsMatch != null
              && builtins.match "^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*\\.([a-z]{2,}|xn--[a-z0-9-]+)$" host != null
              && builtins.match "(.*\\.)?localhost" host == null
              && builtins.elem host (map lib.toLower p.proxyHosts);
          in
          port != null || url == null || isReachableRemoteHttpsHost;
        message = "services.order-up.providers.${name}: opencodeBaseUrl without localProxyPort must use https://<host>(:443)(/...) with a non-localhost DNS host listed in proxyHosts (managed Squid permits CONNECT to port 443 only; loopback endpoints require localProxyPort with canonical http://127.0.0.1:<port>(/...)).";
      }
      {
        assertion = p.credentialFile == null || builtins.match providersLib.fileRegex p.credentialFile != null;
        message = "services.order-up.providers.${name}: credentialFile must be a plain filename under /var/lib/order-up-cook/home.";
      }
      {
        assertion = p.adapter != "opencode" || builtins.match providersLib.providerNameRegex p.opencodeProvider != null;
        message = "services.order-up.providers.${name}: opencodeProvider must match ${providersLib.providerNameRegex}.";
      }
    ]) providers);
in
{
  imports = [ ./options.nix ./order-up-cook-registry.nix ];
  options.services.order-up-cook = {
    codex = lib.mkPackageOption pkgs "codex" { };
    claude = lib.mkPackageOption pkgs "claude-code" { };
  };
  config = lib.mkIf orderUp.enable {
    assertions = [
      {
        assertion = !(orderUp.providers != { } && config.services.order-up-cook.enabledProviders != [ ]);
        message = "Do not mix services.order-up.providers with legacy services.order-up-cook.enabledProviders; set enable on each entry under services.order-up.providers.";
      }
      {
        assertion = builtins.length (lib.unique order) == builtins.length order
          && builtins.length order == builtins.length providerNames
          && lib.all (n: builtins.elem n providerNames) order;
        message = "services.order-up.defaults.coder must list each configured provider once.";
      }
      {
        assertion = orderUp.reconOrder == null || (
          builtins.length (lib.unique orderUp.reconOrder) == builtins.length orderUp.reconOrder
          && lib.all (n: builtins.elem n providerNames) orderUp.reconOrder
        );
        message = "services.order-up.reconOrder entries must be unique configured provider names.";
      }
      {
        assertion = orderUp.advisorOrder == null || (
          builtins.length (lib.unique orderUp.advisorOrder) == builtins.length orderUp.advisorOrder
          && lib.all (n: builtins.elem n providerNames) orderUp.advisorOrder
        );
        message = "services.order-up.advisorOrder entries must be unique configured provider names.";
      }
      {
        assertion = orderUp.advisorPolicy == null || (
          builtins.length (lib.unique orderUp.advisorPolicy.checkpoints) == builtins.length orderUp.advisorPolicy.checkpoints
          && (!orderUp.advisorPolicy.enabled || orderUp.advisorPolicy.checkpoints != [ ])
        );
        message = "services.order-up.advisorPolicy.checkpoints must be unique (and non-empty when enabled).";
      }
      {
        assertion = lib.all (f:
          let prefs = f.preferredReviewers or [ ];
          in builtins.length (lib.unique prefs) == builtins.length prefs
            && lib.all (n: builtins.elem n providerNames) prefs
        ) floors;
        message = "services.order-up.floors.*.preferredReviewers entries must be unique configured provider names.";
      }
      {
        assertion = orderUp.reviewFanout == null || (
          let lp = orderUp.reviewFanout.lensProviders;
          in lib.all (lens: builtins.elem lens validFanoutLenses) (builtins.attrNames lp)
            && lib.all (names:
              builtins.length (lib.unique names) == builtins.length names
              && lib.all (n: builtins.elem n providerNames) names
            ) (builtins.attrValues lp)
        );
        message = "services.order-up.reviewFanout.lensProviders keys must be valid review lenses and values must be unique configured provider names.";
      }
    ] ++ providerAssertions;

    users.groups.order-up-cook = { };
    users.groups.kitchen-work = { };
    users.users.${orderUp.user}.extraGroups = [ "kitchen-work" ];
    users.users.order-up-cook = {
      isSystemUser = true;
      group = "order-up-cook";
      extraGroups = [ "kitchen-read" "kitchen-work" ];
      home = "/var/lib/order-up-cook/home";
    };

    # Keep the shared checkout root outside either user's writable home.
    systemd.tmpfiles.rules = [
      "d /var/lib/order-up-cook 0710 root kitchen-work -"
      "d /var/lib/order-up-cook/home 0700 order-up-cook order-up-cook -"
    ] ++ map (name: "d /var/lib/order-up-cook/home/.${name} 0700 order-up-cook order-up-cook -") providerNames ++ [
      "d /var/lib/order-up-cook/work 3770 root kitchen-work -"
    ];

    environment.systemPackages = launcher.clients ++ [ login ];
    security.sudo.extraRules = [{
      users = [ orderUp.user ];
      runAs = "order-up-cook";
      commands = [{ command = launcher.command; options = [ "NOPASSWD" "NOSETENV" ]; }];
    }];
    # Paseo authenticates to each OpenCode v2 helper server with a per-process
    # random OPENCODE_PASSWORD. Keep only that variable across sudo NOSETENV.
    security.sudo.extraConfig = lib.mkIf hasOpencode ''
      Defaults!${launcher.command} env_keep += "OPENCODE_PASSWORD"
    '';

    # The launcher supplies this proxy to the provider CLI. Squid resolves
    # approved hostnames, so the coding account needs no DNS or general LAN access.
    services.squid = {
      enable = true;
      # The checked include uses a temporary TLS context in the build sandbox.
      validateConfig = false;
      configText = "include ${proxyConfig}";
    };

    # Squid reads its DNS servers at startup. On the builder NetworkManager
    # writes resolv.conf between network.target and network-online.target.
    systemd.services.squid.wants = [ "network-online.target" ];
    systemd.services.squid.after = [ "network-online.target" ];

    # Squid requires a server context to inspect a ClientHello, even for splice
    # only. This ephemeral, untrusted leaf is never installed in a trust store.
    systemd.services.squid.serviceConfig.RuntimeDirectory = "order-up-model-proxy";
    systemd.services.squid.preStart = lib.mkBefore ''
      (
        umask 077
        ${makeContext "/run/order-up-model-proxy"}
        chgrp squid /run/order-up-model-proxy/peek.{key,crt}
        chmod 0440 /run/order-up-model-proxy/peek.{key,crt}
        ${pkgs.squid}/bin/squid -k parse -f ${proxyConfig}
      )
    '';

    networking.nftables.enable = true;
    networking.nftables.tables.order-up-cook = {
      family = "inet";
      content = ''
        chain output {
          type filter hook output priority filter; policy accept;
          oifname "lo" ip daddr 127.0.0.1 tcp dport ${proxyPort} meta skuid "order-up-cook" accept
          oifname "lo" ip daddr 127.0.0.1 tcp dport ${proxyPort} reject
          ${localProxyNftRules}
          ${lib.optionalString hasOpencode ''oifname "lo" ip daddr 127.0.0.1 meta l4proto tcp ct state established meta skuid "order-up-cook" accept''}
          meta skuid "order-up-cook" counter drop
        }
      '';
    };
    # The build sandbox has no target passwd database. nft resolves the actual
    # account on the host during activation; the VM check exercises that rule.
    networking.nftables.preCheckRuleset = ''
      sed -i 's/meta skuid "order-up-cook"/meta skuid 65534/g' ruleset.conf
    '';
  };
}
