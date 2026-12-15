{ lib }:
let
  legacyPolicy = builtins.fromTOML (builtins.readFile ../factory/agents.toml);
  adapters = [ "codex" "claude" "antigravity" "opencode" "gemini" ];

  defaultProxyHosts = {
    codex = [ "chatgpt.com" "auth.openai.com" ];
    claude = [ "api.anthropic.com" "platform.claude.com" ];
    antigravity = [
      "accounts.google.com"
      "oauth2.googleapis.com"
      "www.googleapis.com"
      "daily-cloudcode-pa.googleapis.com"
      "cloudcode-pa.googleapis.com"
      "aicode.googleapis.com"
    ];
    opencode = [ "openrouter.ai" ];
    gemini = [ "generativelanguage.googleapis.com" ];
  };

  defaultCredentialFile = name: adapter:
    if adapter == "claude" then "claude-setup-token"
    else if adapter == "opencode" || adapter == "gemini" then "${name}-api-key"
    else null;

  cliFamily = {
    codex = "openai";
    claude = "anthropic";
  };

  executableName = {
    codex = "codex";
    claude = "claude";
    antigravity = "agy";
    opencode = "opencode";
    gemini = "gemini";
  };

  defaultLabel = name:
    if name == "codex" then "Factory Codex"
    else if name == "claude" then "Factory Claude"
    else "Factory ${name}";

  effectiveProviders = config:
    let
      configured = config.services.order-up.providers;
      legacy = config.services.order-up-cook;
    in
    if configured != { } then configured
    else {
      codex = {
        adapter = "codex";
        package = legacy.codex;
        enable = builtins.elem "codex" legacy.enabledProviders;
        label = "Factory Codex";
        models = legacyPolicy.providers.codex.models;
        reviewModel = legacyPolicy.providers.codex.review_model;
        family = "openai";
        modelFamilies = { };
        catalog = false;
        proxyHosts = defaultProxyHosts.codex;
        credentialFile = null;
        opencodeProvider = "codex";
        opencodeModels = { };
      };
      claude = {
        adapter = "claude";
        package = legacy.claude;
        enable = builtins.elem "claude" legacy.enabledProviders;
        label = "Factory Claude";
        models = legacyPolicy.providers.claude.models;
        reviewModel = legacyPolicy.providers.claude.review_model;
        family = "anthropic";
        modelFamilies = { };
        catalog = false;
        proxyHosts = defaultProxyHosts.claude;
        credentialFile = "claude-setup-token";
        opencodeProvider = "claude";
        opencodeModels = { };
      };
    };

  effectiveOrder = config:
    let
      providers = effectiveProviders config;
      configured = config.services.order-up.defaults.coder;
    in
    if configured != [ ] then configured
    else if config.services.order-up.providers == { } then legacyPolicy.defaults.coder
    else builtins.attrNames providers;

  effectiveFloors = config:
    if config.services.order-up.floors != null then config.services.order-up.floors
    else legacyPolicy.floors;

  isLegacyOnly = config:
    let
      providers = effectiveProviders config;
      names = builtins.attrNames providers;
      isLegacyEntry = name:
        builtins.elem name [ "codex" "claude" ]
        && providers.${name}.adapter == name
        && providers.${name}.family == cliFamily.${name}
        && providers.${name}.modelFamilies == { }
        && !providers.${name}.catalog;
    in
    names != [ ] && lib.all isLegacyEntry names;

  allProxyHosts = providers:
    lib.unique (lib.concatLists (lib.mapAttrsToList (_: p: p.proxyHosts) providers));

  hasAdapter = adapter: providers:
    lib.any (p: p.adapter == adapter) (builtins.attrValues providers);

  providerNameRegex = "[a-z][a-z0-9-]{0,31}";
  familyRegex = "[a-z0-9][a-z0-9-]{0,39}";
  modelRegex = "[a-zA-Z0-9][][a-zA-Z0-9._:/-]{0,99}";
  hostRegex = "[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+";
  fileRegex = "[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}";
in
{
  inherit
    legacyPolicy
    adapters
    defaultProxyHosts
    defaultCredentialFile
    cliFamily
    executableName
    defaultLabel
    effectiveProviders
    effectiveOrder
    effectiveFloors
    isLegacyOnly
    allProxyHosts
    hasAdapter
    providerNameRegex
    familyRegex
    modelRegex
    hostRegex
    fileRegex
    ;
}
